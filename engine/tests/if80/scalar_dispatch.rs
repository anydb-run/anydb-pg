use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::CatalogInvalidation;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, EmbedSqlSession, EngineCtx, TopologyRuntime, auth::try_auth_lookup,
  cdc_feed::BackgroundCdcFeed, run_topology_unpinned_with_boot_io,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_core::{InstallExtOpt, PluginFuncHandler, PluginRegistry, PluginSet};
use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, Datum, KeyspaceCodec, OwnedDatum, TenantId};
use hio::{MockRuntime, rt::CoreIoCtxCfg};
use hio_chan::mpmc;
use hio_sync::AbortSource;

use super::{
  DYN_PROBE_CALLS, If80ProbePlugin, If80V2StaticPlugin, LAST_BYTEA_PTR, LAST_TEXT_PTR,
  NoopPluginHost, PTR_BYTEA_CALLS, PTR_FIXED_CALLS, PTR_OVERLOAD_1_CALLS, PTR_OVERLOAD_2_CALLS,
  PTR_TEXT_CALLS, TestResult, V2_DYN_CALLS, V2_PTR_CALLS, assert_cell_is_null, cell_text,
  reset_probe_counters, sql, support::BuildMock as _, try_exec,
};

#[test]
fn if80_probe_10k_fixed_and_4k_text_bytea_zero_alloc_zero_copy() -> TestResult {
  reset_probe_counters();

  // Part 1: Direct PluginRegistry + PluginFuncDef borrowed-view verification.
  let mut reg = PluginRegistry::new();
  reg.register_builtin(If80ProbePlugin);
  let scope = PluginScope::new(TenantId::ROOT, SpiDatabaseId::new(1));
  reg.install_builtin_in(scope, "if80_static_probe", InstallExtOpt::default(), None)?;

  let entry = reg
    .builtin_catalog()
    .get("if80_static_probe")
    .ok_or("missing builtin probe")?;
  assert!(
    entry
      .func_li
      .iter()
      .all(|func| matches!(func.handler, PluginFuncHandler::ScalarPtr(_))),
    "every static probe scalar must bind PluginFuncHandler::ScalarPtr"
  );

  let fn_fixed = reg
    .resolve_func_in(scope, "if80_fixed_sum", 2)
    .ok_or("missing if80_fixed_sum")?
    .clone();
  let fn_text = reg
    .resolve_func_in(scope, "if80_text_probe", 2)
    .ok_or("missing if80_text_probe")?
    .clone();
  let fn_bytea = reg
    .resolve_func_in(scope, "if80_bytea_probe", 1)
    .ok_or("missing if80_bytea_probe")?
    .clone();
  let fn_ov1 = reg
    .resolve_func_in(scope, "if80_overload", 1)
    .ok_or("missing if80_overload/1")?
    .clone();
  let fn_ov2 = reg
    .resolve_func_in(scope, "if80_overload", 2)
    .ok_or("missing if80_overload/2")?
    .clone();

  let mut host = NoopPluginHost;
  let owned_fixed = [OwnedDatum::Int8(10), OwnedDatum::Int8(32)];
  let owned_text = [
    OwnedDatum::Text("x".repeat(4096).into()),
    OwnedDatum::Text("x".repeat(4096).into()),
  ];
  let OwnedDatum::Text(s) = &owned_text[0] else {
    panic!("expected Text datum, got {:?}", owned_text[0]);
  };
  let big_text_ptr = s.as_ptr() as usize;
  let owned_bytea = [OwnedDatum::Bytea(vec![0xAB_u8; 4096].into())];
  let OwnedDatum::Bytea(b) = &owned_bytea[0] else {
    panic!("expected Bytea datum, got {:?}", owned_bytea[0]);
  };
  let big_bytea_ptr = b.as_ptr() as usize;

  let _ = fn_fixed.eval_scalar(&owned_fixed, &mut host)?;
  let _ = fn_text.eval_scalar(&owned_text, &mut host)?;
  let _ = fn_bytea.eval_scalar(&owned_bytea, &mut host)?;
  assert_eq!(
    fn_ov1.invoke_scalar(&[Datum::Text("abc")], &mut host)?,
    OwnedDatum::Int4(3)
  );
  assert_eq!(
    fn_ov2.invoke_scalar(&[Datum::Text("abc"), Datum::Text("de")], &mut host)?,
    OwnedDatum::Int4(5)
  );
  reset_probe_counters();

  for i in 0_i64..10_000 {
    let args = [Datum::Int8(i), Datum::Int8(5)];
    let out = fn_fixed.invoke_scalar(&args, &mut host)?;
    assert_eq!(out, OwnedDatum::Int8(i + 5));
    let out2 = fn_fixed.eval_scalar(&owned_fixed, &mut host)?;
    assert_eq!(out2, OwnedDatum::Int8(42));
  }
  assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 20_000);
  assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

  for _ in 0..10_000 {
    let out = fn_text.eval_scalar(&owned_text, &mut host)?;
    assert_eq!(out, OwnedDatum::Bool(true));
  }
  assert_eq!(PTR_TEXT_CALLS.with(Cell::get), 10_000);
  assert_eq!(
    LAST_TEXT_PTR.with(Cell::get),
    big_text_ptr,
    "4 KiB text payload must be borrowed without copying"
  );
  assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

  for _ in 0..10_000 {
    let out = fn_bytea.eval_scalar(&owned_bytea, &mut host)?;
    assert_eq!(out, OwnedDatum::Int8(4096));
  }
  assert_eq!(PTR_BYTEA_CALLS.with(Cell::get), 10_000);
  assert_eq!(
    LAST_BYTEA_PTR.with(Cell::get),
    big_bytea_ptr,
    "4 KiB bytea payload must be borrowed without copying"
  );
  assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

  // Part 2: End-to-end SQL session verification (10k fixed, 10k x 4 KiB text/bytea,
  // NULL strictness, errors, cancel, overloads, and scope switch).
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_plugin_factory(|| If80ProbePlugin)
      .with_plugin_factory(|| If80V2StaticPlugin)
      .build_mock()
      .await?;

    let engine = instance.engine_handle();
    let (org_a, db_a, role_a) = engine
      .seed("if80_s_org_a", "if80_s_db", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("if80_s_org_b", "if80_s_db", "bob", TimeoutCeiling::default())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b).expect("auth lookup requires non-zero tenant and role ids").identity,
    );

    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_static_probe").await)?;
    sql(try_exec(&mut sess_b, "CREATE EXTENSION if80_static_v2").await)?;

    let null_out = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(NULL::int8, 5)").await)?;
    assert_cell_is_null(&null_out, 0, 0);

    let err_diag = try_exec(&mut sess_a, "SELECT if80_abort_probe(-1)")
      .await
      .err()
      .ok_or("expected diagnostic error")?;
    assert_eq!(err_diag.sqlstate, "XX999");

    let abort = AbortSource::new();
    abort.abort();
    let cancel_diag = sess_a
      .execute_simple(
        "SELECT if80_abort_probe(1)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("expected cancel error")?;
    assert_eq!(cancel_diag.sqlstate, "57014");

    reset_probe_counters();
    let ov_out = sql(
      try_exec(
        &mut sess_a,
        "SELECT if80_overload('hello'), if80_overload('hello', 'world!')",
      )
      .await,
    )?;
    assert_eq!(cell_text(&ov_out, 0, 0), "5");
    assert_eq!(cell_text(&ov_out, 0, 1), "11");
    assert_eq!(PTR_OVERLOAD_1_CALLS.with(Cell::get), 1);
    assert_eq!(PTR_OVERLOAD_2_CALLS.with(Cell::get), 1);

    reset_probe_counters();
    let scope_a1 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(10, 5)").await)?;
    let scope_b1 = sql(try_exec(&mut sess_b, "SELECT if80_fixed_sum(10, 5)").await)?;
    let scope_a2 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(10, 5)").await)?;
    assert_eq!(cell_text(&scope_a1, 0, 0), "15");
    assert_eq!(cell_text(&scope_b1, 0, 0), "105");
    assert_eq!(cell_text(&scope_a2, 0, 0), "15");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 2);
    assert_eq!(V2_PTR_CALLS.with(Cell::get), 1);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);
    assert_eq!(V2_DYN_CALLS.with(Cell::get), 0);

    sql(try_exec(&mut sess_a, "CREATE TABLE t10k_fixed (id int8 PRIMARY KEY)").await)?;
    for batch_start in (1_i64..=10_000).step_by(500) {
      let mut insert_sql = String::from("INSERT INTO t10k_fixed VALUES ");
      for offset in 0..500_i64 {
        if offset > 0 {
          insert_sql.push(',');
        }
        insert_sql.push_str(&format!("({})", batch_start + offset));
      }
      sql(try_exec(&mut sess_a, &insert_sql).await)?;
    }

    reset_probe_counters();
    let fixed_sql = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*), sum(if80_fixed_sum(id, 5)) FROM t10k_fixed",
      )
      .await,
    )?;
    assert_eq!(cell_text(&fixed_sql, 0, 0), "10000");
    assert_eq!(cell_text(&fixed_sql, 0, 1), "50055000");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 10_000);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

    sql(try_exec(&mut sess_a, "CREATE TABLE seed_blob (txt text, raw bytea)").await)?;
    let text_4k = "a".repeat(4096);
    let hex_4k = "ab".repeat(4096);
    sql(
      try_exec(
        &mut sess_a,
        &format!("INSERT INTO seed_blob VALUES ('{text_4k}', '\\x{hex_4k}')"),
      )
      .await,
    )?;
    sql(
      try_exec(
        &mut sess_a,
        "CREATE TABLE t10k_blob (id int8 PRIMARY KEY, txt text, raw bytea)",
      )
      .await,
    )?;
    for batch_start in (1_i64..=10_000).step_by(250) {
      let batch_end = (batch_start + 249).min(10_000);
      sql(
        try_exec(
          &mut sess_a,
          &format!(
            "INSERT INTO t10k_blob SELECT f.id, s.txt, s.raw FROM t10k_fixed f CROSS JOIN seed_blob s WHERE f.id BETWEEN {batch_start} AND {batch_end}"
          ),
        )
        .await,
      )?;
    }

    let _ = sql(
      try_exec(
        &mut sess_a,
        "SELECT if80_text_probe(txt, txt), if80_bytea_probe(raw) FROM t10k_blob WHERE id = 1",
      )
      .await,
    )?;
    reset_probe_counters();

    let blob_out = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*) FROM t10k_blob WHERE if80_text_probe(txt, txt) AND if80_bytea_probe(raw) = 4096",
      )
      .await,
    )?;
    assert_eq!(cell_text(&blob_out, 0, 0), "10000");
    assert_eq!(PTR_TEXT_CALLS.with(Cell::get), 10_000);
    assert_eq!(PTR_BYTEA_CALLS.with(Cell::get), 10_000);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[cfg(feature = "builtin_all")]
#[test]
fn if80_builtin_scalars_zero_alloc_and_unaccent_overload() -> TestResult {
  let mut reg = PluginRegistry::new();
  anydb_plugin::builtin_plugin_set().populate(&mut reg)?;
  let scope = PluginScope::new(TenantId::ROOT, SpiDatabaseId::new(1));

  // Verify zero dynamic scalar providers across every compiled-in extension.
  let mut ext_name_li = Vec::new();
  for (ext_name, entry) in reg.builtin_catalog().iter() {
    ext_name_li.push(ext_name.as_str().to_owned());
    let is_pgext = ext_name.as_str() == "anydb_pgext";
    for func in &entry.func_li {
      if func.handler.returns_set() {
        continue;
      }
      if is_pgext {
        assert!(
          matches!(func.handler, PluginFuncHandler::ScalarTagged(_, _)),
          "pgext scalar `{}` must bind ScalarTagged, got {:?}",
          func.name,
          func.handler
        );
      } else {
        assert!(
          matches!(func.handler, PluginFuncHandler::ScalarPtr(_)),
          "builtin `{}` scalar `{}` must bind ScalarPtr, got {:?}",
          ext_name.as_str(),
          func.name,
          func.handler
        );
      }
    }
  }
  assert!(ext_name_li.len() >= 9);
  for ext_name in ext_name_li {
    reg.install_builtin_in(scope, &ext_name, InstallExtOpt::default(), None)?;
  }

  let unaccent_1 = reg
    .resolve_func_in(scope, "unaccent", 1)
    .ok_or("missing unaccent/1")?
    .clone();
  let unaccent_2 = reg
    .resolve_func_in(scope, "unaccent", 2)
    .ok_or("missing unaccent/2")?
    .clone();
  let mut host = NoopPluginHost;
  assert_eq!(
    unaccent_1.invoke_scalar(&[Datum::Text("café")], &mut host)?,
    OwnedDatum::Text("cafe".into())
  );
  assert_eq!(
    unaccent_2.invoke_scalar(&[Datum::Text("unaccent"), Datum::Text("Été")], &mut host)?,
    OwnedDatum::Text("Ete".into())
  );

  let citext_eq = reg
    .resolve_func_in(scope, "citext_eq", 2)
    .ok_or("missing citext_eq")?
    .clone();
  let pgext_add = reg
    .resolve_func_in(scope, "u8_u8_pl", 2)
    .ok_or("missing u8_u8_pl")?
    .clone();

  let citext_args = [
    OwnedDatum::Text("A".repeat(4096).into()),
    OwnedDatum::Text("a".repeat(4096).into()),
  ];
  let pgext_args = [OwnedDatum::Uint1(10), OwnedDatum::Uint1(22)];

  for _ in 0..10_000 {
    assert_eq!(
      citext_eq.eval_scalar(&citext_args, &mut host)?,
      OwnedDatum::Bool(true)
    );
    assert_eq!(
      pgext_add.eval_scalar(&pgext_args, &mut host)?,
      OwnedDatum::Uint1(32)
    );
  }

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "if80_bi_org",
        "if80_bi_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      engine,
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    sql(try_exec(&mut sess, "CREATE EXTENSION unaccent").await)?;
    sql(try_exec(&mut sess, "CREATE EXTENSION citext").await)?;
    sql(try_exec(&mut sess, "CREATE EXTENSION pgcrypto").await)?;
    sql(try_exec(&mut sess, "CREATE EXTENSION anydb_pgext").await)?;

    let unacc = sql(
      try_exec(
        &mut sess,
        "SELECT unaccent('Été'), unaccent('unaccent', 'Été'), unaccent(NULL::text)",
      )
      .await,
    )?;
    assert_eq!(cell_text(&unacc, 0, 0), "Ete");
    assert_eq!(cell_text(&unacc, 0, 1), "Ete");
    assert_cell_is_null(&unacc, 0, 2);

    let bad_dict = try_exec(&mut sess, "SELECT unaccent('other_dict', 'foo')")
      .await
      .err()
      .ok_or("unknown unaccent dictionary must error")?;
    assert_eq!(bad_dict.sqlstate, "42704");

    let text_4k_a = "A".repeat(4096);
    let text_4k_b = "a".repeat(4096);
    let hex_4k = "cd".repeat(4096);
    let sql_res = sql(
      try_exec(
        &mut sess,
        &format!(
          "SELECT citext_eq('{text_4k_a}'::citext, '{text_4k_b}'::citext), \
           octet_length(digest('\\x{hex_4k}'::bytea, 'sha256')), \
           u8_u8_pl(12::uint1, 30::uint1)"
        ),
      )
      .await,
    )?;
    assert_eq!(cell_text(&sql_res, 0, 0), "t");
    assert_eq!(cell_text(&sql_res, 0, 1), "32");
    assert_eq!(cell_text(&sql_res, 0, 2), "42");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

type MockEngineResult = Result<Rc<EngineCtx<ScopedMemKvStore>>, Box<dyn error::Error>>;

fn core_engine_with_plugins(
  cluster: &MockKvCluster,
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
) -> MockEngineResult {
  let codec: KeyspaceCodec = cluster.codec(&cfg.keyspace)?;
  let engine = EngineCtx::from_backend_with_keyspace(cluster.scoped(codec.clone()), codec, cfg)?;
  engine.apply_plugin_set(plugin_set)?;
  Ok(Rc::new(engine))
}

#[test]
fn if80_dual_core_unload_reload_and_unpinned_io_cfg() -> TestResult {
  reset_probe_counters();

  let (_close, stop) = mpmc::null_async();
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (worker_tx, worker_rx) = mpmc::bounded_async::<usize>(4);
  let cfg = AnyDbConfig {
    worker_core_cnt: 2,
    ..AnyDbConfig::default()
  };
  let mut io_cfg = CoreIoCtxCfg::new();
  io_cfg.sched_max_cost = 64;
  io_cfg.fixed_buf_slots = 16;

  let plugin_set = PluginSet::new().with_plugin(If80ProbePlugin);
  let rt = TopologyRuntime {
    plugin_set: &plugin_set,
    boot: |cfg: AnyDbConfig, _core| async move {
      let cluster = MockKvCluster::new();
      let codec = cluster
        .register_keyspace(&cfg.keyspace)
        .map_err(|err| anydb_pg_engine::Error::Config(Box::new(err.to_string())))?;
      EngineCtx::from_backend_with_keyspace(cluster.scoped(codec.clone()), codec, &cfg)
    },
  };
  let boot_li =
    run_topology_unpinned_with_boot_io::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
      cfg,
      io_cfg,
      rt,
      &stop,
      &src_rx,
      move |worker, _engine, _inv| {
        let worker_tx = worker_tx.clone();
        async move {
          worker_tx
            .send(worker)
            .await
            .map_err(|_| String::from("worker channel closed"))?;
          Ok(())
        }
      },
    )?;
  drop(src_tx);
  assert_eq!(boot_li.len(), 3, "expected 1 infra + 2 SQL worker cores");
  let mut seen_workers = [worker_rx.try_recv()?, worker_rx.try_recv()?];
  seen_workers.sort_unstable();
  assert_eq!(seen_workers, [1, 2]);

  let mock_rt = MockRuntime::new()?;
  mock_rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let _ = cluster.register_keyspace(&cfg.keyspace)?;
    let dual_plugins = PluginSet::new()
      .with_plugin(If80ProbePlugin)
      .with_plugin(If80V2StaticPlugin);
    let core_a = core_engine_with_plugins(&cluster, &cfg, &dual_plugins)?;
    let core_b = core_engine_with_plugins(&cluster, &cfg, &dual_plugins)?;

    let (org, db, role) = core_a
      .seed(
        "if80_dc_org",
        "if80_dc_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let _ = core_a
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&core_a),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&core_b),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_static_probe").await)?;
    core_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    reset_probe_counters();
    let out_a1 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(4, 6)").await)?;
    let out_b1 = sql(try_exec(&mut sess_b, "SELECT if80_fixed_sum(4, 6)").await)?;
    assert_eq!(cell_text(&out_a1, 0, 0), "10");
    assert_eq!(cell_text(&out_b1, 0, 0), "10");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 2);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

    sql(try_exec(&mut sess_a, "DROP EXTENSION if80_static_probe").await)?;
    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_static_v2").await)?;
    core_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    reset_probe_counters();
    let out_a2 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(4, 6)").await)?;
    let out_b2 = sql(try_exec(&mut sess_b, "SELECT if80_fixed_sum(4, 6)").await)?;
    assert_eq!(cell_text(&out_a2, 0, 0), "70");
    assert_eq!(cell_text(&out_b2, 0, 0), "70");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 0);
    assert_eq!(V2_PTR_CALLS.with(Cell::get), 2);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);
    assert_eq!(V2_DYN_CALLS.with(Cell::get), 0);

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
