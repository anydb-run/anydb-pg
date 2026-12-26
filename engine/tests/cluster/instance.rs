//! Instance assembly, cross-core routing and embedded SQL behaviour.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{ChangeWatcher, InvalidationKey};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, Error, WorkerReq, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi, TransactionStatus};
use anydb_spi_tenant::CapMask;
use hio::MockRuntime;
use hio_chan::mpmc;
use hio_sync::AbortSource;
use support::SimEngine;

use crate::{support, topology as support_topology};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

#[test]
fn instance_owns_one_infra_core_plus_worker() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: 2,
      ..AnyDbConfig::default()
    };
    let instance = support::new_instance(cfg).await?;
    assert_eq!(instance.worker_core_cnt(), 2);
    assert_eq!(instance.core_cnt(), instance.core_li().len());
    assert!(instance.infra_core().is_infra());
    assert_eq!(instance.worker_core_li().count(), instance.core_cnt() - 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn duplicate_instance_is_rejected_until_the_first_is_dropped() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let first = support::new_instance(AnyDbConfig::default()).await?;
    assert!(matches!(
      support::new_instance(AnyDbConfig::default()).await,
      Err(Error::DuplicateInstance)
    ));
    drop(first);
    let _second = support::new_instance(AnyDbConfig::default()).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_core_invalidation_reaches_every_worker() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: 2,
      ..AnyDbConfig::default()
    };
    let mut instance = support::new_instance(cfg).await?;
    let msg = CatalogInvalidation::Table {
      org_id: 7,
      db_id: 9,
      schema_id: 1,
      table_id: 42,
      new_epoch: 3,
    };
    let sent = instance.broadcast_invalidation(msg);
    assert_eq!(sent, instance.core_cnt() - 1);
    assert_eq!(instance.invalidation_cnt(), sent as u64);
    assert!(instance.drain_invalidation(0).is_empty());
    let expected = InvalidationKey::Table {
      org_id: OrgId::new(7),
      db_id: DatabaseId::new(9),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(42),
      new_epoch: 3,
    };
    for core in 1..instance.core_cnt() {
      assert_eq!(instance.drain_invalidation(core), vec![expected]);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn control_queues_cross_to_the_infra_core() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let req = WorkerReq {
      worker: 1,
      kind: 3,
      org_id: 1,
      db_id: 1,
      seq: 1,
    };
    assert!(instance.submit_worker_req(req));
    assert_eq!(instance.drain_worker_req(), vec![req]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn embedded_session_executes_constant_and_guc() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    let out = sql(session.execute("SELECT 1 AS one, 'x' AS two").await)?;
    assert_eq!(out.col_li, vec!["one", "two"]);
    assert_eq!(
      out.row_li,
      vec![vec![Some(b"1".to_vec()), Some(b"x".to_vec())]]
    );
    let set_out = sql(session.execute("SET statement_timeout = '1s'").await)?;
    assert_eq!(set_out.tag, "SET");
    let out = sql(session.execute("SHOW statement_timeout").await)?;
    assert_eq!(out.row_li, vec![vec![Some(b"1s".to_vec())]]);
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    let begin_out = sql(session.execute("BEGIN").await)?;
    assert_eq!(begin_out.tag, "BEGIN");
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);
    let commit_out = sql(session.execute("COMMIT").await)?;
    assert_eq!(commit_out.tag, "COMMIT");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn four_layer_timeout_never_exceeds_the_org_ceiling() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let ceiling = TimeoutCeiling {
      statement_ms: 100,
      ..TimeoutCeiling::default()
    };
    let org = instance.engine().create_org("acme", ceiling).await?;
    let db = instance
      .engine()
      .create_database(OrgId::new(org.tenant_id), "acme_db", RoleId::new(9))
      .await?;
    instance
      .engine()
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "alice",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let mut session = sql(instance.session_as("acme", "acme_db", "alice").await)?;
    assert_eq!(session.effective_timeout().statement_ms, 100);
    sql(session.execute("SET statement_timeout = '50ms'").await)?;
    assert_eq!(session.effective_timeout().statement_ms, 50);
    let err = session
      .execute("SET statement_timeout = '5s'")
      .await
      .expect_err("a session cannot widen the org ceiling");
    assert_eq!(err.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn billing_views_require_privilege() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let org = instance
      .engine()
      .create_org("acme", TimeoutCeiling::default())
      .await?;
    let db = instance
      .engine()
      .create_database(OrgId::new(org.tenant_id), "acme_db", RoleId::new(9))
      .await?;
    instance
      .engine()
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "reader",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let mut session = sql(instance.session_as("acme", "acme_db", "reader").await)?;
    let err = session
      .execute("SELECT * FROM pg_stat_org_usage")
      .await
      .expect_err("billing views are protected");
    assert_eq!(err.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn identity_insert_allocates_sequentially_and_reads_back() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE t (id int8 GENERATED ALWAYS AS IDENTITY, name text)")
        .await,
    )?;
    sql(session.execute("INSERT INTO t (name) VALUES ('a')").await)?;
    sql(session.execute("INSERT INTO t (name) VALUES ('b')").await)?;
    let out = sql(session.execute("SELECT * FROM t").await)?;
    assert_eq!(out.col_li, vec!["id", "name"]);
    assert_eq!(
      out.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"a".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"b".to_vec())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn n_plus_one_pinned_topology_boots_and_reaches_every_core() -> TestResult {
  use anydb_pg_engine::instance::CoreRole;

  let (_close, stop) = mpmc::null_async();
  let (_src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
  let cfg = AnyDbConfig {
    worker_core_cnt: 2,
    ..AnyDbConfig::default()
  };
  let boot_li =
    support_topology::run_mock_topology(cfg, &stop, &src_rx, |worker, engine, rx| async move {
      assert!(worker > 0);
      let _ = (&engine, &rx);
      Ok(())
    })?;
  assert_eq!(boot_li.len(), 3);
  assert_eq!(boot_li[0].core_idx, 0);
  assert_eq!(boot_li[0].role, CoreRole::Infra);
  assert!(boot_li[1..].iter().all(|boot| boot.role == CoreRole::Sql));
  assert!(
    boot_li
      .iter()
      .enumerate()
      .all(|(index, boot)| boot.core_idx == index)
  );
  Ok(())
}

#[test]
fn hio_run_each_smoke() -> TestResult {
  #[cfg(target_os = "macos")]
  use hio::rt::run_each_unpinned_with;
  #[cfg(not(target_os = "macos"))]
  use hio::topo::Placement;
  let (tx, rx) = mpmc::bounded_async::<usize>(3);
  let body = |ctx: hio::CoreCtx| {
    let tx = &tx;
    async move {
      let sent = tx.send(ctx.core_idx).await.is_ok();
      (ctx.core_idx, sent)
    }
  };
  #[cfg(target_os = "macos")]
  let out = run_each_unpinned_with(3, |_, _, b| b, body)?;
  #[cfg(not(target_os = "macos"))]
  let out = hio::run_each(3, Placement::Auto, body)?;
  assert_eq!(out, vec![(0, true), (1, true), (2, true)]);
  let mut got = Vec::new();
  while let Ok(v) = rx.try_recv() {
    got.push(v);
  }
  assert_eq!(got.len(), 3);
  Ok(())
}

#[test]
fn broadcast_invalidation_wakes_every_worker_gate() -> TestResult {
  use anydb_base::Tso;
  #[cfg(target_os = "macos")]
  use hio::rt::run_each_unpinned_with;
  use hio::rt::tuning::{CORE_NOTIFIED, CORE_SLEEPING, CoreState};
  #[cfg(not(target_os = "macos"))]
  use hio::{run_each, topo::Placement};

  #[cfg(target_os = "macos")]
  let wake_li = run_each_unpinned_with(3, |_, _, b| b, |ctx| async move { ctx.local_wake() })?;
  #[cfg(not(target_os = "macos"))]
  let wake_li = run_each(3, Placement::Auto, |ctx| async move { ctx.local_wake() })?;
  let state_li = [CoreState::new(), CoreState::new(), CoreState::new()];
  for state in &state_li {
    state.enter_sleep();
    assert_eq!(state.load(), CORE_SLEEPING);
  }
  let watcher = ChangeWatcher::new_with_state(
    0,
    vec![
      (wake_li[0].clone(), state_li[0].clone()),
      (wake_li[1].clone(), state_li[1].clone()),
      (wake_li[2].clone(), state_li[2].clone()),
    ],
    4,
  )?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_sys_meta(1, Vec::new())?;
  router.watch_sys_meta(2, Vec::new())?;
  let msg = InvalidationKey::Table {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    new_epoch: 5,
  };
  let report = router.publish_invalidation(msg, Tso::new(5))?;
  assert_eq!(report.queued_core_cnt, 2);
  assert_eq!(router.wake_state(1)?, CORE_NOTIFIED);
  assert_eq!(router.wake_state(2)?, CORE_NOTIFIED);
  for worker in &worker_li {
    let mut out = Vec::new();
    worker.drain(&mut out, 4);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].invalidation(), Some(msg));
  }
  Ok(())
}

#[test]
fn cross_core_sys_meta_embed_reloads_on_invalidation() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine_a = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine_a
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let abort = AbortSource::new();
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth.clone());
    for stmt in [
      "CREATE TABLE items (id int8 PRIMARY KEY, label text)",
      "INSERT INTO items (id, label) VALUES (1, 'one')",
      "CREATE VIEW items_v AS SELECT id, label FROM items",
      "CREATE FUNCTION fn_five() RETURNS int AS $$ BEGIN RETURN 5; END; $$ LANGUAGE plpgsql",
    ] {
      sql(
        sess_a
          .execute_simple(stmt, TimeoutBudget::empty(), &abort.token())
          .await,
      )?;
    }

    let engine_b = Rc::new(engine_a.clone_core(&cfg)?);
    engine_b.apply_invalidation(CatalogInvalidation::All { new_epoch: 99 });
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth);
    // Test routine invocation first to verify `exec_tier2` syncs the embedded snapshot row before lookup.
    let fn_out = sql(
      sess_b
        .execute_simple("SELECT fn_five()", TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    let ExecOutput::RowSet(fn_batch) = &fn_out[0] else {
      return Err("expected query rows for function".into());
    };
    assert_eq!(fn_batch.row_li[0][0], Some(b"5".as_slice()));
    let view_out = sql(
      sess_b
        .execute_simple(
          "SELECT id, label FROM items_v ORDER BY id",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await,
    )?;
    let ExecOutput::RowSet(view_batch) = &view_out[0] else {
      return Err("expected query rows for view".into());
    };
    assert_eq!(view_batch.row_li.len(), 1);
    let mut got_row = Vec::with_capacity(view_batch.row_li[0].len());
    for cell in view_batch.row_li[0].iter() {
      got_row.push(cell.as_deref().map(<[u8]>::to_vec));
    }
    assert_eq!(got_row, vec![Some(b"1".to_vec()), Some(b"one".to_vec())]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn topology_worker_receives_invalidation_through_the_watcher() -> TestResult {
  use anydb_cdc::InvalidationKey;

  let (_close, stop) = mpmc::null_async();
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (got_tx, got_rx) = mpmc::bounded_async::<InvalidationKey>(4);
  let msg = CatalogInvalidation::Table {
    org_id: 3,
    db_id: 4,
    schema_id: 5,
    table_id: 6,
    new_epoch: 7,
  };
  let cfg = AnyDbConfig {
    worker_core_cnt: 1,
    ..AnyDbConfig::default()
  };
  let boot_li =
    support_topology::run_mock_topology(cfg, &stop, &src_rx, move |worker, engine, mut inv| {
      let got_tx = got_tx.clone();
      let src_tx = src_tx.clone();
      async move {
        assert_eq!(worker, 1);
        engine
          .ensure_org_dbs_loaded(OrgId::new(3), TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?;
        src_tx
          .send(msg)
          .await
          .map_err(|_| String::from("source channel closed"))?;
        let key = loop {
          let event = inv.recv().await.map_err(|err| err.to_string())?;
          let key = event.invalidation().ok_or("invalidation payload")?;
          if key != InvalidationKey::NodeLease {
            break key;
          }
        };
        got_tx
          .send(key)
          .await
          .map_err(|_| String::from("result channel closed"))?;
        Ok(())
      }
    })?;
  assert_eq!(boot_li.len(), 2);
  let key = got_rx.try_recv()?;
  assert_eq!(
    key,
    InvalidationKey::Table {
      org_id: OrgId::new(3),
      db_id: DatabaseId::new(4),
      schema_id: SchemaId::new(5),
      table_id: TableId::new(6),
      new_epoch: 7,
    }
  );
  Ok(())
}

#[test]
fn full_worker_ring_degrades_to_a_full_invalidation() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let msg = CatalogInvalidation::Table {
      org_id: 1,
      db_id: 2,
      schema_id: 3,
      table_id: 4,
      new_epoch: 5,
    };
    // Fill the 2048-slot worker ring and overflow distinct org buckets past
    // the deferred cap so the backlog degrades into a full invalidation.
    for _ in 0..2048 {
      let _ = instance.broadcast_invalidation(msg);
    }
    for org_id in 1..=300 {
      let _ = instance.broadcast_invalidation(CatalogInvalidation::Org { org_id });
    }
    let first_li = instance.drain_invalidation(1);
    assert_eq!(first_li.len(), 2048);
    assert!(first_li.iter().all(|key| *key != InvalidationKey::All));
    // The next publication first flushes the merged full-invalidation mark.
    let _ = instance.broadcast_invalidation(msg);
    let tail_li = instance.drain_invalidation(1);
    assert_eq!(tail_li.first(), Some(&InvalidationKey::All));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn n_plus_one_topology_reports_sql_boot_root_cause_over_infra_symptom() -> TestResult {
  use anydb_mock_kv::spi::ScopedMemKvStore;
  use anydb_pg_engine::{TopologyRuntime, cdc_feed::BackgroundCdcFeed, run_topology_with_boot};
  use anydb_plugin_core::PluginSet;

  let (_close, stop) = mpmc::null_async();
  let (_src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let cfg = AnyDbConfig {
    worker_core_cnt: 1,
    ..AnyDbConfig::default()
  };
  let plugin_set = PluginSet::new();
  let rt = TopologyRuntime {
    plugin_set: &plugin_set,
    boot: |cfg, core| async move {
      if core == 1 {
        return Err(Error::Config(Box::new(String::from(
          "sql core 1 root boot error",
        ))));
      }
      support::mock_engine(&cfg)
    },
  };
  let err = run_topology_with_boot::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
    cfg,
    rt,
    &stop,
    &src_rx,
    |_worker, _engine, _rx| async { Ok(()) },
  )
  .expect_err("SQL core boot failure must abort topology boot");
  assert!(
    err.to_string().contains("sql core 1 root boot error"),
    "expected SQL core root cause instead of Infra symptom, got: {err}"
  );
  Ok(())
}
