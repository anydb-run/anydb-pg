//! Instance assembly, cross-core routing and embedded SQL behaviour.

use std::{error, rc::Rc};

use anydb_base::{
  DatabaseId, EngineKind, OrgId, RoleId, RoleScope, SchemaId, TableId, TimeoutBudget,
  TimeoutCeiling, UsageSlice,
};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{ChangeWatcher, InvalidationKey};
use anydb_pg_engine::{EmbedSqlSession, WorkerReq, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi, TransactionStatus};
use anydb_runtime::{AnyDbConfig, Error};
use anydb_usage::{
  SYS_USAGE_CPU_HOURLY, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ORG_HOURLY, UsageStore, UsageTarget,
  table_range,
};
use hio::{MockRuntime, chan::mpmc};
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
fn usage_and_control_queues_cross_to_the_infra_core() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      1,
      OrgId::new(1),
      DatabaseId::new(1),
      RoleId::new(1),
    );
    slice.cpu_ns = 10_000;
    slice.sql_cpu_us = 10;
    slice.window_start_ms = 5;
    assert!(instance.flush_usage(slice));
    assert_eq!(instance.compact_usage(), 1);
    assert_eq!(
      instance
        .usage_rollup()
        .borrow()
        .org_total(1)
        .expect("org total")
        .sql_cpu_us,
      10
    );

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
    assert!(
      session
        .execute("SET statement_timeout = '1s'")
        .await
        .is_ok()
    );
    let out = sql(session.execute("SHOW statement_timeout").await)?;
    assert_eq!(out.row_li, vec![vec![Some(b"1s".to_vec())]]);
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    assert!(session.execute("BEGIN").await.is_ok());
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);
    assert!(session.execute("COMMIT").await.is_ok());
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
      .create_database(org.org_id, "acme_db", RoleId::new(9))
      .await?;
    instance
      .engine()
      .create_role(
        org.org_id,
        db.db_id,
        "alice",
        RoleScope::DatabaseScoped,
        None,
      )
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
      .create_database(org.org_id, "acme_db", RoleId::new(9))
      .await?;
    instance
      .engine()
      .create_role(
        org.org_id,
        db.db_id,
        "reader",
        RoleScope::DatabaseScoped,
        None,
      )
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
  use hio::topo::Placement;
  let (tx, rx) = mpmc::bounded_async::<usize>(3);
  let out = hio::run_each(3, Placement::Auto, |ctx| {
    let tx = &tx;
    async move {
      let sent = tx.send(ctx.core_idx).await.is_ok();
      (ctx.core_idx, sent)
    }
  })?;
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
  use hio::{
    rt::tuning::{CORE_NOTIFIED, CORE_SLEEPING, CoreState},
    run_each,
    topo::Placement,
  };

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
    let auth = auth_lookup(org.clone(), database.clone(), role.clone())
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
fn usage_slice_persists_and_mirrors_into_the_rollup() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let node_id = instance.engine().node_id.get();
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      OrgId::new(1),
      DatabaseId::new(10),
      RoleId::new(1),
    );
    slice.user_id = 42;
    slice.cpu_ns = 350_123;
    slice.sql_cpu_us = 350;
    slice.read_op_cnt = 5;
    slice.write_op_cnt = 2;
    slice.processed_byte_cnt = 100;
    slice.write_byte_cnt = 20;
    slice.window_start_ms = 1_000;
    assert!(instance.flush_usage(slice));
    assert_eq!(instance.compact_usage(), 1);
    {
      let rollup = instance.usage_rollup();
      let rollup = rollup.borrow();
      let total = rollup.org_total(1).expect("org rollup");
      assert_eq!(total.sql_cpu_us, 350);
      assert_eq!(total.read_op_cnt, 5);
      assert_eq!(total.write_op_cnt, 2);
    }
    let _ = instance.infra_tick().await?;

    let source = AbortSource::new();
    let abort = source.token();
    let budget = TimeoutBudget::empty();
    let store = instance.engine().usage_store()?;
    assert!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_CPU_HOURLY),
          budget,
          &abort,
        )
        .await?
        .is_empty(),
      "a normal heartbeat must not close the shared window"
    );
    instance.shutdown().await?;
    let engine_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert!(engine_li.is_empty());
    let sys_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_ORG_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert!(sys_li.is_empty());
    let rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_CPU_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0].value[..], &350_123_u128.to_be_bytes());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn internal_usage_is_observed_but_not_billed() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let node_id = instance.engine().node_id.get();
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      OrgId::new(0),
      DatabaseId::new(10),
      RoleId::new(1),
    )
    .with_internal(true);
    slice.sql_cpu_us = 30;
    slice.window_start_ms = 1_000;
    assert!(instance.flush_usage(slice));
    // The internal delta is observed by the mirror but consumes no billable
    // drain quota.
    assert_eq!(instance.compact_usage(), 0);
    let rollup = instance.usage_rollup();
    let rollup = rollup.borrow();
    assert!(rollup.org_total(0).is_none());
    let text = rollup.render_prometheus();
    let needle =
      format!("anydb_usage_internal_sql_cpu_us_total{{engine=\"pg\",node_id=\"{node_id}\"}} 30");
    assert!(text.contains(&needle), "{text}");
    assert!(!text.contains("anydb_usage_sql_cpu_us_total{engine=\"pg\",org_id=\"0\""));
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
  src_tx.try_send(msg)?;
  let cfg = AnyDbConfig {
    worker_core_cnt: 1,
    ..AnyDbConfig::default()
  };
  let boot_li =
    support_topology::run_mock_topology(cfg, &stop, &src_rx, move |worker, engine, mut inv| {
      let got_tx = got_tx.clone();
      async move {
        assert_eq!(worker, 1);
        let _ = &engine;
        let event = inv.recv().await.map_err(|err| err.to_string())?;
        let key = event.invalidation().ok_or("invalidation payload")?;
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
    // Fill the 2048-slot worker ring and keep publishing past it.
    for _ in 0..2100 {
      let _ = instance.broadcast_invalidation(msg);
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
