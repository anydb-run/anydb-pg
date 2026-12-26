//! Dropped table and index ranges are queued for safe-point destruction.

use std::{error, mem, rc::Rc};

use anydb_base::{LeaseOwnerId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{CatalogMutation, TableExtList, commit_mutation_li, gc_task_open_key, obj_key};
use anydb_ddl::{GcAdvance, GcQueue, GcRun, GcTarget, GcTask, SafePointSet, physical_range_li};
use anydb_index::index_prefix;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_spi_type::{EngineId, KeyspaceSlot};
use ddl::new_session;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{ddl, probe_store::ProbeStore, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn stale_plan_commit_is_rejected_by_the_schema_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8)").await?;
    let mut meta = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    // A remote node commits the next descriptor version; this core keeps the
    // old snapshot until CDC invalidates it.
    meta.table_version = meta.table_version.saturating_add(1);
    engine
      .probe()
      .kv
      .put_table_with_ext(
        &meta,
        engine.db_epoch(org, db),
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await?;
    // An autocommit statement retries the stale fence against a refreshed
    // snapshot, so the fence must be observed inside an explicit transaction,
    // where it surfaces at commit time instead of being replayed.
    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO t (id) VALUES (1)").await?;
    let err = run(&mut session, "COMMIT")
      .await
      .expect_err("stale plan must be fenced");
    assert!(
      err.to_string().contains("40001"),
      "unexpected diagnostic: {err}"
    );
    Ok(())
  })
}

#[test]
fn dropped_index_and_table_ranges_reach_the_gc_queue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8, v int8)").await?;
    run(&mut session, "CREATE INDEX t_v ON t (v)").await?;
    run(&mut session, "INSERT INTO t (id, v) VALUES (1, 10)").await?;

    let table_meta = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    let phys_table_id = table_meta.phys_table_id;
    let index_id = table_meta.index_li.first().ok_or("index missing")?.index_id;

    run(&mut session, "DROP INDEX t_v").await?;
    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    let index_prefix = index_prefix(phys_table_id, index_id)?;
    assert!(
      pending.iter().any(|task| task
        .range_li
        .iter()
        .any(|(start, _)| start == &index_prefix)),
      "dropped index range was not queued"
    );

    run(&mut session, "DROP TABLE t").await?;
    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    assert!(
      pending
        .iter()
        .any(|task| task.range_li.contains(&physical_range_li(phys_table_id)[0])),
      "dropped table range was not queued"
    );
    Ok(())
  })
}

#[test]
fn drop_column_queues_dependent_index_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8, v int8)").await?;
    run(&mut session, "CREATE INDEX t_v ON t (v)").await?;
    run(&mut session, "INSERT INTO t (id, v) VALUES (1, 10)").await?;
    let table_meta = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    let phys_table_id = table_meta.phys_table_id;
    let index_id = table_meta.index_li.first().ok_or("index missing")?.index_id;

    run(&mut session, "ALTER TABLE t DROP COLUMN v").await?;
    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    let index_prefix = index_prefix(phys_table_id, index_id)?;
    let task = pending
      .iter()
      .find(|task| {
        task
          .range_li
          .iter()
          .any(|(start, _)| start == &index_prefix)
      })
      .ok_or("dependent index range was not queued")?;
    assert!(
      task.is_finalised(),
      "the dependent index task must be finalised"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_action_drop_column_queues_dependent_index_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8, a int8, b int8)").await?;
    run(&mut session, "CREATE INDEX t_a ON t (a)").await?;
    run(&mut session, "CREATE INDEX t_b ON t (b)").await?;
    let table_meta = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    let phys_table_id = table_meta.phys_table_id;
    let index_id_li: Vec<_> = table_meta
      .index_li
      .iter()
      .map(|item| item.index_id)
      .collect();

    run(&mut session, "ALTER TABLE t DROP COLUMN a, DROP COLUMN b").await?;
    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    for index_id in index_id_li {
      let index_prefix = index_prefix(phys_table_id, index_id)?;
      assert!(
        pending.iter().any(|task| task
          .range_li
          .iter()
          .any(|(start, _)| start == &index_prefix)),
        "dependent index range was not queued by a multi-action ALTER"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn same_transaction_column_ddl_refreshes_the_planned_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, _org, _db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8)").await?;
    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO t (id) VALUES (1)").await?;
    // The insert pinned the pre-DDL descriptor version; the online ADD COLUMN
    // bumps it, so the same transaction must refresh its fence before commit.
    run(&mut session, "ALTER TABLE t ADD COLUMN v int8").await?;
    run(&mut session, "COMMIT").await?;
    let missing = engine.probe().dir.borrow().table(_org, _db, "t").is_none();
    assert!(!missing, "table disappeared after the DDL");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn child_partition_target_is_fenced_at_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE p (k int8, v int8) PARTITION BY RANGE (k)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO p VALUES (5, 1)").await?;
    // A remote node advances the child descriptor while this transaction holds
    // the row it inserted into that child.
    let mut child = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "p1")
      .ok_or("child partition missing")?
      .meta
      .clone();
    child.table_version = child.table_version.saturating_add(1);
    engine
      .probe()
      .kv
      .put_table_with_ext(
        &child,
        engine.db_epoch(org, db),
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await?;
    let err = run(&mut session, "COMMIT")
      .await
      .expect_err("the child fence must reject a stale commit");
    assert!(
      err.to_string().contains("40001"),
      "unexpected diagnostic: {err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ddl_executor_gc_tasks_carry_the_pg_engine_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, _org, _db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8)").await?;
    run(&mut session, "DROP TABLE t").await?;
    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    let task = pending.last().ok_or("dropped table task was not queued")?;
    assert_eq!(
      task.slot,
      KeyspaceSlot::Engine(EngineId::PG),
      "PG DDL tasks must carry the PG engine keyspace slot"
    );
    assert_eq!(
      task.keyspace_id,
      engine.probe().keyspace.id().get(),
      "the task keyspace must match the engine data keyspace"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn open_gc_task_is_repaired_and_drained() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    metric.ts_offset_ms.set(1_000_000);
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org_meta, db_meta, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org = OrgId::new(org_meta.tenant_id);
    let db = db_meta.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_meta, db_meta, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    run(&mut session, "CREATE TABLE t (id int8)").await?;
    let table = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    let backend = engine.kv_backend();
    let obj = obj_key(
      org.get(),
      db.get(),
      table.schema_id.get(),
      table.table_id.get(),
    );
    // Simulate a crash between the descriptor commit and `GcQueue::finalise`:
    // the deletion and the open task share one catalog transaction.
    let start_ts = engine.probe().tso.tso().await?;
    let task_id = engine.probe().tso.tso().await?;
    let mut task = GcTask::new(
      task_id,
      org.get(),
      start_ts,
      table.phys_table_id,
      physical_range_li(table.phys_table_id),
    );
    task.stamp_keyspace(engine.probe().keyspace, KeyspaceSlot::Engine(EngineId::PG));
    let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
    commit_mutation_li(
      &backend,
      vec![
        CatalogMutation::delete(&obj),
        CatalogMutation::put(&gc_key, &task.encode()?).with_cond(WriteCond::IfAbsent),
      ],
      TimeoutBudget::empty(),
    )
    .await?;
    let pending = GcQueue::new()
      .pending_li(&backend, TimeoutBudget::empty())
      .await?;
    let repaired = pending
      .iter()
      .find(|item| item.task_id == task_id)
      .cloned()
      .ok_or("open task was not recovered")?;
    assert!(
      repaired.is_finalised(),
      "an open task must be repaired from its durable row"
    );
    let codec = engine.probe().keyspace.clone();
    let owner = LeaseOwnerId::new([1_u8; 16]);
    // Advance past the 600s GC lifetime horizon so `repaired.drop_ts` is eligible.
    metric.ts_offset_ms.set(2_000_000);
    let lease = GcQueue::acquire_lease(
      engine.probe().kv,
      codec.id().get(),
      owner,
      2_000_000,
      60_000,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("gc lease must succeed")?;
    let stamp = anydb_ddl::GcLeaseStamp {
      keyspace_id: codec.id().get(),
      owner_id: lease.owner_id.get(),
      lease_epoch: lease.lease_epoch,
    };
    let safe_point = SafePointSet::new();
    safe_point.register(codec.id().get());
    let target_li = [
      GcTarget::new(KeyspaceSlot::Sys, codec.clone(), &backend),
      GcTarget::new(KeyspaceSlot::Engine(EngineId::PG), codec.clone(), &backend),
    ];
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    // Move the queue out so no `RefMut` is held across the drain round trip.
    let mut queue = mem::take(&mut *engine.gc_queue().borrow_mut());
    let destroyed = queue
      .advance_and_drain_routed(
        &target_li,
        &codec,
        &safe_point,
        &backend,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: repaired.drop_ts,
            ttl: 600,
          },
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;
    *engine.gc_queue().borrow_mut() = queue;
    assert!(destroyed > 0, "the repaired task must be drained");
    let after = GcQueue::new()
      .pending_li(&backend, TimeoutBudget::empty())
      .await?;
    assert!(
      after.iter().all(|item| item.task_id != task_id),
      "the drained task must leave SYS_GC_TASK"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn detach_partition_keeps_the_child_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE p (k int8, v int8) PARTITION BY RANGE (k)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    run(&mut session, "INSERT INTO p VALUES (5, 1)").await?;
    run(&mut session, "ALTER TABLE p DETACH PARTITION p1").await?;
    // The detached table remains queryable as a standalone relation.
    run(&mut session, "SELECT * FROM p1").await?;
    // The parent no longer routes keys into it.
    let err = run(&mut session, "INSERT INTO p VALUES (5, 2)")
      .await
      .expect_err("detached partition must not receive new rows");
    assert!(
      err.to_string().contains("no partition"),
      "unexpected diagnostic: {err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn autocommit_stale_plan_retries_after_catalog_refresh() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8)").await?;
    let mut meta = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    meta.table_version = meta.table_version.saturating_add(1);
    engine
      .probe()
      .kv
      .put_table_with_ext(
        &meta,
        engine.db_epoch(org, db),
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await?;
    // Autocommit must reload the stale scope and replay the statement once
    // instead of surfacing the fence to the client.
    run(&mut session, "INSERT INTO t (id) VALUES (1)").await?;
    let abort = AbortSource::new();
    let out = session
      .execute_simple(
        "SELECT count(*) FROM t",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    match out.first() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"1".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok(())
  })
}
