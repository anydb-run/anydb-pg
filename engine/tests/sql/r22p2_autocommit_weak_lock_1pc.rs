//! Integration tests for `r22p2`: autocommit weak table locks (`ACCESS SHARE`,
//! `ROW SHARE`, `ROW EXCLUSIVE`) skip durable holder writes and cross-shard
//! guard assertions under a live node lease, preserving single-commit execution.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

const SHARE_MODE: u8 = 4;
const EXCLUSIVE_MODE: u8 = 6;
const ACCESS_EXCLUSIVE_MODE: u8 = 7;

fn lock_write_cnt(log: &ProbeMetric) -> usize {
  log
    .commit_is_table_lock_li
    .borrow()
    .iter()
    .filter(|is_lock| **is_lock)
    .count()
}

async fn run_ok<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
  Ok(())
}

async fn run_sqlstate<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected SQLSTATE failure for {sql}").into()),
    Err(err) => Ok(err.sqlstate.to_owned()),
  }
}

#[test]
fn warm_autocommit_dml_skips_table_lock_writes_and_keeps_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, log) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed("r22p2_org", "r22p2_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut locker = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_ok(
      &mut session,
      "CREATE TABLE weak_1pc (id int4 PRIMARY KEY, v text)",
    )
    .await?;
    run_ok(&mut session, "INSERT INTO weak_1pc VALUES (1, 'init')").await?;
    run_ok(&mut session, "SET lock_timeout = '50ms'").await?;

    let table_id = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "weak_1pc")
      .map(|entry| entry.meta.table_id.get())
      .ok_or("missing table weak_1pc")?;

    // Publish a live node lease and warm the CDC table-lock snapshot to empty.
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: Some(0),
      },
      Tso::new(10),
    ));

    // Warm autocommit INSERT, UPDATE, DELETE emit zero table-lock writes,
    // zero table-lock reads, and commit in a single data transaction.
    for sql in [
      "INSERT INTO weak_1pc VALUES (2, 'alpha')",
      "UPDATE weak_1pc SET v = 'beta' WHERE id = 2",
      "DELETE FROM weak_1pc WHERE id = 2",
    ] {
      log.reset();
      run_ok(&mut session, sql).await?;
      assert_eq!(lock_write_cnt(&log), 0, "{sql}: no table-lock write");
      assert_eq!(log.lock_get_cnt.get(), 0, "{sql}: no table-lock get");
      assert_eq!(log.lock_scan_cnt.get(), 0, "{sql}: no table-lock scan");
      assert_eq!(log.write_commit_cnt.get(), 1, "{sql}: single data commit");
    }

    // Warm autocommit SELECT ... FOR UPDATE (ROW SHARE) also skips durable
    // table-lock holder writes and guard assertions.
    log.reset();
    run_ok(
      &mut session,
      "SELECT v FROM weak_1pc WHERE id = 1 FOR UPDATE",
    )
    .await?;
    assert_eq!(lock_write_cnt(&log), 0);
    assert_eq!(log.lock_get_cnt.get(), 0);
    assert_eq!(log.lock_scan_cnt.get(), 0);

    // Concurrent strong locks strictly block autocommit DML.
    for (lock_sql, mask, dml_sql) in [
      (
        "LOCK TABLE weak_1pc IN ACCESS EXCLUSIVE MODE",
        1_u16 << ACCESS_EXCLUSIVE_MODE,
        "UPDATE weak_1pc SET v = 'blocked_ae' WHERE id = 1",
      ),
      (
        "LOCK TABLE weak_1pc IN EXCLUSIVE MODE",
        1_u16 << EXCLUSIVE_MODE,
        "INSERT INTO weak_1pc VALUES (3, 'blocked_ex')",
      ),
      (
        "LOCK TABLE weak_1pc IN SHARE MODE",
        1_u16 << SHARE_MODE,
        "DELETE FROM weak_1pc WHERE id = 1",
      ),
    ] {
      run_ok(&mut locker, "BEGIN").await?;
      run_ok(&mut locker, lock_sql).await?;
      engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::TableLock {
          org_id,
          db_id,
          table_id,
          guard_mask: Some(mask),
        },
        Tso::new(20),
      ));
      let code = run_sqlstate(&mut session, dml_sql).await?;
      assert_eq!(code, "55P03", "{lock_sql} must block {dml_sql}");
      run_ok(&mut locker, "ROLLBACK").await?;
      engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::TableLock {
          org_id,
          db_id,
          table_id,
          guard_mask: Some(0),
        },
        Tso::new(30),
      ));
    }

    // `guard_mask: None` forces fallback to durable KV locking.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: None,
      },
      Tso::new(40),
    ));
    log.reset();
    run_ok(
      &mut session,
      "UPDATE weak_1pc SET v = 'fallback_none' WHERE id = 1",
    )
    .await?;
    assert!(
      lock_write_cnt(&log) > 0,
      "guard_mask: None must fall back to durable table-lock path"
    );

    // Expired lease forces fallback to durable KV locking even if re-warmed.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: Some(0),
      },
      Tso::new(50),
    ));
    engine.probe().kv.expire_table_lock_snapshot();
    log.reset();
    run_ok(
      &mut session,
      "UPDATE weak_1pc SET v = 'fallback_exp' WHERE id = 1",
    )
    .await?;
    assert!(
      lock_write_cnt(&log) > 0,
      "expired lease must fall back to durable table-lock path"
    );

    // Explicit BEGIN transaction keeps durable locking and blocks SHARE mode.
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: Some(0),
      },
      Tso::new(60),
    ));
    run_ok(&mut session, "BEGIN").await?;
    run_ok(
      &mut session,
      "UPDATE weak_1pc SET v = 'explicit_tx' WHERE id = 1",
    )
    .await?;
    run_ok(&mut locker, "BEGIN").await?;
    let code = run_sqlstate(&mut locker, "LOCK TABLE weak_1pc IN SHARE MODE NOWAIT").await?;
    assert_eq!(
      code, "55P03",
      "explicit UPDATE must hold durable ROW EXCLUSIVE"
    );
    run_ok(&mut locker, "ROLLBACK").await?;
    run_ok(&mut session, "COMMIT").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
