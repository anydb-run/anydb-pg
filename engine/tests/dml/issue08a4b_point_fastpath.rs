//! Point read/write fast paths: statement snapshots and single-key updates.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, QueryOutcome, SessionHandle, auth::try_auth_lookup};
use anydb_spi_kv::KvErr;
use hio::MockRuntime;
use probe_store::{ProbeMetric, ProbeStore};

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Phase of one commit reaching [`ProbeStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitPhase {
  /// Catalog mutation, including durable table-lock acquire and release.
  TableLock,
  /// Data transaction commit.
  Data,
}

fn take_phase_li(metric: &ProbeMetric) -> Vec<CommitPhase> {
  metric
    .commit_is_table_lock_li
    .borrow_mut()
    .drain(..)
    .map(|is_lock| {
      if is_lock {
        CommitPhase::TableLock
      } else {
        CommitPhase::Data
      }
    })
    .collect()
}

/// Builds one single-core engine over [`ProbeStore`] so a test can fail data
/// commits without consuming durable table-lock retries.
async fn shared_retry_session()
-> Result<(Rc<ProbeMetric>, SessionHandle<ProbeStore>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    client, keyspace, &cfg,
  )?);
  let (org, db, role) = engine
    .seed("r7e28_org", "r7e28_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let bypass_rls = auth.is_superuser;
  let session = SessionHandle::new(engine, auth, bypass_rls);
  Ok((metric, session))
}

async fn warm_lease_retry_session()
-> Result<(Rc<ProbeMetric>, SessionHandle<ProbeStore>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    client, keyspace, &cfg,
  )?);
  let (org, db, role) = engine
    .seed("r7e28_org", "r7e28_db", "alice", TimeoutCeiling::default())
    .await?;
  engine.publish_node_lease(TimeoutBudget::empty()).await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let bypass_rls = auth.is_superuser;
  let session = SessionHandle::new(engine, auth, bypass_rls);
  Ok((metric, session))
}

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

#[test]
fn autocommit_read_committed_sees_the_latest_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut reader = instance.session()?;
    let mut writer = instance.session()?;

    sql(
      reader
        .execute("CREATE TABLE snap_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      reader
        .execute("INSERT INTO snap_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let first = sql(
      reader
        .execute("SELECT v FROM snap_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&first, 0, 0), "alpha");

    sql(
      writer
        .execute("UPDATE snap_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;

    // Each autocommit statement pins the timestamp of the transaction it just
    // opened, so the next statement observes the concurrent commit.
    let second = sql(
      reader
        .execute("SELECT v FROM snap_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&second, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn explicit_read_committed_refreshes_at_each_statement_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut reader = instance.session()?;
    let mut writer = instance.session()?;

    sql(
      reader
        .execute("CREATE TABLE stmt_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      reader
        .execute("INSERT INTO stmt_probe VALUES (1, 'alpha')")
        .await,
    )?;

    sql(reader.execute("BEGIN").await)?;
    let first = sql(
      reader
        .execute("SELECT v FROM stmt_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&first, 0, 0), "alpha");

    sql(
      writer
        .execute("UPDATE stmt_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;

    // The statement snapshot ends with the previous statement, so the next
    // one reads the latest commit inside the same transaction.
    let second = sql(
      reader
        .execute("SELECT v FROM stmt_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&second, 0, 0), "beta");
    sql(reader.execute("COMMIT").await)?;
    Ok(())
  })
}

#[test]
fn point_select_applies_the_full_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE point_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO point_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let hit = sql(
      session
        .execute("SELECT id, v FROM point_probe WHERE id = 1 AND v = 'alpha'")
        .await,
    )?;
    assert_eq!(hit.row_li.len(), 1);
    assert_eq!(cell(&hit, 0, 0), "1");
    assert_eq!(cell(&hit, 0, 1), "alpha");

    let miss = sql(
      session
        .execute("SELECT id, v FROM point_probe WHERE id = 1 AND v = 'missing'")
        .await,
    )?;
    assert!(miss.row_li.is_empty());
    Ok(())
  })
}

#[test]
fn point_select_in_list_limit_and_projection_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE multi_probe (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO multi_probe VALUES (1, 10), (2, 20), (3, 30)")
        .await,
    )?;

    // An `IN` list resolves to several points, `LIMIT 1` truncates the result
    // and the arithmetic projection is evaluated against each decoded row.
    let limited = sql(
      session
        .execute("SELECT id + v FROM multi_probe WHERE id IN (1, 2) LIMIT 1")
        .await,
    )?;
    assert_eq!(limited.row_li.len(), 1);
    assert_eq!(cell(&limited, 0, 0), "11");

    let all = sql(
      session
        .execute("SELECT id + v FROM multi_probe WHERE id IN (1, 3)")
        .await,
    )?;
    assert_eq!(all.row_li.len(), 2);
    assert_eq!(cell(&all, 0, 0), "11");
    assert_eq!(cell(&all, 1, 0), "33");
    Ok(())
  })
}

#[test]
fn composite_primary_key_point_update_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE comp_probe (a int4, b int4, v text, PRIMARY KEY (a, b))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO comp_probe VALUES (1, 1, 'alpha'), (2, 2, 'other')")
        .await,
    )?;

    let updated = sql(
      session
        .execute("UPDATE comp_probe SET v = 'beta' WHERE a = 1 AND b = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    let row = sql(
      session
        .execute("SELECT v FROM comp_probe WHERE a = 1 AND b = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn duplicate_insert_in_one_transaction_reports_unique_violation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE dupe_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("INSERT INTO dupe_probe VALUES (1, 'alpha')")
        .await,
    )?;
    // The second insert collides with this transaction's own overlay, so the
    // fast path rejects it without a remote conflict probe.
    let err = session
      .execute("INSERT INTO dupe_probe VALUES (1, 'beta')")
      .await
      .err()
      .ok_or_else(|| String::from("duplicate insert must fail"))?;
    assert_eq!(err.sqlstate, "23505");
    sql(session.execute("ROLLBACK").await)?;
    Ok(())
  })
}

#[test]
fn point_select_and_update_use_durable_table_lock_protocol() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (metric, mut session) = warm_lease_retry_session().await?;

    sql(
      session
        .execute("CREATE TABLE lock_io_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO lock_io_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let commit_before = metric.write_commit_cnt.get();
    let scan_before = metric.scan_req_cnt.get();
    let selected = sql(
      session
        .execute("SELECT v FROM lock_io_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&selected, 0, 0), "alpha");
    // `restore_if_unchanged` restores the warm empty table-lock range cache
    // after the preceding INSERT releases its lock, so the autocommit SELECT
    // avoids both durable lock commits and cold table-lock range scans.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 0);
    assert_eq!(metric.scan_req_cnt.get() - scan_before, 0);

    let commit_before = metric.write_commit_cnt.get();
    let scan_before = metric.scan_req_cnt.get();
    let selected = sql(
      session
        .execute("SELECT v FROM lock_io_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&selected, 0, 0), "alpha");
    // On warm cache the second SELECT incurs zero commits and zero scans.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 0);
    assert_eq!(metric.scan_req_cnt.get() - scan_before, 0);

    let commit_before = metric.write_commit_cnt.get();
    let scan_before = metric.scan_req_cnt.get();
    let updated = sql(
      session
        .execute("UPDATE lock_io_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // On warm cache, a single-statement implicit point UPDATE skips durable
    // weak table-lock acquire/release and performs only the single data commit.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 1);
    assert_eq!(metric.scan_req_cnt.get() - scan_before, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn point_update_autocommit_commits_with_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (metric, mut session) = warm_lease_retry_session().await?;

    sql(
      session
        .execute("CREATE TABLE fast_update (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO fast_update VALUES (1, 'alpha')")
        .await,
    )?;

    let commit_before = metric.write_commit_cnt.get();
    let updated = sql(
      session
        .execute("UPDATE fast_update SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // With `table_lock_empty` restored warm after the preceding INSERT, the
    // single-statement autocommit point UPDATE commits with 1-PC directly.
    assert_eq!(metric.write_commit_cnt.get() - commit_before, 1);

    let row = sql(
      session
        .execute("SELECT v FROM fast_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

async fn run_data_prewrite_retry(
  metric: &ProbeMetric,
  session: &mut SessionHandle<ProbeStore>,
  value: &str,
  error_li: [KvErr; 3],
) -> Result<(), Box<dyn error::Error>> {
  let _ = take_phase_li(metric);
  let lock_call_before = metric.lock_req_cnt.get();
  let ddl_fence_get_before = metric
    .get_key_li
    .borrow()
    .iter()
    .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
    .count();
  for error in error_li {
    metric.data_commit_fault_q.borrow_mut().push_back(error);
  }
  let updated = sql(
    session
      .execute(&format!(
        "UPDATE retry_probe SET v = '{value}' WHERE id = 1"
      ))
      .await,
  )?;
  assert_eq!(updated.tag, "UPDATE 1");
  // Durable table-lock acquire and release bracket one failed optimistic data
  // commit and three pessimistic data commits.
  assert_eq!(
    take_phase_li(metric),
    vec![
      CommitPhase::TableLock,
      CommitPhase::Data,
      CommitPhase::Data,
      CommitPhase::Data,
      CommitPhase::Data,
      CommitPhase::TableLock,
    ]
  );
  // Three pessimistic row locks across the three pessimistic retries, with
  // zero `table_ddl_fence_key` reads or locks under `SchemaValidator`.
  assert_eq!(metric.lock_req_cnt.get() - lock_call_before, 3);
  let ddl_fence_get_after = metric
    .get_key_li
    .borrow()
    .iter()
    .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
    .count();
  assert_eq!(ddl_fence_get_after - ddl_fence_get_before, 0);
  Ok(())
}

#[path = "issue08a4b_point_fastpath/write_retry.rs"]
mod write_retry;
