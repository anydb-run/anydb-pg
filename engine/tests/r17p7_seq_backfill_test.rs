//! End-to-end PG tests for r17p7 (no full-table row-count prescan, bounded
//! sequence queue independent of row count, conflict retry without duplicate
//! values) and merged r17p10 (short-circuited branches must not consume nextval).

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, PgDiag, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_sysview::SequenceState;
use anydb_spi_kv::KvErr;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeFault, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn new_session() -> Result<
  (
    Rc<ProbeMetric>,
    Rc<EngineCtx<ProbeStore>>,
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cluster = MockKvCluster::new();
  let cfg = AnyDbConfig::default();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    store, keyspace, &cfg,
  )?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok((metric, engine.clone(), EmbedSqlSession::new(engine, auth)))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<ProbeStore>,
  text: &str,
) -> Result<RowList, Box<PgDiag>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn run_sql(
  session: &mut EmbedSqlSession<ProbeStore>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

async fn insert_ids(
  session: &mut EmbedSqlSession<ProbeStore>,
  table: &str,
  count: usize,
) -> TestResult {
  if count == 0 {
    return Ok(());
  }
  let chunk = 512_usize;
  let mut start = 1_usize;
  while start <= count {
    let end = (start + chunk - 1).min(count);
    let values: Vec<String> = (start..=end).map(|i| format!("({i})")).collect();
    run_sql(
      session,
      &format!("INSERT INTO {table} VALUES {}", values.join(",")),
    )
    .await?;
    start = end + 1;
  }
  Ok(())
}

#[test]
fn r17p7_no_prescan_across_page_boundaries_and_bounded_queue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (metric, _engine, mut session) = new_session().await?;

    // Expected scan count equals only the backfill page scans (no count_table_rows
    // pass). A full page of 1024 issues one trailing empty page scan.
    for (row_cnt, expected_scans) in [
      (0_usize, 1_usize),
      (1, 1),
      (1_023, 1),
      (1_024, 2),
      (1_025, 2),
      (2_050, 3),
    ] {
      let tbl = format!("p7_t_{row_cnt}");
      let seq = format!("p7_s_{row_cnt}");
      run_sql(
        &mut session,
        &format!("CREATE TABLE {tbl} (id int PRIMARY KEY)"),
      )
      .await?;
      insert_ids(&mut session, &tbl, row_cnt).await?;
      run_sql(&mut session, &format!("CREATE SEQUENCE {seq} START 1")).await?;

      let scans_before = metric.base_scan_cnt.get();
      let limits_before = metric.base_scan_limit_li.borrow().len();
      run_sql(
        &mut session,
        &format!("ALTER TABLE {tbl} ADD COLUMN v int DEFAULT nextval('{seq}')"),
      )
      .await?;
      let scan_delta = metric.base_scan_cnt.get() - scans_before;
      let new_limits = metric.base_scan_limit_li.borrow()[limits_before..].to_vec();
      assert_eq!(
        scan_delta, expected_scans,
        "row_cnt={row_cnt} scan_limits={new_limits:?}"
      );
      assert!(
        new_limits.iter().all(|limit| *limit <= 1_024),
        "row_cnt={row_cnt} scan_limits={new_limits:?}"
      );

      // Verify every row got a unique sequence value and nextval continues cleanly.
      let check = run_sql(
        &mut session,
        &format!("SELECT COUNT(*), COUNT(DISTINCT v) FROM {tbl}"),
      )
      .await?;
      assert_eq!(
        cell_text(&check[0], 0).as_deref(),
        Some(row_cnt.to_string().as_str())
      );
      assert_eq!(
        cell_text(&check[0], 1).as_deref(),
        Some(row_cnt.to_string().as_str())
      );
      let next = run_sql(&mut session, &format!("SELECT nextval('{seq}')")).await?;
      assert_eq!(
        cell_text(&next[0], 0).as_deref(),
        Some((row_cnt + 1).to_string().as_str())
      );
    }

    // Conflict retry skips already committed rows and emits no duplicate numbers.
    run_sql(&mut session, "CREATE TABLE p7_cf (id int PRIMARY KEY)").await?;
    insert_ids(&mut session, "p7_cf", 5).await?;
    run_sql(&mut session, "CREATE SEQUENCE p7_cf_s START 100").await?;
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    run_sql(
      &mut session,
      "ALTER TABLE p7_cf ADD COLUMN v int DEFAULT nextval('p7_cf_s')",
    )
    .await?;
    let cf_check = run_sql(
      &mut session,
      "SELECT COUNT(*), COUNT(DISTINCT v) FROM p7_cf",
    )
    .await?;
    assert_eq!(cell_text(&cf_check[0], 0).as_deref(), Some("5"));
    assert_eq!(cell_text(&cf_check[0], 1).as_deref(), Some("5"));

    // SequenceState unit check: pending queue is cleared on failure without
    // rolling back last observed value.
    let mut seq_state = SequenceState::new();
    let org = OrgId::new(1);
    let db = DatabaseId::new(1);
    let schema = SchemaId::new(1);
    seq_state.push_allocated(org, db, schema, "s", 10);
    seq_state.push_allocated(org, db, schema, "s", 11);
    assert_eq!(seq_state.pending_len(), 2);
    assert_eq!(seq_state.nextval(org, db, schema, "s").ok(), Some(10));
    assert_eq!(seq_state.pending_len(), 1);
    seq_state.clear_pending_seq(org, db, schema, "s");
    assert_eq!(seq_state.pending_len(), 0);
    assert_eq!(seq_state.last_val(org, db, schema, "s"), Some(10));
    Ok(())
  })
}

#[test]
fn r17p10_untaken_conditional_branch_does_not_consume_nextval() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, _engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE cond_t (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO cond_t VALUES (1), (2), (3)").await?;
    run_sql(&mut session, "CREATE SEQUENCE cond_s START 100").await?;

    run_sql(
      &mut session,
      "ALTER TABLE cond_t ADD COLUMN v int DEFAULT CASE WHEN false THEN nextval('cond_s') ELSE 7 END",
    )
    .await?;
    let rows = run_sql(&mut session, "SELECT id, v FROM cond_t ORDER BY id").await?;
    assert_eq!(rows.len(), 3);
    for row in &rows {
      assert_eq!(cell_text(row, 1).as_deref(), Some("7"));
    }

    // Untaken CASE branch must not have consumed any sequence value.
    let next = run_sql(&mut session, "SELECT nextval('cond_s')").await?;
    assert_eq!(cell_text(&next[0], 0).as_deref(), Some("100"));

    run_sql(
      &mut session,
      "ALTER TABLE cond_t ADD COLUMN w int DEFAULT COALESCE(5, nextval('cond_s'))",
    )
    .await?;
    let rows2 = run_sql(&mut session, "SELECT id, w FROM cond_t ORDER BY id").await?;
    for row in &rows2 {
      assert_eq!(cell_text(row, 1).as_deref(), Some("5"));
    }
    let next2 = run_sql(&mut session, "SELECT nextval('cond_s')").await?;
    assert_eq!(cell_text(&next2[0], 0).as_deref(), Some("101"));
    Ok(())
  })
}
