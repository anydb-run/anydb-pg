//! Integration tests for `PG2_05` streaming `DECLARE`/`FETCH`/`MOVE`/`CLOSE` cursors.

use std::{error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ok<T>(res: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  res.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn err_diag<T>(res: PgResult<T>) -> Result<PgDiag, Box<dyn error::Error>> {
  match res {
    Ok(_) => Err("expected SQL error, got Ok".into()),
    Err(diag) => Ok(*diag),
  }
}

async fn setup_probe_session(
  work_mem: Option<usize>,
) -> Result<
  (
    Rc<ProbeMetric>,
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let mut cfg = AnyDbConfig::default();
  if let Some(bytes) = work_mem {
    cfg.work_mem = bytes;
  }
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(store, keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let session = EmbedSqlSession::new(
    engine,
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((metric, instance, session))
}

async fn seed_rows(
  session: &mut EmbedSqlSession<ProbeStore>,
  table: &str,
  total: usize,
  payload_len: usize,
) -> TestResult {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  let pad = "x".repeat(payload_len);
  let mut start = 1usize;
  while start <= total {
    let end = (start + 1999).min(total);
    let mut sql = format!("INSERT INTO {table} VALUES ");
    for id in start..=end {
      if id > start {
        sql.push(',');
      }
      sql.push_str(&format!("({id}, '{pad}-{id}')"));
    }
    ok(session.execute_simple(&sql, budget, &abort).await)?;
    start = end + 1;
  }
  Ok(())
}

fn collect_id_li(out_li: &[ExecOutput<'_>]) -> Result<Vec<i32>, Box<dyn error::Error>> {
  let Some(ExecOutput::RowSet(rs)) = out_li.first() else {
    return Err("expected RowSet".into());
  };
  let mut ids = Vec::with_capacity(rs.row_li.len());
  for row in &rs.row_li {
    let raw = row[0].as_ref().ok_or("unexpected NULL id")?;
    let id: i32 = String::from_utf8_lossy(raw).parse()?;
    ids.push(id);
  }
  Ok(ids)
}

#[test]
fn declare_100k_is_zero_scan_and_fetch_pulls_only_first_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, instance, mut session) = setup_probe_session(None).await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    ok(
      session
        .execute_simple(
          "CREATE TABLE big_cur (id INT PRIMARY KEY, body TEXT)",
          budget,
          &abort,
        )
        .await,
    )?;
    seed_rows(&mut session, "big_cur", 100_000, 32).await?;

    ok(session.execute_simple("BEGIN", budget, &abort).await)?;
    metric.user_scan_req_cnt.set(0);
    metric.scan_req_cnt.set(0);
    metric.scan_row_cnt.set(0);

    let decl = ok(
      session
        .execute_simple(
          "DECLARE c CURSOR FOR SELECT id, body FROM big_cur ORDER BY id",
          budget,
          &abort,
        )
        .await,
    )?;
    assert!(matches!(decl.first(), Some(ExecOutput::Command { cmd_tag }) if cmd_tag == "DECLARE CURSOR"));
    assert_eq!(metric.user_scan_req_cnt.get(), 0, "DECLARE must not scan user table");
    assert_eq!(metric.scan_row_cnt.get(), 0, "DECLARE must pull 0 rows");

    let fetch10 = ok(session.execute_simple("FETCH 10 FROM c", budget, &abort).await)?;
    let ids10 = collect_id_li(&fetch10)?;
    assert_eq!(ids10, (1..=10).collect::<Vec<_>>());
    let first_scan_rows = metric.scan_row_cnt.get();
    assert!(
      (10..=2048).contains(&first_scan_rows),
      "FETCH 10 must scan only a bounded leading batch, scanned {first_scan_rows} rows"
    );

    let move5 = ok(
      session
        .execute_simple("MOVE FORWARD 5 FROM c", budget, &abort)
        .await,
    )?;
    assert!(matches!(move5.first(), Some(ExecOutput::Command { cmd_tag }) if cmd_tag == "MOVE 5"));

    let fetch3 = ok(session.execute_simple("FETCH 3 FROM c", budget, &abort).await)?;
    assert_eq!(collect_id_li(&fetch3)?, vec![16, 17, 18]);

    let before_zero = metric.scan_row_cnt.get();
    let fetch0 = ok(session.execute_simple("FETCH 0 FROM c", budget, &abort).await)?;
    let Some(ExecOutput::RowSet(rs0)) = fetch0.first() else {
      return Err("expected empty RowSet for FETCH 0".into());
    };
    assert!(rs0.row_li.is_empty());
    assert_eq!(rs0.col_li.len(), 2);
    assert_eq!(metric.scan_row_cnt.get(), before_zero);

    let close_out = ok(session.execute_simple("CLOSE c", budget, &abort).await)?;
    assert!(matches!(close_out.first(), Some(ExecOutput::Command { cmd_tag }) if cmd_tag == "CLOSE CURSOR"));
    let after_close = err_diag(
      session
        .execute_simple("FETCH NEXT FROM c", budget, &abort)
        .await,
    )?;
    assert_eq!(after_close.sqlstate, "34000");

    ok(session.execute_simple("ROLLBACK", budget, &abort).await)?;
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn scroll_cursor_navigation_spills_under_small_work_mem_and_preserves_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Small 1 KiB work_mem forces flat segments of 250 rows into HioSpill.
    let (metric, instance, mut session) = setup_probe_session(Some(1024)).await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    ok(
      session
        .execute_simple(
          "CREATE TABLE sc_tbl (id INT PRIMARY KEY, pad TEXT)",
          budget,
          &abort,
        )
        .await,
    )?;
    seed_rows(&mut session, "sc_tbl", 250, 64).await?;

    ok(session.execute_simple("BEGIN", budget, &abort).await)?;
    metric.scan_row_cnt.set(0);
    ok(
      session
        .execute_simple(
          "DECLARE sc SCROLL CURSOR FOR SELECT id, pad FROM sc_tbl ORDER BY id",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(metric.scan_row_cnt.get(), 0);

    let f_next = ok(
      session
        .execute_simple("FETCH NEXT FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_next)?, vec![1]);

    let f_first = ok(
      session
        .execute_simple("FETCH FIRST FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_first)?, vec![1]);

    let f_abs = ok(
      session
        .execute_simple("FETCH ABSOLUTE 120 FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_abs)?, vec![120]);

    let f_prior = ok(
      session
        .execute_simple("FETCH PRIOR FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_prior)?, vec![120]);

    let f_back = ok(
      session
        .execute_simple("FETCH BACKWARD 4 FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_back)?, vec![116, 117, 118, 119]);

    let f_last = ok(
      session
        .execute_simple("FETCH LAST FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_last)?, vec![250]);

    let f_neg = ok(
      session
        .execute_simple("FETCH ABSOLUTE -3 FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_neg)?, vec![248]);

    let f_all = ok(
      session
        .execute_simple("FETCH FORWARD ALL FROM sc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_all)?, vec![249, 250]);

    ok(session.execute_simple("CLOSE sc", budget, &abort).await)?;
    ok(session.execute_simple("COMMIT", budget, &abort).await)?;
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn no_scroll_rejects_backward_and_txn_end_cleans_open_cursors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_metric, instance, mut session) = setup_probe_session(None).await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    ok(
      session
        .execute_simple(
          "CREATE TABLE small_tbl (id INT PRIMARY KEY, v TEXT)",
          budget,
          &abort,
        )
        .await,
    )?;
    seed_rows(&mut session, "small_tbl", 5, 8).await?;

    ok(session.execute_simple("BEGIN", budget, &abort).await)?;
    ok(
      session
        .execute_simple(
          "DECLARE nsc NO SCROLL CURSOR FOR SELECT id FROM small_tbl ORDER BY id",
          budget,
          &abort,
        )
        .await,
    )?;
    let f1 = ok(
      session
        .execute_simple("FETCH NEXT FROM nsc", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f1)?, vec![1]);

    let back_err = err_diag(
      session
        .execute_simple("FETCH PRIOR FROM nsc", budget, &abort)
        .await,
    )?;
    assert_eq!(back_err.sqlstate, "55000");

    ok(session.execute_simple("ROLLBACK", budget, &abort).await)?;

    ok(session.execute_simple("BEGIN", budget, &abort).await)?;
    let gone_after_rb = err_diag(
      session
        .execute_simple("FETCH NEXT FROM nsc", budget, &abort)
        .await,
    )?;
    assert_eq!(gone_after_rb.sqlstate, "34000");
    ok(session.execute_simple("ROLLBACK", budget, &abort).await)?;

    ok(session.execute_simple("BEGIN", budget, &abort).await)?;
    ok(
      session
        .execute_simple(
          "DECLARE c2 CURSOR FOR SELECT id FROM small_tbl ORDER BY id",
          budget,
          &abort,
        )
        .await,
    )?;
    let f_c2 = ok(
      session
        .execute_simple("FETCH 2 FROM c2", budget, &abort)
        .await,
    )?;
    assert_eq!(collect_id_li(&f_c2)?, vec![1, 2]);
    ok(session.execute_simple("COMMIT", budget, &abort).await)?;

    ok(session.execute_simple("BEGIN", budget, &abort).await)?;
    let gone_after_commit = err_diag(
      session
        .execute_simple("FETCH NEXT FROM c2", budget, &abort)
        .await,
    )?;
    assert_eq!(gone_after_commit.sqlstate, "34000");
    ok(session.execute_simple("ROLLBACK", budget, &abort).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
