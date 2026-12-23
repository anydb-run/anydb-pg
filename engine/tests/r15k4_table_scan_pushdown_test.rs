//! `r15k4`: zero-rewrite `ADD COLUMN DEFAULT` preserves `ColumnMeta.missing_val`
//! on pushed table scans and disables pushdown when non-finite numeric values
//! are stored.

use std::{error, rc::Rc};

use anydb_base::{OrgId, OwnedDatum, SqlDecimal, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type EncodedRow = Vec<Option<Vec<u8>>>;

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_row_li<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult<Vec<EncodedRow>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}

async fn run_explain<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult<String> {
  let rows = run_row_li(session, sql).await?;
  let lines: Vec<String> = rows
    .into_iter()
    .filter_map(|row| row.into_iter().next().flatten())
    .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
    .collect();
  Ok(lines.join("\n"))
}

async fn exec_ok<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

#[test]
fn add_column_default_evaluates_missing_val_and_gates_non_finite_pushdown() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session: EmbedSqlSession<ScopedMemKvStore> = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, database, role).identity,
    );

    for sql in [
      "CREATE TABLE t (id int8 PRIMARY KEY)",
      "INSERT INTO t VALUES (1), (2)",
      "ALTER TABLE t ADD COLUMN c int4 DEFAULT 42",
    ] {
      exec_ok(&mut session, sql).await?;
    }

    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "t")
      .map(|entry| entry.meta.clone())
      .ok_or("missing table t metadata")?;
    let c_col = meta
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "c")
      .ok_or("missing column c")?;
    assert_eq!(c_col.missing_val, Some(OwnedDatum::Int4(42)));

    assert_eq!(
      run_row_li(&mut session, "SELECT c FROM t ORDER BY id").await?,
      vec![vec![Some(b"42".to_vec())], vec![Some(b"42".to_vec())]]
    );
    let c_explain = run_explain(&mut session, "EXPLAIN (SCAN) SELECT c FROM t ORDER BY id").await?;
    assert!(
      c_explain.contains("ScanPushdown") && c_explain.contains("TableScan"),
      "expected pushed TableScan for SELECT c:\n{c_explain}"
    );

    assert_eq!(
      run_row_li(&mut session, "SELECT id FROM t WHERE c = 42 ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
    );
    let eq_explain = run_explain(
      &mut session,
      "EXPLAIN (SCAN) SELECT id FROM t WHERE c = 42 ORDER BY id",
    )
    .await?;
    assert!(
      eq_explain.contains("ScanPushdown") && eq_explain.contains("TableScan"),
      "expected pushed TableScan for SELECT id WHERE c = 42:\n{eq_explain}"
    );

    let sum_li = run_row_li(&mut session, "SELECT SUM(c) FROM t").await?;
    assert_eq!(sum_li, vec![vec![Some(b"84".to_vec())]]);
    let sum_explain = run_explain(&mut session, "EXPLAIN (SCAN) SELECT SUM(c) FROM t").await?;
    assert!(
      sum_explain.contains("ScanPushdown"),
      "expected ScanPushdown for SELECT SUM(c) FROM t:\n{sum_explain}"
    );

    // Non-finite `missing_val` still executes cleanly via local evaluation.
    exec_ok(
      &mut session,
      "CREATE TABLE t_bad (id int8 PRIMARY KEY, x numeric(10, 2))",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO t_bad VALUES (1, 12.50)").await?;
    {
      let mut dir = engine.probe().dir.borrow_mut();
      let entry = dir
        .table_mut(org_id, db_id, "t_bad")
        .ok_or("missing table t_bad")?;
      let x_col = entry
        .meta
        .column_li
        .iter_mut()
        .find(|col| col.name.as_str() == "x")
        .ok_or("missing column x")?;
      x_col.missing_val = Some(OwnedDatum::Numeric(SqlDecimal::NaN));
    }
    let bad_row_li = run_row_li(&mut session, "SELECT id, x FROM t_bad").await?;
    assert_eq!(bad_row_li.len(), 1);

    // Bounded NUMERIC(10, 2) stays pushable while finite, then flips its
    // monotonic metadata flag off ScanPushdown once NaN/Infinity is stored.
    exec_ok(
      &mut session,
      "CREATE TABLE t_nf (id int8 PRIMARY KEY, v numeric(10, 2))",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO t_nf VALUES (1, 1.25)").await?;
    let finite_explain = run_explain(
      &mut session,
      "EXPLAIN (SCAN) SELECT id, v FROM t_nf ORDER BY id",
    )
    .await?;
    assert!(
      finite_explain.contains("ScanPushdown"),
      "finite bounded NUMERIC(10, 2) must keep ScanPushdown:\n{finite_explain}"
    );
    exec_ok(
      &mut session,
      "INSERT INTO t_nf VALUES (2, 'NaN'), (3, 'Infinity'), (4, '-Infinity')",
    )
    .await?;
    let nf_row_li = run_row_li(&mut session, "SELECT id, v FROM t_nf ORDER BY id").await?;
    assert_eq!(
      nf_row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"1.25".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"NaN".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"Infinity".to_vec())],
        vec![Some(b"4".to_vec()), Some(b"-Infinity".to_vec())],
      ]
    );
    let nf_explain = run_explain(
      &mut session,
      "EXPLAIN (SCAN) SELECT id, v FROM t_nf ORDER BY id",
    )
    .await?;
    assert!(
      !nf_explain.contains("ScanPushdown"),
      "column holding non-finite numeric must stay local:\n{nf_explain}"
    );
    let nf_cnt_li = run_row_li(&mut session, "SELECT COUNT(v) FROM t_nf").await?;
    assert_eq!(nf_cnt_li, vec![vec![Some(b"4".to_vec())]]);
    let cnt_explain = run_explain(&mut session, "EXPLAIN (SCAN) SELECT COUNT(v) FROM t_nf").await?;
    assert!(
      !cnt_explain.contains("ScanPushdown"),
      "COUNT(v) over non-finite numeric must stay local:\n{cnt_explain}"
    );
    let sum_err = run_row_li(&mut session, "SELECT SUM(v) FROM t_nf").await;
    assert!(
      sum_err.is_err(),
      "local SUM on non-finite numeric must report an error instead of silent corruption"
    );
    Ok(())
  }))
}
