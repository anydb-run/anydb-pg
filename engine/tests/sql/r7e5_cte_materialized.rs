//! SQL-level materialized CTE semantics.

use std::rc::Rc;

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth, QueryOutcome, own_output};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{auth::login, support};

type TestResult = Result<(), String>;

async fn build(cfg: AnyDbConfig) -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
  engine
    .seed("cte_org", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("cte_org")).map_err(|e| e.to_string())?;
  let admin = login(&auth, "cte_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(
      || String::from("NULL"),
      |raw| String::from_utf8_lossy(raw).into_owned(),
    )
}

fn single(out: &QueryOutcome) -> String {
  cell(out, 0, 0)
}

async fn run(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<QueryOutcome, String> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

#[test]
fn materialized_and_volatile_ctes_evaluate_once() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut session = build(AnyDbConfig::default()).await?;
    let out = run(
      &mut session,
      "CREATE SEQUENCE s1; CREATE SEQUENCE s2; CREATE SEQUENCE s3; CREATE SEQUENCE s4;",
    )
    .await?;
    assert_eq!(out.tag, "CREATE SEQUENCE");

    let out = run(
      &mut session,
      "WITH x AS MATERIALIZED (SELECT nextval('s1') AS v) \
       SELECT a.v, b.v FROM x a, x b",
    )
    .await?;
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1)),
      (String::from("1"), String::from("1"))
    );
    assert_eq!(
      single(&run(&mut session, "SELECT nextval('s1')").await?),
      "2"
    );

    let out = run(
      &mut session,
      "WITH x AS (SELECT nextval('s2') AS v) \
       SELECT a.v, b.v FROM x a, x b",
    )
    .await?;
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1)),
      (String::from("1"), String::from("1"))
    );
    assert_eq!(
      single(&run(&mut session, "SELECT nextval('s2')").await?),
      "2"
    );

    let out = run(
      &mut session,
      "WITH x AS NOT MATERIALIZED (SELECT nextval('s3') AS v) \
       SELECT a.v <> b.v FROM x a, x b",
    )
    .await?;
    assert_eq!(single(&out), "t");
    assert_eq!(
      single(&run(&mut session, "SELECT nextval('s3')").await?),
      "3"
    );

    let out = run(
      &mut session,
      "WITH x AS (SELECT nextval('s4') AS v) SELECT v FROM x",
    )
    .await?;
    assert_eq!(single(&out), "1");
    assert_eq!(
      single(&run(&mut session, "SELECT nextval('s4')").await?),
      "2"
    );
    Ok::<(), String>(())
  })
}

#[test]
fn nested_ctes_reuse_materialized_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut session = build(AnyDbConfig::default()).await?;
    run(&mut session, "CREATE SEQUENCE ns1; CREATE SEQUENCE ns2;").await?;

    let out = run(
      &mut session,
      "WITH a AS MATERIALIZED (SELECT nextval('ns1') AS v), \
            b AS MATERIALIZED (SELECT v FROM a) \
       SELECT a.v, b.v FROM a, b",
    )
    .await?;
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1)),
      (String::from("1"), String::from("1"))
    );
    assert_eq!(
      single(&run(&mut session, "SELECT nextval('ns1')").await?),
      "2"
    );

    let out = run(
      &mut session,
      "WITH a AS (SELECT nextval('ns2') AS v), \
            b AS (SELECT v FROM a), \
            c AS (SELECT v FROM a) \
       SELECT b.v, c.v FROM b, c",
    )
    .await?;
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1)),
      (String::from("1"), String::from("1"))
    );
    assert_eq!(
      single(&run(&mut session, "SELECT nextval('ns2')").await?),
      "2"
    );
    Ok::<(), String>(())
  })
}

#[test]
fn modifying_and_recursive_ctes_keep_single_execution() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut session = build(AnyDbConfig::default()).await?;
    run(&mut session, "CREATE TABLE dml_t (id int8, v int8);").await?;
    let out = run(
      &mut session,
      "WITH ins AS (INSERT INTO dml_t VALUES (1, 10) RETURNING id, v) \
       SELECT a.id, a.v, b.id, b.v FROM ins a, ins b",
    )
    .await?;
    assert_eq!(
      (
        cell(&out, 0, 0),
        cell(&out, 0, 1),
        cell(&out, 0, 2),
        cell(&out, 0, 3)
      ),
      (
        String::from("1"),
        String::from("10"),
        String::from("1"),
        String::from("10")
      )
    );
    assert_eq!(
      single(&run(&mut session, "SELECT count(*) FROM dml_t").await?),
      "1"
    );

    let out = run(
      &mut session,
      "WITH RECURSIVE r(n) AS \
         (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) \
       SELECT sum(n) FROM r",
    )
    .await?;
    assert_eq!(single(&out), "10");
    Ok::<(), String>(())
  })
}

#[test]
fn materialized_cte_obeys_work_mem() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      work_mem: 64 * 1024,
      ..AnyDbConfig::default()
    };
    let mut session = build(cfg).await?;
    let err = match run(
      &mut session,
      "WITH x AS MATERIALIZED (SELECT repeat('a', 70000) AS s) \
       SELECT sum(length(s)) FROM x",
    )
    .await
    {
      Ok(_) => return Err(String::from("materialized CTE must respect work_mem")),
      Err(err) => err,
    };
    assert!(
      err.contains("work_mem"),
      "expected work_mem failure, got: {err}"
    );
    Ok(())
  })
}

#[test]
fn materialized_cte_reevaluates_per_correlated_outer_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut session = build(AnyDbConfig::default()).await?;
    run(
      &mut session,
      "CREATE TABLE corr_cte (id int8); INSERT INTO corr_cte VALUES (1), (2), (3);",
    )
    .await?;
    let out = run(
      &mut session,
      "SELECT o.id, \
              (WITH c AS MATERIALIZED (SELECT o.id * 10 + 1 AS v) SELECT v FROM c) \
       FROM corr_cte o ORDER BY o.id",
    )
    .await?;
    assert_eq!(out.row_li.len(), 3);
    for (index, id) in (1..=3).enumerate() {
      assert_eq!(cell(&out, index, 0), id.to_string());
      assert_eq!(cell(&out, index, 1), (id * 10 + 1).to_string());
    }
    Ok::<(), String>(())
  })
}
