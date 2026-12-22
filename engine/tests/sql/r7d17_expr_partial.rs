//! Expression and partial secondary-index selection.

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::exec_all as exec;
use row::row_li;

use crate::{pl_sql, review, row};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("r7d17", "r7d17_db").await
}

async fn explain(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, String> {
  let rows = row_li(session, sql).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next().flatten())
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

#[test]
fn expression_and_partial_indexes_enter_execution_and_explain() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE ev (id bigint PRIMARY KEY, name text NOT NULL, active boolean, tag text, code int)",
      "INSERT INTO ev VALUES (1, 'Alpha', true, 'a', 10), (2, 'Beta', true, 'b', 20), (3, 'Gamma', false, 'a', 10), (4, 'ALPHA', true, 'c', 30)",
      "CREATE INDEX ev_lower_name ON ev (lower(name))",
      "CREATE INDEX ev_active_tag ON ev (tag) WHERE active",
    ] {
      exec(&mut s, sql).await?;
    }

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM ev WHERE lower(name) = 'alpha'",
    )
    .await?;
    assert!(plan.contains("ev_lower_name"), "plan: {plan}");

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM ev WHERE tag = 'a' AND active",
    )
    .await?;
    assert!(plan.contains("ev_active_tag"), "plan: {plan}");

    let plan = explain(&mut s, "EXPLAIN SELECT id FROM ev WHERE tag = 'a'").await?;
    assert!(!plan.contains("ev_active_tag"), "plan: {plan}");

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM ev WHERE name = 'Alpha'",
    )
    .await?;
    assert!(!plan.contains("ev_lower_name"), "plan: {plan}");

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM ev ORDER BY lower(name) LIMIT 2",
    )
    .await?;
    assert!(plan.contains("ev_lower_name"), "plan: {plan}");

    let rows = row_li(
      &mut s,
      "SELECT id FROM ev WHERE lower(name) = 'alpha' ORDER BY id",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some("1".into())], vec![Some("4".into())]]);
    let rows = row_li(
      &mut s,
      "SELECT id FROM ev WHERE tag = 'a' AND active ORDER BY id",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    let rows = row_li(&mut s, "SELECT id FROM ev WHERE tag = 'a' ORDER BY id").await?;
    assert_eq!(rows, vec![vec![Some("1".into())], vec![Some("3".into())]]);

    exec(&mut s, "CREATE INDEX ev_code_active ON ev (code, active) WHERE active").await?;
    let plan = explain(
      &mut s,
      "EXPLAIN SELECT code FROM ev WHERE code = 10 AND active",
    )
    .await?;
    assert!(plan.contains("Index Only Scan"), "plan: {plan}");
    assert!(plan.contains("ev_code_active"), "plan: {plan}");
    let rows = row_li(
      &mut s,
      "SELECT code FROM ev WHERE code = 10 AND active",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some("10".into())]]);
    Ok::<(), String>(())
  })?;
  Ok(())
}
