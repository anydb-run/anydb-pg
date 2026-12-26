//! r9p4a: JSONB expression indexes and index-merge ranges must match
//! PostgreSQL full-scan ordering and never push ranges for JSONB keys.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use hio::MockRuntime;

use crate::{encoded::run_row_li, support};

type TestResult = Result<(), Box<dyn error::Error>>;
type RawRow = Vec<Option<Vec<u8>>>;
type RawTable = Vec<RawRow>;

async fn session_of() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let lookup = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids");
  Ok(EmbedSqlSession::new(engine, lookup.identity))
}

fn text_cell_li(row_li: &RawTable) -> Vec<String> {
  row_li
    .iter()
    .map(|row| {
      row
        .first()
        .and_then(|cell| cell.as_ref())
        .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
    })
    .collect()
}

async fn explain_lines(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = run_row_li(session, sql).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next().flatten())
      .map(|raw| String::from_utf8_lossy(&raw).into_owned())
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

#[test]
fn r9p4a_jsonb_expr_index_range_matches_pg_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session_of().await?;
    run_row_li(
      &mut session,
      "CREATE TABLE jsonb_order (id int8 PRIMARY KEY, doc jsonb, b int8)",
    )
    .await?;
    run_row_li(
      &mut session,
      "INSERT INTO jsonb_order VALUES (1, '10'::jsonb, 1), (2, '9'::jsonb, 2), (3, '2'::jsonb, 3)",
    )
    .await?;
    run_row_li(
      &mut session,
      "CREATE INDEX r9p4a_doc_expr ON jsonb_order (jsonb_strip_nulls(doc))",
    )
    .await?;
    run_row_li(
      &mut session,
      "CREATE INDEX r9p4a_doc_col ON jsonb_order (doc)",
    )
    .await?;
    run_row_li(&mut session, "CREATE INDEX r9p4a_b ON jsonb_order (b)").await?;

    // PostgreSQL numeric JSONB order: '10' > '9'; canonical text order would
    // place '10' before '9' and silently drop row 1 from the range scan.
    let rows = run_row_li(
      &mut session,
      "SELECT id FROM jsonb_order WHERE jsonb_strip_nulls(doc) > '9'::jsonb ORDER BY id",
    )
    .await?;
    assert_eq!(text_cell_li(&rows), vec![String::from("1")]);

    let plan = explain_lines(
      &mut session,
      "EXPLAIN SELECT id FROM jsonb_order WHERE jsonb_strip_nulls(doc) > '9'::jsonb",
    )
    .await?;
    assert!(
      !plan.contains("r9p4a_doc_expr"),
      "jsonb expression range must not push down: {plan}"
    );

    let rows = run_row_li(
      &mut session,
      "SELECT id FROM jsonb_order WHERE jsonb_strip_nulls(doc) = '9'::jsonb ORDER BY id",
    )
    .await?;
    assert_eq!(text_cell_li(&rows), vec![String::from("2")]);

    let plan = explain_lines(
      &mut session,
      "EXPLAIN SELECT id FROM jsonb_order ORDER BY doc",
    )
    .await?;
    assert!(
      plan.contains("Sort"),
      "jsonb ordered scan must keep Sort: {plan}"
    );

    let rows = run_row_li(&mut session, "SELECT id FROM jsonb_order ORDER BY doc").await?;
    assert_eq!(
      text_cell_li(&rows),
      vec![String::from("3"), String::from("2"), String::from("1")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p4a_jsonb_index_merge_range_matches_pg_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session_of().await?;
    run_row_li(
      &mut session,
      "CREATE TABLE jsonb_merge (id int8 PRIMARY KEY, doc jsonb, b int8)",
    )
    .await?;
    run_row_li(
      &mut session,
      "INSERT INTO jsonb_merge VALUES (1, '10'::jsonb, 0), (2, '9'::jsonb, 0), (3, '2'::jsonb, 0), (4, '5'::jsonb, 7)",
    )
    .await?;
    run_row_li(
      &mut session,
      "CREATE INDEX r9p4a_merge_doc ON jsonb_merge (doc)",
    )
    .await?;
    run_row_li(
      &mut session,
      "CREATE INDEX r9p4a_merge_b ON jsonb_merge (b)",
    )
    .await?;

    let rows = run_row_li(
      &mut session,
      "SELECT id FROM jsonb_merge WHERE doc > '9'::jsonb OR b = 7 ORDER BY id",
    )
    .await?;
    assert_eq!(
      text_cell_li(&rows),
      vec![String::from("1"), String::from("4")]
    );

    let rows = run_row_li(
      &mut session,
      "SELECT id FROM jsonb_merge WHERE doc > '9'::jsonb OR doc = '2'::jsonb ORDER BY id",
    )
    .await?;
    assert_eq!(
      text_cell_li(&rows),
      vec![String::from("1"), String::from("3")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
