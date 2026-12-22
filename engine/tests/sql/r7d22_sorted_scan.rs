//! Ordered scan selection and physical `Sort` elimination.

use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::exec_all as exec;
use row::row_li;

use crate::{pl_sql, review, row};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("r7d22", "r7d22_db").await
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

fn ids(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
  rows
    .into_iter()
    .filter_map(|row| row.into_iter().next().flatten())
    .collect()
}

#[test]
fn ordered_index_scans_elide_sort_and_honor_limit_offset() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE ord (id bigint PRIMARY KEY, k bigint NOT NULL, v text)",
      "INSERT INTO ord VALUES (1, 4, 'c'), (2, 1, 'a'), (3, 3, NULL), (4, 2, 'b'), (5, 5, 'e')",
      "CREATE INDEX ord_k ON ord (k)",
      "CREATE INDEX ord_v ON ord (v)",
    ] {
      exec(&mut s, sql).await?;
    }

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM ord WHERE k >= 2 ORDER BY k LIMIT 3",
    )
    .await?;
    assert!(!plan.contains("Sort"), "plan: {plan}");
    assert!(plan.contains("ord_k"), "plan: {plan}");
    let rows = ids(row_li(&mut s, "SELECT id FROM ord WHERE k >= 2 ORDER BY k LIMIT 3").await?);
    assert_eq!(rows, ["4", "3", "1"]);

    let plan = explain(&mut s, "EXPLAIN SELECT id FROM ord ORDER BY k DESC LIMIT 2").await?;
    assert!(!plan.contains("Sort"), "plan: {plan}");
    let rows = ids(row_li(&mut s, "SELECT id FROM ord ORDER BY k DESC LIMIT 2").await?);
    assert_eq!(rows, ["5", "1"]);

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM ord ORDER BY k LIMIT 2 OFFSET 1",
    )
    .await?;
    assert!(!plan.contains("Sort"), "plan: {plan}");
    let rows = ids(row_li(&mut s, "SELECT id FROM ord ORDER BY k LIMIT 2 OFFSET 1").await?);
    assert_eq!(rows, ["4", "3"]);

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM ord WHERE k >= 2 AND id % 2 = 1 ORDER BY k LIMIT 2",
    )
    .await?;
    assert!(!plan.contains("Sort"), "plan: {plan}");
    let rows = ids(
      row_li(
        &mut s,
        "SELECT id FROM ord WHERE k >= 2 AND id % 2 = 1 ORDER BY k LIMIT 2",
      )
      .await?,
    );
    assert_eq!(rows, ["3", "1"]);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn null_placement_mismatch_keeps_sort() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE nv (id bigint PRIMARY KEY, v text)",
      "INSERT INTO nv VALUES (1, 'b'), (2, NULL), (3, 'a'), (4, NULL)",
      "CREATE INDEX nv_v ON nv (v)",
    ] {
      exec(&mut s, sql).await?;
    }
    let plan = explain(&mut s, "EXPLAIN SELECT id FROM nv ORDER BY v LIMIT 4").await?;
    assert!(plan.contains("Sort"), "plan: {plan}");
    let rows = ids(row_li(&mut s, "SELECT id FROM nv ORDER BY v LIMIT 4").await?);
    assert_eq!(rows, ["3", "1", "2", "4"]);

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM nv ORDER BY v ASC NULLS FIRST LIMIT 2",
    )
    .await?;
    assert!(!plan.contains("Sort"), "plan: {plan}");
    let rows = ids(
      row_li(
        &mut s,
        "SELECT id FROM nv ORDER BY v ASC NULLS FIRST LIMIT 2",
      )
      .await?,
    );
    assert_eq!(rows, ["2", "4"]);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn equality_prefix_skip_matches_composite_index_order() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE kv (id bigint PRIMARY KEY, k bigint NOT NULL, v bigint NOT NULL)",
      "INSERT INTO kv VALUES (1, 1, 30), (2, 1, 10), (3, 2, 20), (4, 1, 20)",
      "CREATE INDEX kv_k_v ON kv (k, v)",
    ] {
      exec(&mut s, sql).await?;
    }
    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM kv WHERE k = 1 ORDER BY v LIMIT 2",
    )
    .await?;
    assert!(!plan.contains("Sort"), "plan: {plan}");
    assert!(plan.contains("kv_k_v"), "plan: {plan}");
    let rows = ids(row_li(&mut s, "SELECT id FROM kv WHERE k = 1 ORDER BY v LIMIT 2").await?);
    assert_eq!(rows, ["2", "4"]);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn primary_key_order_elides_sort_and_partition_keeps_sort() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE pk_ord (id bigint PRIMARY KEY, v bigint)",
      "INSERT INTO pk_ord VALUES (3, 30), (1, 10), (4, 40), (2, 20)",
    ] {
      exec(&mut s, sql).await?;
    }
    let plan = explain(&mut s, "EXPLAIN SELECT id FROM pk_ord ORDER BY id LIMIT 2").await?;
    assert!(!plan.contains("Sort"), "plan: {plan}");
    let rows = ids(row_li(&mut s, "SELECT id FROM pk_ord ORDER BY id LIMIT 2").await?);
    assert_eq!(rows, ["1", "2"]);

    for sql in [
      "CREATE TABLE pt (id bigint PRIMARY KEY, v bigint) PARTITION BY RANGE (id)",
      "CREATE TABLE pt_a PARTITION OF pt FOR VALUES FROM (0) TO (10)",
      "CREATE TABLE pt_b PARTITION OF pt FOR VALUES FROM (10) TO (20)",
      "INSERT INTO pt VALUES (12, 120), (1, 10), (15, 150), (3, 30)",
    ] {
      exec(&mut s, sql).await?;
    }
    let plan = explain(&mut s, "EXPLAIN SELECT id FROM pt ORDER BY id LIMIT 3").await?;
    assert!(plan.contains("Sort"), "plan: {plan}");
    let rows = ids(row_li(&mut s, "SELECT id FROM pt ORDER BY id LIMIT 3").await?);
    assert_eq!(rows, ["1", "3", "12"]);
    Ok::<(), String>(())
  })?;
  Ok(())
}
