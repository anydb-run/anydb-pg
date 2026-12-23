//! Regression tests for exec_bridge range pruning, index fallback, and lazy plan cache.

use std::error;

use anydb_pg_engine::QueryOutcome;
use anydb_pg_proto::PgResult;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

#[test]
fn contradictory_pk_range_short_circuits_with_secondary_index_present() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE items (id int8 PRIMARY KEY, tag text, note text)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX items_tag_idx ON items (tag)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO items VALUES (1, 'a', 'one'), (10, 'b', 'ten'), (20, 'c', 'twenty')")
        .await,
    )?;

    let empty = sql(
      session
        .execute("SELECT id, tag FROM items WHERE id > 10 AND id < 5")
        .await,
    )?;
    assert!(empty.row_li.is_empty());

    let empty_with_idx_pred = sql(
      session
        .execute("SELECT id, tag FROM items WHERE id > 10 AND id < 5 AND tag = 'a'")
        .await,
    )?;
    assert!(empty_with_idx_pred.row_li.is_empty());

    // Normal secondary index lookup still works when PK is unconstrained.
    let tag_hit = sql(
      session
        .execute("SELECT id, note FROM items WHERE tag = 'b'")
        .await,
    )?;
    assert_eq!(tag_hit.row_li.len(), 1);
    assert_eq!(cell(&tag_hit, 0, 0), "10");
    assert_eq!(cell(&tag_hit, 0, 1), "ten");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn covering_index_without_predicate_and_composite_pk_prefix_preserve_correctness() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE kv_pair (k1 int8, k2 int8, tag text, note text, PRIMARY KEY (k1, k2))",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX kv_pair_cov_idx ON kv_pair (tag) INCLUDE (k1, k2, note)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO kv_pair VALUES (1, 1, 't1', 'match'), (1, 2, 't2', 'skip'), (2, 1, 't1', 'match2')",
        )
        .await,
    )?;

    // Non-indexed predicate with covering index in catalog returns exact rows.
    let res = sql(
      session
        .execute("SELECT k1, k2, tag, note FROM kv_pair WHERE note = 'match' ORDER BY k1, k2")
        .await,
    )?;
    assert_eq!(res.row_li.len(), 1);
    assert_eq!(cell(&res, 0, 0), "1");
    assert_eq!(cell(&res, 0, 1), "1");
    assert_eq!(cell(&res, 0, 2), "t1");
    assert_eq!(cell(&res, 0, 3), "match");

    // Composite PK prefix must match accurately alongside secondary predicate.
    let comp = sql(
      session
        .execute("SELECT k1, k2, tag FROM kv_pair WHERE k1 = 1 AND tag = 't2'")
        .await,
    )?;
    assert_eq!(comp.row_li.len(), 1);
    assert_eq!(cell(&comp, 0, 0), "1");
    assert_eq!(cell(&comp, 0, 1), "2");
    assert_eq!(cell(&comp, 0, 2), "t2");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
