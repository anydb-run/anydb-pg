//! r9p12c regression: unbounded secondary-index lookup hints remain usable
//! after removing the dead `require_bounded` branch.

#[path = "support/mod.rs"]
mod support;

use std::error;

use anydb_pg_engine::QueryOutcome;
use anydb_pg_proto::PgResult;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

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
fn r9p12c_unbounded_and_bounded_secondary_index_hints_preserve_results() -> TestResult {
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
        .execute("INSERT INTO items VALUES (1, 'b', 'one'), (2, 'a', 'two'), (3, 'c', 'three')")
        .await,
    )?;

    // No predicate on the indexed column: the lookup hint is unbounded and
    // must still be selected so the ordered covering scan stays on the index.
    let ordered = sql(session.execute("SELECT tag FROM items ORDER BY tag").await)?;
    assert_eq!(ordered.row_li.len(), 3);
    assert_eq!(cell(&ordered, 0, 0), "a");
    assert_eq!(cell(&ordered, 1, 0), "b");
    assert_eq!(cell(&ordered, 2, 0), "c");

    // Bounded equality predicate on the same index must keep its range.
    let bounded = sql(
      session
        .execute("SELECT id, note FROM items WHERE tag = 'b'")
        .await,
    )?;
    assert_eq!(bounded.row_li.len(), 1);
    assert_eq!(cell(&bounded, 0, 0), "1");
    assert_eq!(cell(&bounded, 0, 1), "one");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
