//! r8p3 regression: a pattern column on the right of `LIKE` must not be read
//! as the matched column prefix by primary-key range pruning.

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

fn sorted_cell(res: &QueryOutcome, col: usize) -> Vec<String> {
  let mut out: Vec<String> = res
    .row_li
    .iter()
    .map(|row| {
      row[col].as_ref().map_or_else(
        || String::from("NULL"),
        |bytes| String::from_utf8_lossy(bytes).into_owned(),
      )
    })
    .collect();
  out.sort();
  out
}

#[test]
fn r8p3_like_operand_order_preserves_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE like_keys (k text PRIMARY KEY, note text)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO like_keys VALUES ('%', 'pct'), ('ab%', 'ab'), ('cd%', 'cd'), ('xyz', 'xyz')",
        )
        .await,
    )?;

    let single = sql(
      session
        .execute("SELECT k FROM like_keys WHERE 'ab%' LIKE k")
        .await,
    )?;
    assert_eq!(sorted_cell(&single, 0), vec!["%", "ab%"]);

    let both = sql(
      session
        .execute("SELECT k FROM like_keys WHERE 'ab%' LIKE k AND 'cd%' LIKE k")
        .await,
    )?;
    assert_eq!(sorted_cell(&both, 0), vec!["%"]);

    let forward = sql(
      session
        .execute("SELECT k FROM like_keys WHERE k LIKE 'ab%' AND k LIKE 'cd%'")
        .await,
    )?;
    assert!(forward.row_li.is_empty());

    let forward_one = sql(
      session
        .execute("SELECT k FROM like_keys WHERE k LIKE 'ab%'")
        .await,
    )?;
    assert_eq!(sorted_cell(&forward_one, 0), vec!["ab%"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
