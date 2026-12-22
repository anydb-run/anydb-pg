//! DAG descending table scan order under an unrelated subquery sort.

use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::exec_all as exec;
use row::row_li;

use crate::{pl_sql, review, row};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("r9p5b", "r9p5b_db").await
}

fn ids(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
  rows
    .into_iter()
    .filter_map(|row| row.into_iter().next().flatten())
    .collect()
}

#[test]
fn r9p5b_desc_table_scan_ignores_unrelated_subquery_sort() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    for sql in [
      "CREATE TABLE r9p5b_t (id bigint PRIMARY KEY, v bigint)",
      "CREATE TABLE r9p5b_u (id bigint PRIMARY KEY, v bigint)",
      "INSERT INTO r9p5b_t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO r9p5b_u VALUES (1, 100), (2, 200)",
    ] {
      exec(&mut session, sql).await?;
    }

    let plain = ids(row_li(&mut session, "SELECT id FROM r9p5b_t ORDER BY id DESC").await?);
    assert_eq!(plain, ["3", "2", "1"]);

    let with_subquery = ids(
      row_li(
        &mut session,
        "SELECT id, (SELECT v FROM r9p5b_u ORDER BY v DESC LIMIT 1) FROM r9p5b_t ORDER BY id DESC",
      )
      .await?,
    );
    assert_eq!(with_subquery, ["3", "2", "1"]);
    Ok::<(), String>(())
  })?;
  Ok(())
}
