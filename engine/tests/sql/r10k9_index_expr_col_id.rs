//! r10k9: persisted index expression columns keep permanent column ids after
//! unrelated columns are dropped.

use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::{exec_all, exec_err};
use row::row_li;

use crate::{pl_sql, review, row};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("r10k9", "r10k9_db").await
}

#[test]
fn dropped_prefix_column_keeps_partial_and_expression_indexes_stable() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec_all(
      &mut s,
      "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT);\
       CREATE UNIQUE INDEX idx_b ON t (c) WHERE b > 0;\
       INSERT INTO t VALUES (1, 10, 5, 100);",
    )
    .await?;
    exec_all(&mut s, "ALTER TABLE t DROP COLUMN a").await?;
    // `b` is 0 here, so the partial predicate must exclude the row instead of
    // reinterpreting a stale dense slot as `c > 0` and colliding on c = 100.
    exec_all(&mut s, "INSERT INTO t VALUES (2, 0, 100)").await?;
    let rows = row_li(&mut s, "SELECT id FROM t ORDER BY id").await?;
    assert_eq!(
      rows,
      vec![vec![Some("1".into())], vec![Some("2".into())]],
      "rows after dropping a"
    );
    // Dropping the predicate column must cascade to the dependent partial
    // index instead of leaving it pointing at a missing column.
    exec_all(&mut s, "ALTER TABLE t DROP COLUMN b").await?;
    exec_all(&mut s, "INSERT INTO t VALUES (3, 200)").await?;
    let rows = row_li(&mut s, "SELECT id FROM t ORDER BY id").await?;
    assert_eq!(
      rows,
      vec![
        vec![Some("1".into())],
        vec![Some("2".into())],
        vec![Some("3".into())]
      ]
    );

    exec_all(
      &mut s,
      "CREATE TABLE te (id INT PRIMARY KEY, a INT, b INT, c INT);\
       CREATE UNIQUE INDEX idx_expr ON te ((b + 1));\
       INSERT INTO te VALUES (1, 10, 5, 100);",
    )
    .await?;
    exec_all(&mut s, "ALTER TABLE te DROP COLUMN a").await?;
    // The expression key must stay `b + 1`: id=2 gets 5 and id=3 duplicates it.
    exec_all(&mut s, "INSERT INTO te VALUES (2, 4, 100)").await?;
    assert_eq!(
      exec_err(&mut s, "INSERT INTO te VALUES (3, 4, 0)").await?,
      "23505"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn dropped_prefix_column_does_not_break_table_store_open() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec_all(
      &mut s,
      "CREATE TABLE tc (id INT PRIMARY KEY, a INT, b INT, c INT);\
       CREATE INDEX idx_c ON tc (id) WHERE c > 0;",
    )
    .await?;
    exec_all(&mut s, "ALTER TABLE tc DROP COLUMN a").await?;
    exec_all(&mut s, "INSERT INTO tc VALUES (1, 5, 10)").await?;
    let rows = row_li(&mut s, "SELECT c FROM tc WHERE c > 0").await?;
    assert_eq!(rows, vec![vec![Some("10".into())]]);
    Ok::<(), String>(())
  })?;
  Ok(())
}
