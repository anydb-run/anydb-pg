//! Unique marker layout regression tests (`r8p7`) through the PostgreSQL engine.
//!
//! A unique integer handle value whose leading byte is `0x02` must still be
//! validated as strict in autocommit, explicit transactions and partition
//! attach checks.

#[path = "support/mod.rs"]
mod support;

use std::error;

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{QueryOutcome, SessionHandle};
use anydb_pg_proto::PgResult;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn exec(
  session: &mut SessionHandle<ScopedMemKvStore>,
  text: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  sql(session.execute(text).await)
}

async fn err_state(
  session: &mut SessionHandle<ScopedMemKvStore>,
  text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let err = session
    .execute(text)
    .await
    .expect_err("statement must fail");
  Ok(err.sqlstate.into())
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

async fn row_count(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql_text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = exec(session, sql_text).await?;
  Ok(cell(&out, 0, 0))
}

#[test]
fn r8p7_explicit_txn_first_byte_matrix_rejects_duplicate_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p7_r (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;

    let cases = [
      (1_i64, 2_i64),
      (72_057_594_037_927_936_i64, 72_057_594_037_927_937_i64),
      (144_115_188_075_855_872_i64, 144_115_188_075_855_873_i64),
      (216_172_782_113_783_808_i64, 216_172_782_113_783_809_i64),
      (-72_057_594_037_927_936_i64, -72_057_594_037_927_935_i64),
    ];
    for (first, second) in cases {
      exec(&mut session, "DELETE FROM r8p7_r").await?;
      exec(
        &mut session,
        &format!("INSERT INTO r8p7_r VALUES ({first}, 9), ({second}, 9)"),
      )
      .await?;
      exec(&mut session, "BEGIN").await?;
      assert_eq!(
        err_state(&mut session, "CREATE UNIQUE INDEX r8p7_r_k ON r8p7_r(k)").await?,
        "23505"
      );
      exec(&mut session, "ROLLBACK").await?;
      assert_eq!(
        row_count(&mut session, "SELECT count(*) FROM r8p7_r WHERE k = 9").await?,
        "2"
      );
      assert_eq!(
        row_count(
          &mut session,
          "SELECT count(*) FROM pg_class WHERE relname = 'r8p7_r_k'"
        )
        .await?,
        "0"
      );
    }

    // A failed build leaves no metadata blocking a later valid build.
    exec(&mut session, "DELETE FROM r8p7_r").await?;
    exec(&mut session, "INSERT INTO r8p7_r VALUES (1, 9)").await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE UNIQUE INDEX r8p7_r_k ON r8p7_r(k)").await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_r WHERE k = 9").await?,
      "1"
    );
    exec(&mut session, "DROP TABLE r8p7_r").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p7_autocommit_include_nulls_and_common_handle_reject_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    exec(
      &mut session,
      "CREATE TABLE r8p7_auto (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_auto VALUES (144115188075855872, 9), (144115188075855873, 9)",
    )
    .await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_auto_k ON r8p7_auto(k)"
      )
      .await?,
      "23505"
    );
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_auto WHERE k = 9").await?,
      "2"
    );

    exec(
      &mut session,
      "CREATE TABLE r8p7_inc (id bigint PRIMARY KEY, k bigint, payload text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_inc VALUES (144115188075855872, 9, 'a'), (144115188075855873, 9, 'b')",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_inc_k ON r8p7_inc(k) INCLUDE (payload)",
      )
      .await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;

    exec(
      &mut session,
      "CREATE TABLE r8p7_nulls (id bigint PRIMARY KEY, k bigint, payload text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_nulls VALUES (1, NULL, 'a'), (2, NULL, 'b')",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(
      &mut session,
      "CREATE UNIQUE INDEX r8p7_nulls_distinct ON r8p7_nulls(k) INCLUDE (payload)",
    )
    .await?;
    exec(&mut session, "COMMIT").await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_nulls_not_distinct ON r8p7_nulls(k) NULLS NOT DISTINCT",
      )
      .await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;

    exec(
      &mut session,
      "CREATE TABLE r8p7_common (a text, b bigint, k bigint, PRIMARY KEY (a, b))",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_common VALUES ('x', 1, 9), ('x', 2, 9)",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE UNIQUE INDEX r8p7_common_k ON r8p7_common(k)",
      )
      .await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_common WHERE k = 9").await?,
      "2"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p7_attach_partition_rejects_first_byte_02_unique_duplicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p7_parent (id bigint, k bigint, UNIQUE (k)) PARTITION BY RANGE (k)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE r8p7_child (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_child VALUES (144115188075855872, 9), (144115188075855873, 9)",
    )
    .await?;
    assert_eq!(
      err_state(
        &mut session,
        "ALTER TABLE r8p7_parent ATTACH PARTITION r8p7_child FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "23505"
    );
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_parent").await?,
      "0"
    );
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_child").await?,
      "2"
    );

    // A valid child still attaches after the rejected one.
    exec(
      &mut session,
      "CREATE TABLE r8p7_child_ok (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p7_child_ok VALUES (144115188075855874, 11)",
    )
    .await?;
    exec(
      &mut session,
      "ALTER TABLE r8p7_parent ATTACH PARTITION r8p7_child_ok FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    assert_eq!(
      row_count(&mut session, "SELECT count(*) FROM r8p7_parent").await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
