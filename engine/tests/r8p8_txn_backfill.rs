//! Explicit-transaction index backfill regression tests (`r8p8`).
//!
//! A build pages by required columns and raw bytes, encodes each entry once,
//! and detects unique duplicates spanning pages through the transaction write
//! set instead of materializing the whole relation.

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

async fn scalar(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql_text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = exec(session, sql_text).await?;
  Ok(cell(&out, 0, 0))
}

async fn index_exists(
  session: &mut SessionHandle<ScopedMemKvStore>,
  name: &str,
) -> Result<bool, Box<dyn error::Error>> {
  let count = scalar(
    session,
    &format!("SELECT count(*) FROM pg_class WHERE relname = '{name}'"),
  )
  .await?;
  Ok(count != "0")
}

#[test]
fn r8p8_explicit_txn_last_page_duplicate_rollback_and_recreate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_dup (id bigint PRIMARY KEY, k bigint, pad text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_dup SELECT g, CASE WHEN g = 1 OR g = 1100 THEN 9999 ELSE g END, repeat('p', 1024) FROM generate_series(1, 1100) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(&mut session, "CREATE UNIQUE INDEX r8p8_dup_k ON r8p8_dup(k)").await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_dup").await?,
      "1100"
    );
    assert!(!index_exists(&mut session, "r8p8_dup_k").await?);

    exec(&mut session, "UPDATE r8p8_dup SET k = 1200 WHERE id = 1100").await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE UNIQUE INDEX r8p8_dup_k ON r8p8_dup(k)").await?;
    exec(&mut session, "COMMIT").await?;
    assert!(index_exists(&mut session, "r8p8_dup_k").await?);
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_dup WHERE k = 9999").await?,
      "1"
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_cross_page_key_update_and_uncommitted_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_upd (id bigint PRIMARY KEY, k bigint, pad text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_upd SELECT g, g, repeat('r', 1024) FROM generate_series(1, 1100) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "UPDATE r8p8_upd SET k = 1100 WHERE id = 1").await?;
    exec(&mut session, "UPDATE r8p8_upd SET k = 1 WHERE id = 1100").await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_upd VALUES (2000, 5000, repeat('u', 1024))",
    )
    .await?;
    exec(
      &mut session,
      "CREATE UNIQUE INDEX r8p8_upd_k ON r8p8_upd(k)",
    )
    .await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_upd WHERE k = 1100").await?,
      "1"
    );
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_upd WHERE k = 1").await?,
      "1100"
    );
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_upd WHERE k = 5000").await?,
      "2000"
    );
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_upd").await?,
      "1101"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_partitioned_wide_columns_build() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_part (id bigint, k bigint, pad text) PARTITION BY RANGE (k)",
    )
    .await?;
    for (name, from, to) in [
      ("r8p8_part_1", 0, 500),
      ("r8p8_part_2", 500, 1000),
      ("r8p8_part_3", 1000, 2000),
    ] {
      exec(
        &mut session,
        &format!("CREATE TABLE {name} PARTITION OF r8p8_part FOR VALUES FROM ({from}) TO ({to})"),
      )
      .await?;
    }
    exec(
      &mut session,
      "INSERT INTO r8p8_part SELECT g, g, repeat('w', 512) FROM generate_series(1, 1200) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE INDEX r8p8_part_k ON r8p8_part(k)").await?;
    exec(&mut session, "COMMIT").await?;
    assert!(index_exists(&mut session, "r8p8_part_k").await?);
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_part WHERE k > 100").await?,
      "1100"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_gin_backfill_uses_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_docs (id bigint PRIMARY KEY, body text, pad text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_docs SELECT g, CASE WHEN g % 10 = 0 THEN 'alpha needle' ELSE 'beta fill' END, repeat('q', 1024) FROM generate_series(1, 120) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(
      &mut session,
      "CREATE INDEX r8p8_docs_gin ON r8p8_docs USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(*) FROM r8p8_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'needle')",
      )
      .await?,
      "12"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_backfill_rollback_savepoint_and_concurrently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_rb (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(&mut session, "INSERT INTO r8p8_rb VALUES (1, 10)").await?;

    // A successful backfill inside `BEGIN` is visible inside the txn and
    // cleanly reverted on `ROLLBACK`.
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE INDEX r8p8_rb_idx ON r8p8_rb(k)").await?;
    exec(&mut session, "INSERT INTO r8p8_rb VALUES (2, 20)").await?;
    assert!(index_exists(&mut session, "r8p8_rb_idx").await?);
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_rb WHERE k = 20").await?,
      "2"
    );
    exec(&mut session, "ROLLBACK").await?;
    assert!(!index_exists(&mut session, "r8p8_rb_idx").await?);
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_rb").await?,
      "1"
    );

    // Savepoint rollback undoes an in-transaction `CREATE INDEX` while keeping
    // the enclosing transaction open.
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "SAVEPOINT sp_idx").await?;
    exec(&mut session, "CREATE INDEX r8p8_rb_sp ON r8p8_rb(k)").await?;
    assert!(index_exists(&mut session, "r8p8_rb_sp").await?);
    exec(&mut session, "ROLLBACK TO SAVEPOINT sp_idx").await?;
    assert!(!index_exists(&mut session, "r8p8_rb_sp").await?);
    exec(&mut session, "CREATE UNIQUE INDEX r8p8_rb_idx ON r8p8_rb(k)").await?;
    exec(&mut session, "COMMIT").await?;
    assert!(index_exists(&mut session, "r8p8_rb_idx").await?);
    assert!(!index_exists(&mut session, "r8p8_rb_sp").await?);
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_rb WHERE k = 10").await?,
      "1"
    );

    // `CREATE INDEX CONCURRENTLY` remains forbidden inside an explicit block.
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE INDEX CONCURRENTLY r8p8_rb_conc ON r8p8_rb(k)",
      )
      .await?,
      "25001"
    );
    exec(&mut session, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
