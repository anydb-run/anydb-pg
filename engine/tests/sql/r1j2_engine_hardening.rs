//! Regression coverage for the `r1j2` engine hardening pass.
//!
//! The suite pins parent-side foreign-key enforcement, strict `ALTER TABLE`
//! diagnostics, `SET NOT NULL` backfill checks, PL timeout propagation and
//! paged DML reads that no longer rely on a `u32::MAX` scan limit.

use std::{
  error,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::EmbedSqlSession;
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run, run_budget};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn scalar(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = run(session, query).await?;
  Ok(cell(&out, 0, 0))
}

#[test]
fn parent_delete_and_update_reject_referencing_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE fk_parent (id int8 PRIMARY KEY, code text)",
      "CREATE TABLE fk_child (id int8 PRIMARY KEY, pid int8 REFERENCES fk_parent(id))",
      "INSERT INTO fk_parent VALUES (1, 'a'), (2, 'b')",
      "INSERT INTO fk_child VALUES (1, 1), (2, 2)",
    ] {
      run(&mut session, sql_text).await?;
    }

    let delete = run_err(&mut session, "DELETE FROM fk_parent WHERE id = 1").await?;
    assert_eq!(delete.sqlstate, "23503");
    let update = run_err(&mut session, "UPDATE fk_parent SET id = 10 WHERE id = 1").await?;
    assert_eq!(update.sqlstate, "23503");
    let orphan = run_err(&mut session, "INSERT INTO fk_child VALUES (3, 99)").await?;
    assert_eq!(orphan.sqlstate, "23503");

    // An unkeyed update stays writable; only the referenced key is restricted.
    run(&mut session, "UPDATE fk_parent SET code = 'A' WHERE id = 1").await?;
    run(&mut session, "DELETE FROM fk_child WHERE pid = 1").await?;
    run(&mut session, "DELETE FROM fk_parent WHERE id = 1").await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM fk_parent").await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_table_missing_objects_and_unknown_clauses_fail() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE strict_alter (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE strict_alter ALTER COLUMN absent SET NOT NULL"
      )
      .await?
      .sqlstate,
      "42703"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE strict_alter DROP COLUMN absent")
        .await?
        .sqlstate,
      "42703"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE strict_alter DROP CONSTRAINT absent"
      )
      .await?
      .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE strict_alter ENABLE TRIGGER absent"
      )
      .await?
      .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(
        &mut session,
        "CREATE STATISTICS st ON id, v FROM strict_alter"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER ORG acme SET (statement_timeout = '1s')"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn set_not_null_checks_existing_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE nn_probe (id int8 PRIMARY KEY, v int8)",
      "INSERT INTO nn_probe VALUES (1, NULL)",
    ] {
      run(&mut session, sql_text).await?;
    }
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE nn_probe ALTER COLUMN v SET NOT NULL"
      )
      .await?
      .sqlstate,
      "23502"
    );
    run(&mut session, "UPDATE nn_probe SET v = 0 WHERE id = 1").await?;
    run(
      &mut session,
      "ALTER TABLE nn_probe ALTER COLUMN v SET NOT NULL",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO nn_probe VALUES (2, NULL)")
        .await?
        .sqlstate,
      "23502"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_column_type_validates_stored_values() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE type_probe (id int8 PRIMARY KEY, v text)",
      "INSERT INTO type_probe VALUES (1, 'abc')",
    ] {
      run(&mut session, sql_text).await?;
    }
    let err = run_err(
      &mut session,
      "ALTER TABLE type_probe ALTER COLUMN v TYPE int8",
    )
    .await?;
    assert_eq!(err.sqlstate, "0A000", "unexpected sqlstate {}", err.sqlstate);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_column_type_rejects_storage_reencoding_on_stored_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE reencode_probe (id int8 PRIMARY KEY, v text, i int4)",
      "CREATE INDEX reencode_probe_v_idx ON reencode_probe (v)",
      "CREATE INDEX reencode_probe_i_idx ON reencode_probe (i)",
      "INSERT INTO reencode_probe VALUES (1, '42', 7)",
    ] {
      run(&mut session, sql_text).await?;
    }
    for sql_text in [
      "ALTER TABLE reencode_probe ALTER COLUMN v TYPE int4",
      "ALTER TABLE reencode_probe ALTER COLUMN i TYPE text",
      "ALTER TABLE reencode_probe ALTER COLUMN i TYPE float8",
    ] {
      let err = run_err(&mut session, sql_text).await?;
      assert_eq!(err.sqlstate, "0A000", "{sql_text}");
    }
    assert_eq!(
      scalar(&mut session, "SELECT v FROM reencode_probe WHERE id = 1").await?,
      "42"
    );
    assert_eq!(
      scalar(&mut session, "SELECT i FROM reencode_probe WHERE id = 1").await?,
      "7"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id FROM reencode_probe WHERE v = '42'"
      )
      .await?,
      "1"
    );
    assert_eq!(
      scalar(&mut session, "SELECT id FROM reencode_probe WHERE i = 7").await?,
      "1"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT data_type FROM information_schema.columns \
         WHERE table_name = 'reencode_probe' AND column_name = 'v'"
      )
      .await?,
      "text"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT data_type FROM information_schema.columns \
         WHERE table_name = 'reencode_probe' AND column_name = 'i'"
      )
      .await?,
      "integer"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_column_type_typmod_narrowing_validates_stored_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE narrow_probe (id int8 PRIMARY KEY, s text, n numeric(10,2), w int4)",
      "CREATE INDEX narrow_probe_w_idx ON narrow_probe (w)",
      "INSERT INTO narrow_probe VALUES (1, 'abcdef', 1234.56, 7)",
    ] {
      run(&mut session, sql_text).await?;
    }
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE narrow_probe ALTER COLUMN s TYPE varchar(2)"
      )
      .await?
      .sqlstate,
      "22001"
    );
    run(
      &mut session,
      "ALTER TABLE narrow_probe ALTER COLUMN s TYPE varchar(20)",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE narrow_probe ALTER COLUMN s TYPE varchar(2)"
      )
      .await?
      .sqlstate,
      "22001"
    );
    assert_eq!(
      scalar(&mut session, "SELECT s FROM narrow_probe WHERE id = 1").await?,
      "abcdef"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE narrow_probe ALTER COLUMN n TYPE numeric(4,2)"
      )
      .await?
      .sqlstate,
      "22003"
    );
    assert_eq!(
      scalar(&mut session, "SELECT n FROM narrow_probe WHERE id = 1").await?,
      "1234.56"
    );
    // Widening int4 to int8 keeps the same Row v2 payload and index key bytes.
    run(
      &mut session,
      "ALTER TABLE narrow_probe ALTER COLUMN w TYPE int8",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT w FROM narrow_probe WHERE id = 1").await?,
      "7"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id FROM narrow_probe WHERE w = 7"
      )
      .await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pl_timeout_is_not_swallowed_by_when_others() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    run(
      &mut session,
      "CREATE FUNCTION pl_spin() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         LOOP PERFORM 1; END LOOP; \
       EXCEPTION WHEN OTHERS THEN RETURN 42; \
       END $$",
    )
    .await?;
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(150)),
      None,
      None,
    );
    let err = run_budget(&mut session, "SELECT pl_spin()", budget)
      .await
      .expect_err("the loop must be cancelled");
    let text = format!("{err}");
    assert!(text.contains("57014"), "unexpected diagnostic: {text}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn paged_dml_reads_cover_more_than_one_page() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org, _db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE paged_dml (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO paged_dml SELECT g, g FROM generate_series(1, 2100) AS g",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM paged_dml").await?,
      "2100"
    );
    run(&mut session, "UPDATE paged_dml SET v = v + 1").await?;
    assert_eq!(
      scalar(&mut session, "SELECT min(v) FROM paged_dml").await?,
      "2"
    );
    // A primary-key range wider than one page must not truncate the target.
    run(&mut session, "DELETE FROM paged_dml WHERE id <= 1500").await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM paged_dml").await?,
      "600"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
