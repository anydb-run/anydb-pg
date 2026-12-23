//! Regression coverage for `r10p11`: dropping a constraint, column, or NOT NULL
//! must clean up backing indexes, foreign keys, and primary-key handles.

use std::error;

use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn r10p11_drop_unique_constraint_removes_backing_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE t (id int PRIMARY KEY, a int, CONSTRAINT uq_a UNIQUE(a))",
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1, 10)").await?;
    run(&mut session, "ALTER TABLE t DROP CONSTRAINT uq_a").await?;
    // The unique index backing `uq_a` must be gone, so duplicates are accepted.
    run(&mut session, "INSERT INTO t VALUES (2, 10)").await?;
    let out = run(&mut session, "SELECT count(*) FROM t").await?;
    assert_eq!(cell(&out, 0, 0), "2");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p11_drop_foreign_key_constraint_and_column_clear_fk() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE p (id int PRIMARY KEY)").await?;
    run(
      &mut session,
      "CREATE TABLE c (id int PRIMARY KEY, pid int, CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p(id))",
    )
    .await?;
    run(&mut session, "INSERT INTO p VALUES (1)").await?;
    run(&mut session, "INSERT INTO c VALUES (10, 1)").await?;
    run(&mut session, "ALTER TABLE c DROP CONSTRAINT fk_p").await?;
    run(&mut session, "INSERT INTO c VALUES (11, 999)").await?;
    run(&mut session, "TRUNCATE p").await?;
    let out = run(&mut session, "SELECT count(*) FROM p").await?;
    assert_eq!(cell(&out, 0, 0), "0");

    run(&mut session, "CREATE TABLE pd (id int PRIMARY KEY)").await?;
    run(
      &mut session,
      "CREATE TABLE cd (id int PRIMARY KEY, pid int, CONSTRAINT fk_cd FOREIGN KEY (pid) REFERENCES pd(id))",
    )
    .await?;
    run(&mut session, "INSERT INTO pd VALUES (1)").await?;
    run(&mut session, "INSERT INTO cd VALUES (1, 1)").await?;
    run(&mut session, "ALTER TABLE cd DROP COLUMN pid").await?;
    run(&mut session, "INSERT INTO cd (id) VALUES (2)").await?;
    run(&mut session, "TRUNCATE pd").await?;
    let out = run(&mut session, "SELECT count(*) FROM pd").await?;
    assert_eq!(cell(&out, 0, 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p11_drop_primary_key_rekeys_rows_and_all_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int PRIMARY KEY, v int)").await?;
    run(&mut session, "INSERT INTO t VALUES (1, 10)").await?;
    run(&mut session, "ALTER TABLE t DROP CONSTRAINT t_pkey").await?;
    // Old row must move off Handle::Int(1) so a new id=1 row does not collide.
    run(&mut session, "INSERT INTO t VALUES (1, 20)").await?;
    let out = run(
      &mut session,
      "SELECT string_agg(id::text || ':' || v, ',' ORDER BY v) FROM t",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "1:10,1:20");

    run(
      &mut session,
      "CREATE TABLE ti (id int PRIMARY KEY, tag text, body text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO ti VALUES (10, 'same', 'alpha beta'), (20, 'same', 'gamma delta')",
    )
    .await?;
    run(&mut session, "CREATE INDEX ti_tag_idx ON ti (tag)").await?;
    run(
      &mut session,
      "CREATE INDEX ti_body_gin ON ti USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(&mut session, "ALTER TABLE ti DROP CONSTRAINT ti_pkey").await?;
    run(
      &mut session,
      "INSERT INTO ti VALUES (10, 'new', 'delta epsilon')",
    )
    .await?;
    let total = run(&mut session, "SELECT count(*) FROM ti").await?;
    assert_eq!(cell(&total, 0, 0), "3");
    let tag = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM ti WHERE tag = 'same'",
    )
    .await?;
    assert_eq!(cell(&tag, 0, 0), "10,20");
    let alpha = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM ti WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(cell(&alpha, 0, 0), "10");
    let gamma = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM ti WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'gamma')",
    )
    .await?;
    assert_eq!(cell(&gamma, 0, 0), "20");
    run(&mut session, "DELETE FROM ti WHERE tag = 'new'").await?;
    let alpha = run(
      &mut session,
      "SELECT id::text FROM ti WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(cell(&alpha, 0, 0), "10");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p11_drop_primary_key_rejects_incoming_fk() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE fp (id int PRIMARY KEY)").await?;
    run(
      &mut session,
      "CREATE TABLE fc (id int PRIMARY KEY, pid int REFERENCES fp(id))",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE fp DROP CONSTRAINT fp_pkey")
        .await?
        .sqlstate,
      "2BP01"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p11_drop_column_drops_expr_and_partial_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE tp (id int PRIMARY KEY, a int, b int)",
    )
    .await?;
    run(&mut session, "CREATE INDEX tp_part ON tp (a) WHERE b > 0").await?;
    run(&mut session, "INSERT INTO tp VALUES (1, 5, 10)").await?;
    run(&mut session, "ALTER TABLE tp DROP COLUMN b").await?;
    run(&mut session, "INSERT INTO tp VALUES (2, 7)").await?;
    let out = run(&mut session, "SELECT count(*) FROM tp").await?;
    assert_eq!(cell(&out, 0, 0), "2");

    run(
      &mut session,
      "CREATE TABLE te (id int PRIMARY KEY, a int, b int)",
    )
    .await?;
    run(&mut session, "CREATE INDEX te_expr ON te ((b + 1))").await?;
    run(&mut session, "INSERT INTO te VALUES (1, 5, 10)").await?;
    run(&mut session, "ALTER TABLE te DROP COLUMN b").await?;
    run(&mut session, "INSERT INTO te VALUES (2, 7)").await?;
    let out = run(&mut session, "SELECT count(*) FROM te").await?;
    assert_eq!(cell(&out, 0, 0), "2");

    // Dropping a column unrelated to the expression must keep the index.
    run(
      &mut session,
      "CREATE TABLE tk (id int PRIMARY KEY, a int, b int)",
    )
    .await?;
    run(&mut session, "CREATE UNIQUE INDEX tk_expr ON tk ((a + 1))").await?;
    run(&mut session, "INSERT INTO tk VALUES (1, 5, 10)").await?;
    run(&mut session, "ALTER TABLE tk DROP COLUMN b").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO tk VALUES (2, 5)")
        .await?
        .sqlstate,
      "23505"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p11_drop_not_null_rejects_primary_key_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE tn (id int PRIMARY KEY, v int NOT NULL)",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE tn ALTER COLUMN id DROP NOT NULL")
        .await?
        .sqlstate,
      "42P16"
    );
    run(&mut session, "ALTER TABLE tn ALTER COLUMN v DROP NOT NULL").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p11_failing_multi_action_keeps_dir_and_kv_synced() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE parted_conflict_test (a int unique, b char) PARTITION BY LIST (a)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE parted_conflict_test_1 PARTITION OF parted_conflict_test (b unique) FOR VALUES IN (1, 2)",
    )
    .await?;
    let err = run_err(
      &mut session,
      "ALTER TABLE parted_conflict_test DROP b, ADD b char",
    )
    .await?;
    assert_eq!(err.sqlstate, "0A000");
    run(
      &mut session,
      "INSERT INTO parted_conflict_test (a, b) VALUES (1, 'a')",
    )
    .await?;
    run(&mut session, "DROP TABLE parted_conflict_test").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
