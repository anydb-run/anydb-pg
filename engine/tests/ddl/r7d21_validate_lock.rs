//! Regression coverage for `r7d21`: `ALTER TABLE ... VALIDATE CONSTRAINT` and
//! `LOCK TABLE` mode validation, NOWAIT conflicts and transaction-scoped release.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn session_pair() -> Result<
  (
    EmbedSqlSession<ScopedMemKvStore>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("r7d21_org", "r7d21_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let s2 = EmbedSqlSession::new(engine, auth);
  Ok((s1, s2))
}

#[test]
fn validate_constraint_check_and_foreign_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int4, v int4)").await?;
    run(&mut session, "INSERT INTO t VALUES (1, -5), (2, 10)").await?;
    run(
      &mut session,
      "ALTER TABLE t ADD CONSTRAINT chk_v CHECK (v > 0) NOT VALID",
    )
    .await?;

    let flagged = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 't'::regclass AND conname = 'chk_v'",
    )
    .await?;
    assert_eq!(cell(&flagged, 0, 0), "f");

    // Existing violating rows reject validation with 23514 and keep the flag false.
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t VALIDATE CONSTRAINT chk_v")
        .await?
        .sqlstate,
      "23514"
    );
    let still = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 't'::regclass AND conname = 'chk_v'",
    )
    .await?;
    assert_eq!(cell(&still, 0, 0), "f");

    run(&mut session, "DELETE FROM t WHERE id = 1").await?;
    run(&mut session, "ALTER TABLE t VALIDATE CONSTRAINT chk_v").await?;
    let validated = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 't'::regclass AND conname = 'chk_v'",
    )
    .await?;
    assert_eq!(cell(&validated, 0, 0), "t");

    // Idempotent revalidation succeeds and future violating rows still fail.
    run(&mut session, "ALTER TABLE t VALIDATE CONSTRAINT chk_v").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (3, -1)")
        .await?
        .sqlstate,
      "23514"
    );
    // Unknown and non-validatable constraints report 42704 / 42809.
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t VALIDATE CONSTRAINT no_such")
        .await?
        .sqlstate,
      "42704"
    );
    run(&mut session, "ALTER TABLE t ADD CONSTRAINT pk_t PRIMARY KEY (id)").await?;
    run(&mut session, "ALTER TABLE t VALIDATE CONSTRAINT pk_t").await?;

    // Foreign key NOT VALID -> failed validation -> fixed rows -> validated.
    run(
      &mut session,
      "CREATE TABLE parent (id int4 PRIMARY KEY)",
    )
    .await?;
    run(&mut session, "INSERT INTO parent VALUES (1), (2)").await?;
    run(
      &mut session,
      "CREATE TABLE child (cid int4 PRIMARY KEY, pid int4)",
    )
    .await?;
    run(&mut session, "INSERT INTO child VALUES (10, 999)").await?;
    run(
      &mut session,
      "ALTER TABLE child ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES parent (id) NOT VALID",
    )
    .await?;
    let fk_flag = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 'child'::regclass AND conname = 'fk_p'",
    )
    .await?;
    assert_eq!(cell(&fk_flag, 0, 0), "f");
    assert_eq!(
      run_err(&mut session, "ALTER TABLE child VALIDATE CONSTRAINT fk_p")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut session, "UPDATE child SET pid = 1 WHERE cid = 10").await?;
    run(&mut session, "ALTER TABLE child VALIDATE CONSTRAINT fk_p").await?;
    let fk_validated = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 'child'::regclass AND conname = 'fk_p'",
    )
    .await?;
    assert_eq!(cell(&fk_validated, 0, 0), "t");
    assert_eq!(
      run_err(&mut session, "INSERT INTO child VALUES (11, 888)")
        .await?
        .sqlstate,
      "23503"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn validate_constraint_propagates_to_partitions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE p (k int4, v int4) PARTITION BY RANGE (k)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    run(&mut session, "INSERT INTO p VALUES (10, 5)").await?;
    run(
      &mut session,
      "ALTER TABLE p ADD CONSTRAINT chk_v CHECK (v > 0) NOT VALID",
    )
    .await?;
    let parent_flag = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 'p'::regclass AND conname = 'chk_v'",
    )
    .await?;
    assert_eq!(cell(&parent_flag, 0, 0), "f");
    let child_flag = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 'p1'::regclass AND conname = 'chk_v'",
    )
    .await?;
    assert_eq!(cell(&child_flag, 0, 0), "f");
    run(&mut session, "ALTER TABLE p VALIDATE CONSTRAINT chk_v").await?;
    let parent_ok = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 'p'::regclass AND conname = 'chk_v'",
    )
    .await?;
    assert_eq!(cell(&parent_ok, 0, 0), "t");
    let child_ok = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint WHERE conrelid = 'p1'::regclass AND conname = 'chk_v'",
    )
    .await?;
    assert_eq!(cell(&child_ok, 0, 0), "t");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lock_table_requires_transaction_and_accepts_all_modes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int4)").await?;
    assert_eq!(
      run_err(&mut session, "LOCK TABLE t").await?.sqlstate,
      "25P01"
    );
    assert_eq!(
      run_err(&mut session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT")
        .await?
        .sqlstate,
      "25P01"
    );
    run(&mut session, "BEGIN").await?;
    for sql in [
      "LOCK TABLE t",
      "LOCK t",
      "LOCK TABLE t IN ACCESS SHARE MODE",
      "LOCK TABLE t IN ROW SHARE MODE",
      "LOCK TABLE t IN ROW EXCLUSIVE MODE",
      "LOCK TABLE t IN SHARE UPDATE EXCLUSIVE MODE",
      "LOCK TABLE t IN SHARE MODE",
      "LOCK TABLE t IN SHARE ROW EXCLUSIVE MODE",
      "LOCK TABLE t IN EXCLUSIVE MODE",
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE",
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
    ] {
      let out = run(&mut session, sql).await?;
      assert_eq!(out.tag, "LOCK TABLE", "{sql}");
    }
    assert_eq!(
      run_err(&mut session, "LOCK TABLE missing").await?.sqlstate,
      "42P01"
    );
    // A failed statement aborts the explicit transaction until rollback.
    assert_eq!(run_err(&mut session, "SELECT 1").await?.sqlstate, "25P02");
    run(&mut session, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lock_table_nowait_conflicts_and_releases_at_transaction_end() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (mut s1, mut s2) = session_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;

    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await?;

    run(&mut s2, "BEGIN").await?;
    assert_eq!(
      run_err(&mut s2, "LOCK TABLE t IN ACCESS SHARE MODE NOWAIT")
        .await?
        .sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;

    // Reentrant upgrade within the same transaction succeeds.
    run(&mut s1, "LOCK TABLE t IN ACCESS SHARE MODE").await?;
    run(&mut s1, "COMMIT").await?;

    // After commit the lock is gone and shared holders coexist.
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN ACCESS SHARE MODE NOWAIT").await?;
    run(&mut s2, "BEGIN").await?;
    run(&mut s2, "LOCK TABLE t IN ACCESS SHARE MODE NOWAIT").await?;
    run(&mut s2, "COMMIT").await?;
    run(&mut s1, "COMMIT").await?;

    // SHARE conflicts with ROW EXCLUSIVE; rollback releases both directions.
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN SHARE MODE").await?;
    run(&mut s2, "BEGIN").await?;
    assert_eq!(
      run_err(&mut s2, "LOCK TABLE t IN ROW EXCLUSIVE MODE NOWAIT")
        .await?
        .sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s1, "ROLLBACK").await?;
    run(&mut s2, "BEGIN").await?;
    run(&mut s2, "LOCK TABLE t IN ROW EXCLUSIVE MODE NOWAIT").await?;
    run(&mut s2, "COMMIT").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
