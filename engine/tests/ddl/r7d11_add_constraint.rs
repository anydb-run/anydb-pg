//! Regression coverage for `r7d11`: `ALTER TABLE ... ADD CONSTRAINT` for
//! `UNIQUE`, `PRIMARY KEY`, `CHECK`, `FOREIGN KEY`, `NOT VALID`, default name
//! deduplication, existing-row rejection, partitions, atomic multi-action
//! rollback, and `pg_constraint` / `pg_get_constraintdef`.

use std::error;

use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn add_constraint_unique_pk_check_and_default_names() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE t (id int4, code text, qty int4)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)",
    )
    .await?;

    // Invalid existing rows must be rejected before committing constraints.
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t ADD CONSTRAINT chk_qty CHECK (qty > 15)")
        .await?
        .sqlstate,
      "23514"
    );
    // Bad column reference in CHECK must be rejected even on empty/unvalidated paths.
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t ADD CONSTRAINT chk_bad CHECK (no_col > 0)")
        .await?
        .sqlstate,
      "42703"
    );

    // Valid CHECK, UNIQUE (with default name deduplication), and PRIMARY KEY (rekeys existing rows).
    run(&mut session, "ALTER TABLE t ADD CHECK (qty > 0)").await?;
    run(&mut session, "ALTER TABLE t ADD CHECK (qty < 1000)").await?;
    run(&mut session, "ALTER TABLE t ADD UNIQUE (code)").await?;
    run(&mut session, "ALTER TABLE t ADD UNIQUE (code)").await?;
    run(&mut session, "ALTER TABLE t ADD PRIMARY KEY (id)").await?;

    // Second PRIMARY KEY rejected with 42P16; NOT VALID on PK/UNIQUE rejected with 0A000.
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t ADD PRIMARY KEY (qty)")
        .await?
        .sqlstate,
      "42P16"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t ADD UNIQUE (qty) NOT VALID")
        .await?
        .sqlstate,
      "0A000"
    );
    // Duplicate constraint / relation names rejected.
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t ADD CONSTRAINT t_check CHECK (qty > 1)")
        .await?
        .sqlstate,
      "42710"
    );

    // Existing row constraints must enforce on subsequent DML.
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (1, 'c', 5)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (NULL, 'c', 5)")
        .await?
        .sqlstate,
      "23502"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (3, 'a', 5)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO t VALUES (3, 'c', -1)")
        .await?
        .sqlstate,
      "23514"
    );
    run(&mut session, "INSERT INTO t VALUES (3, 'c', 30)").await?;

    // Verify default names + deduplication + pg_get_constraintdef via pg_constraint.
    let check_out = run(
      &mut session,
      "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'c'",
    )
    .await?;
    assert_eq!(cell(&check_out, 0, 0), "t_check,t_check1");

    let uq_out = run(
      &mut session,
      "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'u'",
    )
    .await?;
    assert_eq!(cell(&uq_out, 0, 0), "t_code_key,t_code_key1");

    let pk_def_out = run(
      &mut session,
      "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'p'",
    )
    .await?;
    assert_eq!(cell(&pk_def_out, 0, 0), "PRIMARY KEY (id)");

    let pk_ind_out = run(
      &mut session,
      "SELECT conindid::int8 FROM pg_constraint WHERE conrelid = 't'::regclass AND contype = 'p'",
    )
    .await?;
    let pk_conindid: i64 = cell(&pk_ind_out, 0, 0).parse()?;
    assert!(pk_conindid > 0);
    let uq_ind_out = run(
      &mut session,
      "SELECT conindid::int8 FROM pg_constraint WHERE conrelid = 't'::regclass AND conname = 't_code_key'",
    )
    .await?;
    let uq_conindid: i64 = cell(&uq_ind_out, 0, 0).parse()?;
    assert!(uq_conindid > 0);

    // Table with NULLs or duplicates cannot add PRIMARY KEY or UNIQUE.
    run(&mut session, "CREATE TABLE bad (id int4, v text)").await?;
    run(&mut session, "INSERT INTO bad VALUES (NULL, 'x'), (1, 'x')").await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE bad ADD PRIMARY KEY (id)")
        .await?
        .sqlstate,
      "23502"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE bad ADD UNIQUE (v)")
        .await?
        .sqlstate,
      "23505"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn add_constraint_foreign_key_not_valid_and_cascades() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE parent (id int4 PRIMARY KEY, tag text)",
    )
    .await?;
    run(&mut session, "INSERT INTO parent VALUES (1, 'one'), (2, 'two')").await?;
    run(
      &mut session,
      "CREATE TABLE child (cid int4 PRIMARY KEY, pid int4, note text)",
    )
    .await?;
    run(&mut session, "INSERT INTO child VALUES (10, 999, 'orphan')").await?;

    // Existing orphan rejects validated FK with 23503.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES parent (id)",
      )
      .await?
      .sqlstate,
      "23503"
    );
    // MATCH PARTIAL is rejected with 0A000.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_partial FOREIGN KEY (pid) REFERENCES parent (id) MATCH PARTIAL",
      )
      .await?
      .sqlstate,
      "0A000"
    );
    // Referencing non-unique parent column is rejected with 42830.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_nounique FOREIGN KEY (note) REFERENCES parent (tag)",
      )
      .await?
      .sqlstate,
      "42830"
    );
    // Incompatible types rejected with 42804.
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE child ADD CONSTRAINT fk_badty FOREIGN KEY (note) REFERENCES parent (id)",
      )
      .await?
      .sqlstate,
      "42804"
    );

    // NOT VALID skips existing orphan check, yet enforces future inserts.
    run(
      &mut session,
      "ALTER TABLE child ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES parent (id) ON DELETE CASCADE ON UPDATE RESTRICT NOT VALID",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO child VALUES (11, 888, 'bad')")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut session, "INSERT INTO child VALUES (11, 1, 'good')").await?;
    // While child (11, 1) exists, ON UPDATE RESTRICT rejects re-keying the parent (23503),
    // and ON DELETE CASCADE removes both parent and referencing child row.
    assert_eq!(
      run_err(&mut session, "UPDATE parent SET id = 99 WHERE id = 1")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut session, "DELETE FROM parent WHERE id = 1").await?;
    let child_cnt_out = run(&mut session, "SELECT count(*) FROM child WHERE cid = 11").await?;
    assert_eq!(cell(&child_cnt_out, 0, 0), "0");
    let cnt_out = run(&mut session, "SELECT count(*) FROM parent WHERE id = 1").await?;
    assert_eq!(cell(&cnt_out, 0, 0), "0");

    let fk_def_out = run(
      &mut session,
      "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'child'::regclass AND conname = 'fk_p'",
    )
    .await?;
    let fk_def = cell(&fk_def_out, 0, 0);
    assert!(
      fk_def.contains("FOREIGN KEY (pid) REFERENCES parent (id)"),
      "got: {fk_def}"
    );
    assert!(fk_def.contains("ON UPDATE RESTRICT"), "got: {fk_def}");
    assert!(fk_def.contains("ON DELETE CASCADE"), "got: {fk_def}");

    // CHECK ... NOT VALID also skips existing row check and rejects future violating inserts.
    run(
      &mut session,
      "ALTER TABLE child ADD CONSTRAINT chk_nv CHECK (cid > 50) NOT VALID",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO child VALUES (12, 2, 'too_small')")
        .await?
        .sqlstate,
      "23514"
    );
    run(&mut session, "INSERT INTO child VALUES (60, 2, 'ok')").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn add_constraint_multi_action_atomic_rollback_and_partitions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE multi (a int4, b int4)").await?;
    run(&mut session, "INSERT INTO multi VALUES (1, -5), (2, 10)").await?;

    // Earlier UNIQUE succeeds, later CHECK fails -> entire ALTER TABLE rolls back cleanly,
    // including dropping the backing unique index on `a`!
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE multi ADD CONSTRAINT uq_a UNIQUE (a), ADD CONSTRAINT chk_b CHECK (b > 0)",
      )
      .await?
      .sqlstate,
      "23514"
    );
    let con_cnt_out = run(
      &mut session,
      "SELECT count(*) FROM pg_constraint WHERE conrelid = 'multi'::regclass",
    )
    .await?;
    assert_eq!(cell(&con_cnt_out, 0, 0), "0");
    // Duplicate `a = 1` insert succeeds because `uq_a` and its index were rolled back.
    run(&mut session, "INSERT INTO multi VALUES (1, 99)").await?;

    // Earlier PRIMARY KEY succeeds + rekeys rows, later CHECK fails -> PK & row handles roll back!
    run(&mut session, "DELETE FROM multi WHERE a = 1 AND b = 99").await?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE multi ADD CONSTRAINT pk_a PRIMARY KEY (a), ADD CONSTRAINT chk_b CHECK (b > 0)",
      )
      .await?
      .sqlstate,
      "23514"
    );
    let pk_cnt_out = run(
      &mut session,
      "SELECT count(*) FROM pg_constraint WHERE conrelid = 'multi'::regclass AND contype IN ('p', 'n')",
    )
    .await?;
    assert_eq!(cell(&pk_cnt_out, 0, 0), "0");
    // Rows are still accessible and duplicate/NULL `a` works after rollback.
    run(&mut session, "INSERT INTO multi VALUES (NULL, 1)").await?;
    let total_out = run(&mut session, "SELECT count(*) FROM multi").await?;
    assert_eq!(cell(&total_out, 0, 0), "3");

    // Partitioned table propagation + validation.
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
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE p ADD CONSTRAINT chk_no_inh CHECK (v > 0) NO INHERIT",
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE p ADD CONSTRAINT chk_v CHECK (v > 10)")
        .await?
        .sqlstate,
      "23514"
    );
    run(
      &mut session,
      "ALTER TABLE p ADD CONSTRAINT pk_p PRIMARY KEY (k), ADD CONSTRAINT chk_v CHECK (v > 0)",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO p VALUES (10, 8)")
        .await?
        .sqlstate,
      "23505"
    );
    assert_eq!(
      run_err(&mut session, "INSERT INTO p VALUES (20, -1)")
        .await?
        .sqlstate,
      "23514"
    );
    let p1_cnt_out = run(
      &mut session,
      "SELECT count(*) FROM pg_constraint WHERE conrelid = 'p1'::regclass AND contype IN ('p', 'c')",
    )
    .await?;
    assert_eq!(cell(&p1_cnt_out, 0, 0), "2");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
