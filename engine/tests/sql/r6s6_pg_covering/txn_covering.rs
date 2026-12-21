use super::*;

#[test]
fn fallback_for_normalized_keys_sys_col_and_lock_read() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE norm_t (id bigint PRIMARY KEY, f double precision, n numeric(10, 2), k bigint, body text)",
      "CREATE INDEX idx_norm_f ON norm_t (f)",
      "CREATE INDEX idx_norm_n ON norm_t (n)",
      "CREATE INDEX idx_norm_k ON norm_t (k)",
      "INSERT INTO norm_t VALUES (1, '-0.0'::float8, 12.30, 7, 'a'), (2, 1.5, 45.67, 7, 'b')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    for (sql, label) in [
      ("EXPLAIN SELECT f FROM norm_t WHERE f = 0.0", "float key"),
      ("EXPLAIN SELECT n FROM norm_t WHERE n = 12.30", "numeric key"),
      ("EXPLAIN SELECT xmin, k FROM norm_t WHERE k = 7", "sys col"),
      ("EXPLAIN SELECT k FROM norm_t WHERE k = 7 FOR UPDATE", "lock read"),
    ] {
      let plan = exec_explain(&mut f.session_a, sql).await?;
      assert!(!plan.contains("Index Only Scan"), "{label} must not cover: {plan}");
    }

    assert_eq!(
      exec_rows(&mut f.session_a, "SELECT f FROM norm_t WHERE f = 0.0").await?,
      vec![vec![Some("-0.0".to_string())]]
    );
    assert_eq!(
      exec_rows(&mut f.session_a, "SELECT n FROM norm_t WHERE n = 12.30").await?,
      vec![vec![Some("12.30".to_string())]]
    );

    exec_ok(&mut f.session_a, "BEGIN").await?;
    let locked = exec_rows(&mut f.session_a, "SELECT k FROM norm_t WHERE k = 7 FOR UPDATE").await?;
    assert_eq!(locked.len(), 2);
    exec_ok(&mut f.session_a, "COMMIT").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn txn_key_include_updates_savepoint_rollback_isolation_and_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE txn_t (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)",
      "CREATE INDEX idx_txn_k_x ON txn_t (k) INCLUDE (x)",
      "INSERT INTO txn_t VALUES (1, 10, 100, 'r1'), (2, 20, 200, 'r2'), (3, 30, 300, 'r3'), (4, 40, 400, 'r4')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    // In-transaction key update, include-only update, insert, delete, savepoint & rollback.
    exec_ok(&mut f.session_a, "BEGIN").await?;
    for sql in [
      "UPDATE txn_t SET k = 25 WHERE id = 1",
      "UPDATE txn_t SET x = 999 WHERE id = 2",
      "DELETE FROM txn_t WHERE id = 3",
      "INSERT INTO txn_t VALUES (5, 22, 555, 'r5')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    f.log.reset();
    let mut cov_mid = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM txn_t WHERE k >= 10 AND k <= 50 ORDER BY k, x",
    )
    .await?;
    assert_zero_base(f.log.snap(), "in-txn overlay");
    assert_eq!(
      cov_mid,
      vec![
        vec![Some("20".into()), Some("999".into())],
        vec![Some("22".into()), Some("555".into())],
        vec![Some("25".into()), Some("100".into())],
        vec![Some("40".into()), Some("400".into())],
      ]
    );

    exec_ok(&mut f.session_a, "SAVEPOINT sp1").await?;
    exec_ok(&mut f.session_a, "UPDATE txn_t SET k = 99, x = -1 WHERE id = 4").await?;
    exec_ok(&mut f.session_a, "ROLLBACK TO SAVEPOINT sp1").await?;

    f.log.reset();
    let cov_after_sp = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM txn_t WHERE k >= 10 AND k <= 100 ORDER BY k, x",
    )
    .await?;
    assert_zero_base(f.log.snap(), "savepoint rollback");
    assert_eq!(cov_after_sp, cov_mid);

    exec_ok(&mut f.session_a, "ROLLBACK").await?;
    cov_mid = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM txn_t WHERE k >= 10 AND k <= 50 ORDER BY k, x",
    )
    .await?;
    assert_eq!(
      cov_mid,
      vec![
        vec![Some("10".into()), Some("100".into())],
        vec![Some("20".into()), Some("200".into())],
        vec![Some("30".into()), Some("300".into())],
        vec![Some("40".into()), Some("400".into())],
      ]
    );

    // Concurrent commit under REPEATABLE READ vs READ COMMITTED.
    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let rr_before = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20").await?;
    assert_eq!(rr_before, vec![vec![Some("20".into()), Some("200".into())]]);
    exec_ok(&mut f.session_b, "INSERT INTO txn_t VALUES (6, 20, 206, 'conc')").await?;

    f.log.reset();
    let rr_after = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20").await?;
    assert_eq!(rr_after, rr_before);
    assert_zero_base(f.log.snap(), "repeatable read");
    exec_ok(&mut f.session_a, "COMMIT").await?;

    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL READ COMMITTED").await?;
    let rc_first = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x").await?;
    assert_eq!(rc_first.len(), 2);
    exec_ok(&mut f.session_b, "INSERT INTO txn_t VALUES (7, 20, 207, 'conc2')").await?;
    f.log.reset();
    let rc_second = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x").await?;
    assert_eq!(rc_second.len(), 3);
    assert_zero_base(f.log.snap(), "read committed");
    exec_ok(&mut f.session_a, "COMMIT").await?;

    // Cancel via AbortSource and reopen cleanly.
    let abort = AbortSource::new();
    abort.abort();
    let canceled = f
      .session_a
      .execute_simple(
        "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await;
    assert!(canceled.is_err());

    f.log.reset();
    let reopened = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x").await?;
    assert_eq!(reopened, rc_second);
    assert_zero_base(f.log.snap(), "abort reopen");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
