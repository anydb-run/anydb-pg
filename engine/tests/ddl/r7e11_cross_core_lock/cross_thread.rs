use super::*;

#[test]
fn cross_thread_lock_blocks_autocommit_statements() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4)").await,
      "create t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE u (id int4)").await,
      "create u",
    );
    expect_ok(
      fx.worker.exec("SET lock_timeout = '50ms'"),
      "worker timeout",
    );

    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin");
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await,
      "lock t",
    );
    for sql in [
      "INSERT INTO t VALUES (1)",
      "UPDATE t SET id = 2",
      "DELETE FROM t",
      "SELECT * FROM t",
      "ALTER TABLE t ADD COLUMN c int4",
    ] {
      expect_sqlstate(fx.worker.exec(sql), "55P03", sql);
    }
    expect_ok(exec_shared(&mut fx.session, "ROLLBACK").await, "rollback t");

    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin u");
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE u IN ACCESS EXCLUSIVE MODE").await,
      "lock u",
    );
    for sql in [
      "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u)",
      "SELECT (SELECT count(*) FROM u)",
      "UPDATE t SET id = id + 1 WHERE EXISTS (SELECT 1 FROM u)",
      "DELETE FROM t WHERE id IN (SELECT id FROM u)",
    ] {
      expect_sqlstate(fx.worker.exec(sql), "55P03", sql);
    }
    expect_ok(exec_shared(&mut fx.session, "ROLLBACK").await, "rollback u");

    expect_ok(
      fx.worker.exec("SELECT * FROM t"),
      "worker select after release",
    );
    expect_ok(
      fx.worker.exec("INSERT INTO t VALUES (1)"),
      "worker insert after release",
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_thread_partition_only_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    for sql in [
      "CREATE TABLE p (k int8, v int8) PARTITION BY RANGE (k)",
      "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
      "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
    ] {
      expect_ok(exec_shared(&mut fx.session, sql).await, sql);
    }
    expect_ok(
      fx.worker.exec("SET lock_timeout = '50ms'"),
      "worker timeout",
    );

    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin only");
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE ONLY p IN ACCESS EXCLUSIVE MODE",
      )
      .await,
      "lock only p",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin only");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE p1 IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker p1 under only",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback only");
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback only",
    );

    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin propagate",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE p IN ACCESS EXCLUSIVE MODE").await,
      "lock propagate p",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin p1 propagate");
    expect_sqlstate(
      fx.worker.exec("LOCK TABLE p1 IN ACCESS SHARE MODE NOWAIT"),
      "55P03",
      "worker p1 propagated",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback p1 propagate");
    expect_ok(fx.worker.exec("BEGIN"), "worker begin p2 propagate");
    expect_sqlstate(
      fx.worker.exec("LOCK TABLE p2 IN ACCESS SHARE MODE NOWAIT"),
      "55P03",
      "worker p2 propagated",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback p2 propagate");
    expect_sqlstate(
      fx.worker.exec("INSERT INTO p1 VALUES (1, 1)"),
      "55P03",
      "worker insert partition child",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback propagate",
    );

    expect_ok(fx.worker.exec("BEGIN"), "worker begin after");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE p1 IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker p1 after release",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback after");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_thread_autocommit_holder_blocks_lock_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4)").await,
      "create t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "INSERT INTO t VALUES (1)").await,
      "seed t",
    );
    // Warm the worker catalog so the gate only sees the data scan.
    expect_ok(fx.worker.exec("SET lock_timeout = '50ms'"), "worker warmup");

    // Autocommit read-only SELECT uses the conflict check without writing a
    // durable holder row, so it must still reject when ACCESS EXCLUSIVE is held.
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin excl");
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "hold excl",
    );
    expect_sqlstate(
      fx.worker.exec("SELECT * FROM t"),
      "55P03",
      "autocommit select blocked by exclusive",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback excl",
    );

    // Explicit BEGIN; SELECT still holds a durable ACCESS SHARE row that blocks
    // ACCESS EXCLUSIVE until the transaction ends.
    expect_ok(fx.worker.exec("BEGIN"), "worker begin select");
    expect_ok(fx.worker.exec("SELECT * FROM t"), "worker explicit select");
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin select");
    let lock_res = exec_shared(
      &mut fx.session,
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
    )
    .await;
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback select",
    );
    expect_sqlstate(lock_res, "55P03", "lock blocks explicit select holder");
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback select");
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin select released",
    );
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "select holder released",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback select released",
    );

    // A running autocommit INSERT must also hold its ROW EXCLUSIVE row.
    let gate = fx.worker.arm_gate(GatePoint::Prewrite, 1);
    let rx = fx.worker.start_exec("INSERT INTO t VALUES (2)");
    if !gate.wait_entered(Duration::from_secs(5)) {
      gate.release();
      let res = rx
        .recv_timeout(Duration::from_secs(10))
        .map_err(|err| format!("gated insert timed out: {err}"))?;
      return Err(format!("autocommit INSERT never reached gated write: {res:?}").into());
    }
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin insert");
    let lock_res = exec_shared(
      &mut fx.session,
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
    )
    .await;
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback insert",
    );
    gate.release();
    let insert_res = rx
      .recv_timeout(Duration::from_secs(10))
      .map_err(|err| format!("gated insert timed out: {err}"))?;
    expect_sqlstate(lock_res, "55P03", "lock blocks running autocommit insert");
    expect_ok(insert_res, "gated insert");
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin insert released",
    );
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "insert holder released",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback insert released",
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_thread_savepoint_and_release_failure_cleanup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4)").await,
      "create t",
    );

    // Normal savepoint rollback downgrades the durable row seen by the peer.
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin sp");
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN SHARE MODE").await,
      "lock share",
    );
    expect_ok(
      exec_shared(&mut fx.session, "SAVEPOINT s").await,
      "savepoint s",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN EXCLUSIVE MODE").await,
      "lock exclusive",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK TO SAVEPOINT s").await,
      "rollback to s",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin sp");
    expect_ok(
      fx.worker.exec("LOCK TABLE t IN ACCESS SHARE MODE NOWAIT"),
      "worker access share after downgrade",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback sp");
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback sp",
    );

    // A failed savepoint downgrade still restores local state and retries the
    // durable downgrade on the next statement.
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin sp fault",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN ACCESS SHARE MODE").await,
      "lock access share",
    );
    expect_ok(
      exec_shared(&mut fx.session, "SAVEPOINT s").await,
      "savepoint fault",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN SHARE MODE").await,
      "lock share fault",
    );
    fx.client.arm_fault_current(GatePoint::Prewrite);
    let rollback_res = exec_shared(&mut fx.session, "ROLLBACK TO SAVEPOINT s").await;
    assert!(
      rollback_res.is_err(),
      "injected downgrade failure must surface"
    );
    expect_ok(
      exec_shared(&mut fx.session, "SELECT 1").await,
      "retry downgrade flush",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin downgraded");
    expect_ok(
      fx.worker.exec("LOCK TABLE t IN ROW EXCLUSIVE MODE NOWAIT"),
      "worker row exclusive after failed downgrade retry",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback downgraded");
    expect_ok(
      exec_shared(&mut fx.session, "COMMIT").await,
      "commit sp fault",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin committed");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker after savepoint commit",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback committed");

    // A release that fails at commit and again at the next flush must stay
    // staged instead of being dropped on the failed flush.
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin release fault",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await,
      "lock release fault",
    );
    fx.client.arm_fault_current(GatePoint::Prewrite);
    fx.client.arm_fault_current(GatePoint::Prewrite);
    let commit_res = exec_shared(&mut fx.session, "COMMIT").await;
    assert!(
      commit_res.is_err(),
      "injected release failure at commit must surface"
    );
    let flush_res = exec_shared(&mut fx.session, "SELECT 1").await;
    assert!(flush_res.is_err(), "injected retry failure must surface");
    expect_ok(
      exec_shared(&mut fx.session, "SELECT 1").await,
      "second retry succeeds",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin release retry");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker after release retry",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback release retry");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
