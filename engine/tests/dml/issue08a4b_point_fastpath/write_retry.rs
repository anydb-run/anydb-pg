use super::*;

#[test]
fn point_update_rejects_a_not_null_violation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE not_null_probe (id int4 PRIMARY KEY, v text NOT NULL)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO not_null_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let err = session
      .execute("UPDATE not_null_probe SET v = NULL WHERE id = 1")
      .await
      .err()
      .ok_or_else(|| String::from("UPDATE NULL should fail"))?;
    assert_eq!(err.sqlstate, "23502");
    let row = sql(
      session
        .execute("SELECT v FROM not_null_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "alpha");
    Ok(())
  })
}

#[test]
fn point_update_predicate_mismatch_updates_zero_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE update_miss (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO update_miss VALUES (1, 'keep')")
        .await,
    )?;

    let skipped = sql(
      session
        .execute("UPDATE update_miss SET v = 'ignored' WHERE id = 1 AND v = 'missing'")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let row = sql(
      session
        .execute("SELECT v FROM update_miss WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "keep");
    Ok(())
  })
}

#[test]
fn point_update_with_scalar_subquery_uses_the_generic_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE subquery_update (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO subquery_update VALUES (1, 1)")
        .await,
    )?;

    // A scalar subquery in SET must be evaluated by the generic executor
    // instead of being written as the unevaluated slot NULL.
    let set_updated = sql(
      session
        .execute("UPDATE subquery_update SET v = (SELECT 99) WHERE id = 1")
        .await,
    )?;
    assert_eq!(set_updated.tag, "UPDATE 1");
    let row = sql(
      session
        .execute("SELECT v FROM subquery_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "99");

    // A scalar subquery in WHERE must be evaluated rather than treated as a
    // false predicate that silently skips the row.
    let where_updated = sql(
      session
        .execute("UPDATE subquery_update SET v = 7 WHERE id = 1 AND v = (SELECT 99)")
        .await,
    )?;
    assert_eq!(where_updated.tag, "UPDATE 1");
    let row = sql(
      session
        .execute("SELECT v FROM subquery_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "7");

    let skipped = sql(
      session
        .execute("UPDATE subquery_update SET v = 8 WHERE id = 1 AND v = (SELECT 10)")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let row = sql(
      session
        .execute("SELECT v FROM subquery_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "7");
    Ok(())
  })
}

#[test]
fn point_update_explicit_transaction_locks_and_commits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE explicit_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO explicit_probe VALUES (1, 'alpha')")
        .await,
    )?;

    sql(session.execute("BEGIN").await)?;
    let updated = sql(
      session
        .execute("UPDATE explicit_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    let inside = sql(
      session
        .execute("SELECT v FROM explicit_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&inside, 0, 0), "beta");
    sql(session.execute("COMMIT").await)?;

    let after = sql(
      session
        .execute("SELECT v FROM explicit_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&after, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_retries_a_prewrite_conflict_pessimistically() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (metric, mut session) = shared_retry_session().await?;

    sql(
      session
        .execute("CREATE TABLE conflict_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO conflict_probe VALUES (1, 'alpha')")
        .await,
    )?;

    // The first optimistic commit conflicts; the pessimistic retry then locks
    // the row and commits, so the statement still reports one row.
    let _ = take_phase_li(&metric);
    let lock_call_before = metric.lock_req_cnt.get();
    let ddl_fence_get_before = metric
      .get_key_li
      .borrow()
      .iter()
      .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
      .count();
    metric
      .data_commit_fault_q
      .borrow_mut()
      .push_back(KvErr::Conflict);
    let updated = sql(
      session
        .execute("UPDATE conflict_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // Durable lock acquire brackets the optimistic data conflict and the
    // pessimistic retry, then durable lock release follows the commit.
    assert_eq!(
      take_phase_li(&metric),
      vec![
        CommitPhase::TableLock,
        CommitPhase::Data,
        CommitPhase::Data,
        CommitPhase::TableLock,
      ]
    );
    // One pessimistic row lock plus one shared `table_ddl_fence_key` lock on
    // each of the two data-commit attempts (3 total); the table lock is durable.
    assert_eq!(metric.lock_req_cnt.get() - lock_call_before, 3);
    let ddl_fence_get_after = metric
      .get_key_li
      .borrow()
      .iter()
      .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
      .count();
    assert_eq!(ddl_fence_get_after - ddl_fence_get_before, 2);

    let row = sql(
      session
        .execute("SELECT v FROM conflict_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_retries_transient_conflicts_without_losing_the_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (metric, mut session) = shared_retry_session().await?;

    sql(
      session
        .execute("CREATE TABLE retry_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO retry_probe VALUES (1, 'alpha')")
        .await,
    )?;

    // The optimistic attempt and the first two pessimistic attempts fail, so
    // the bounded retry loop must recover and still apply exactly one update.
    run_data_prewrite_retry(
      &metric,
      &mut session,
      "deadlock",
      [KvErr::KeyLocked, KvErr::KeyLocked, KvErr::KeyLocked],
    )
    .await?;
    run_data_prewrite_retry(
      &metric,
      &mut session,
      "expired",
      [KvErr::LockTimeout, KvErr::LockTimeout, KvErr::LockTimeout],
    )
    .await?;
    // A conflict surfaces as `Serialization` from the optimistic commit.
    run_data_prewrite_retry(
      &metric,
      &mut session,
      "serialization",
      [KvErr::Conflict, KvErr::Conflict, KvErr::Conflict],
    )
    .await?;

    let row = sql(
      session
        .execute("SELECT v FROM retry_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "serialization");
    Ok(())
  })
}

#[test]
fn point_update_lock_and_refresh_keeps_filter_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE lock_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO lock_probe VALUES (1, 'alpha'), (2, 'keep')")
        .await,
    )?;

    let updated = sql(
      session
        .execute("UPDATE lock_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");

    let row = sql(
      session
        .execute("SELECT v FROM lock_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");

    // A predicate that does not hold on the locked row must update nothing.
    let skipped = sql(
      session
        .execute("UPDATE lock_probe SET v = 'gamma' WHERE id = 2 AND v = 'missing'")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let kept = sql(
      session
        .execute("SELECT v FROM lock_probe WHERE id = 2")
        .await,
    )?;
    assert_eq!(cell(&kept, 0, 0), "keep");
    Ok(())
  })
}
