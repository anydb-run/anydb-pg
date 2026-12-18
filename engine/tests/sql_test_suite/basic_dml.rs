use super::*;
use crate::support;

#[test]
fn filter_join_update_delete_and_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE dept (id int8, name text)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE emp (id int8, dept_id int8, name text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO dept (id, name) VALUES (1, 'eng')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO dept (id, name) VALUES (2, 'ops')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO emp (id, dept_id, name) VALUES (1, 1, 'alice')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO emp (id, dept_id, name) VALUES (2, 2, 'bob')")
        .await,
    )?;

    let filtered = sql(session.execute("SELECT name FROM emp WHERE id = 1").await)?;
    assert_eq!(filtered.row_li, vec![vec![Some(b"alice".to_vec())]]);

    let joined = sql(
      session
        .execute(
          "SELECT emp.name, dept.name FROM emp JOIN dept ON emp.dept_id = dept.id ORDER BY emp.id",
        )
        .await,
    )?;
    assert_eq!(
      joined.row_li,
      vec![
        vec![Some(b"alice".to_vec()), Some(b"eng".to_vec())],
        vec![Some(b"bob".to_vec()), Some(b"ops".to_vec())],
      ]
    );

    sql(
      session
        .execute("UPDATE emp SET name = 'carol' WHERE id = 2")
        .await,
    )?;
    let updated = sql(session.execute("SELECT name FROM emp WHERE id = 2").await)?;
    assert_eq!(updated.row_li, vec![vec![Some(b"carol".to_vec())]]);

    sql(session.execute("DELETE FROM emp WHERE id = 1").await)?;
    let left = sql(session.execute("SELECT id FROM emp").await)?;
    assert_eq!(left.row_li, vec![vec![Some(b"2".to_vec())]]);

    let catalog = sql(
      session
        .execute("SELECT relname FROM pg_catalog.pg_class")
        .await,
    )?;
    assert!(
      catalog
        .row_li
        .iter()
        .any(|row| { row.first().and_then(|value| value.as_deref()) == Some(b"emp".as_slice()) })
    );

    let explained = sql(session.execute("EXPLAIN SELECT * FROM emp").await)?;
    assert!(!explained.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_transaction_rolls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE TABLE t (id int8, v text)").await)?;
    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (1, 'keep')")
        .await,
    )?;
    sql(session.execute("ROLLBACK").await)?;
    let empty = sql(session.execute("SELECT * FROM t").await)?;
    assert!(empty.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn non_returning_dml_reports_the_affected_row_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE TABLE t (id int8, v text)").await)?;
    let inserted = sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (1, 'a')")
        .await,
    )?;
    assert_eq!(inserted.tag, "INSERT 0 1");
    let updated = sql(session.execute("UPDATE t SET v = 'b' WHERE id = 1").await)?;
    assert_eq!(updated.tag, "UPDATE 1");
    let deleted = sql(session.execute("DELETE FROM t WHERE id = 1").await)?;
    assert_eq!(deleted.tag, "DELETE 1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_update_preserves_unmentioned_columns_and_resolves_excluded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE t (id int8 PRIMARY KEY, a int8, b int8)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (id, a, b) VALUES (1, 10, 100)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO t (id, a, b) VALUES (1, 5, 999) \
           ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a + t.a",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT id, a, b FROM t").await)?;
    assert_eq!(
      out.row_li,
      vec![vec![
        Some(b"1".to_vec()),
        Some(b"15".to_vec()),
        Some(b"100".to_vec())
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn deferred_identity_is_not_consumed_by_a_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE t (id int8 GENERATED ALWAYS AS IDENTITY, email text UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("SET anydb.on_conflict_defer_autoid = 'on'")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (email) VALUES ('a@x')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (email) VALUES ('a@x') ON CONFLICT (email) DO NOTHING")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (email) VALUES ('b@x')")
        .await,
    )?;
    let out = sql(session.execute("SELECT id, email FROM t ORDER BY id").await)?;
    assert_eq!(
      out.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"a@x".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"b@x".to_vec())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_statement_simple_query_runs_every_statement() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8, v text)",
      TimeoutBudget::empty(),
    )
    .await?;
    let out = run_sql(
      &mut session,
      "INSERT INTO t (id, v) VALUES (1, 'a'); \
       INSERT INTO t (id, v) VALUES (2, 'b'); \
       SELECT id FROM t ORDER BY id",
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(out.len(), 3);
    match out.get(2) {
      Some(ExecOutput::RowSet(batch)) => {
        assert_eq!(batch.row_li.len(), 2);
        assert_eq!(batch.row_li[1][0], Some(b"2".as_slice()));
      }
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_statement_error_rolls_back_the_explicit_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8 PRIMARY KEY, v text)",
      TimeoutBudget::empty(),
    )
    .await?;
    run_sql(&mut session, "BEGIN", TimeoutBudget::empty()).await?;
    let err = run_sql(
      &mut session,
      "INSERT INTO t (id, v) VALUES (3, 'c'); \
       INSERT INTO t (id, v) VALUES (3, 'dup')",
      TimeoutBudget::empty(),
    )
    .await
    .expect_err("the duplicate key must abort the batch");
    assert!(err.to_string().contains("23505"));
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    run_sql(&mut session, "ROLLBACK", TimeoutBudget::empty()).await?;
    let out = run_sql(
      &mut session,
      "SELECT count(*) FROM t",
      TimeoutBudget::empty(),
    )
    .await?;
    match out.last() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"0".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_merge_and_copy_execute() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE TABLE t (id int8, v text)").await)?;
    sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (1, 'a')")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO t (id, v) VALUES (2, 'b')")
        .await,
    )?;
    let window = sql(
      session
        .execute("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM t ORDER BY id")
        .await,
    )?;
    assert_eq!(
      window.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"1".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"2".to_vec())],
      ]
    );
    sql(
      session
        .execute(
          "MERGE INTO t USING (VALUES (1, 'x'), (3, 'z')) AS s(id, v) ON t.id = s.id \
           WHEN MATCHED THEN UPDATE SET v = s.v \
           WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
        )
        .await,
    )?;
    let merged = sql(session.execute("SELECT id, v FROM t ORDER BY id").await)?;
    assert_eq!(
      merged.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"x".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"b".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"z".to_vec())],
      ]
    );
    let copied = sql(session.execute("COPY t TO STDOUT").await)?;
    assert_eq!(copied.tag, "COPY 3");
    assert_eq!(copied.row_li.len(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
