use super::*;
use crate::support;

#[test]
fn extended_query_parameter_binds_text_value() -> TestResult {
  use std::rc::Rc;

  use anydb_base::TimeoutCeiling;
  use anydb_pg_engine::{EmbedSqlSession, auth::try_auth_lookup};
  use anydb_pg_proto::SqlSessionSpi;
  use hio_sync::AbortSource;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    sql(
      session
        .execute_simple(
          "CREATE TABLE t (id int8, v text)",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await,
    )?;
    sql(
      session
        .execute_simple(
          "INSERT INTO t (id, v) VALUES (1, 'x')",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "s",
          "SELECT v FROM t WHERE id = $1",
          &[Oid::new(20)],
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &[],
          param_val_li: &[Some(b"1".as_slice())],
          result_format_li: &[],
        })
        .await,
    )?;
    let out = sql(
      session
        .execute_portal("p", 0, TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    match out {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert_eq!(batch.row_li[0][0], Some(b"x".as_slice()));
      }
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn suspended_portal_never_replays_the_dml() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8, v text)",
      TimeoutBudget::empty(),
    )
    .await?;
    let abort = AbortSource::new();
    session
      .parse(
        "s",
        "INSERT INTO t (id, v) VALUES (1, 'a') RETURNING id",
        &[],
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    session
      .bind(BindReq {
        portal: "p",
        stmt: "s",
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await
      .map_err(diag)?;
    let first = session
      .execute_portal("p", 1, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    match first {
      ExecOutput::RowSet(batch) => assert_eq!(batch.row_li.len(), 1),
      other => panic!("expected a row set, got {other:?}"),
    }
    let second = session
      .execute_portal("p", 1, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    match second {
      ExecOutput::RowSet(batch) => assert!(batch.row_li.is_empty()),
      other => panic!("expected an exhausted row set, got {other:?}"),
    }
    let out = run_sql(
      &mut session,
      "SELECT count(*) FROM t",
      TimeoutBudget::empty(),
    )
    .await?;
    match out.last() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"1".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn portal_timeout_is_checked_before_binding() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let abort = AbortSource::new();
    session
      .parse(
        "s",
        "SELECT 1",
        &[],
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    session
      .bind(BindReq {
        portal: "p",
        stmt: "s",
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await
      .map_err(diag)?;
    let past = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .unwrap_or_else(Instant::now);
    let expired = TimeoutBudget::new(Some(past), None, None);
    let err = session
      .execute_portal("p", 0, expired, &abort.token())
      .await
      .expect_err("an expired budget must reject the execution");
    assert_eq!(err.sqlstate, "57014");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn statement_timeout_rolls_back_an_explicit_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t (id int8)",
      TimeoutBudget::empty(),
    )
    .await?;
    run_sql(&mut session, "BEGIN", TimeoutBudget::empty()).await?;
    run_sql(
      &mut session,
      "INSERT INTO t (id) VALUES (1)",
      TimeoutBudget::empty(),
    )
    .await?;
    let past = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .unwrap_or_else(Instant::now);
    let expired = TimeoutBudget::new(Some(past), None, None);
    let err = run_sql(&mut session, "SELECT 1", expired)
      .await
      .expect_err("the statement must time out");
    assert!(err.to_string().contains("57014"));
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
