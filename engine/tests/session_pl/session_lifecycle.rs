//! Idle-dehydration preconditions of the embedded session.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn dehydration_requires_a_stateless_idle_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    sql(
      session
        .execute_simple(
          "CREATE TABLE dehydrate_probe (id int8)",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("LISTEN probe_channel", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session with LISTEN registrations must not be dehydrated"
    );
    sql(
      session
        .execute_simple("UNLISTEN *", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("BEGIN", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "an open transaction must keep the active session alive"
    );
    sql(
      session
        .execute_simple("ROLLBACK", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(session.can_dehydrate());

    let out = sql(
      session
        .execute_simple(
          "COPY dehydrate_probe FROM STDIN",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    let copy_in = matches!(out.first(), Some(ExecOutput::CopyIn { .. }));
    drop(out);
    assert!(copy_in, "expected an open COPY FROM STDIN stream");
    assert!(
      !session.can_dehydrate(),
      "an open COPY FROM STDIN stream must not be dehydrated"
    );
    sql(session.copy_in_abort().await)?;
    assert!(session.can_dehydrate());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dehydration_blocks_a_session_with_a_temporary_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple(
          "CREATE TEMP TABLE tmp (id int); INSERT INTO tmp VALUES (1);",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session owning temporary tables must not be dehydrated"
    );
    let rows = sql(
      session
        .execute_simple("SELECT id FROM tmp", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(matches!(rows.first(), Some(ExecOutput::RowSet(_))));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dehydration_blocks_a_session_with_sql_prepare() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("PREPARE p1 AS SELECT 1", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session with SQL PREPARE statements must not be dehydrated"
    );
    let rows = sql(
      session
        .execute_simple("EXECUTE p1", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(matches!(rows.first(), Some(ExecOutput::RowSet(_))));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dehydration_blocks_a_session_with_sequence_currval() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("CREATE SEQUENCE seq_a", TimeoutBudget::empty(), &token)
        .await,
    )?;
    sql(
      session
        .execute_simple("SELECT nextval('seq_a')", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session with sequence session state must not be dehydrated"
    );
    // The session keeps its sequence counter across idle time, so the next
    // call continues from the previously allocated value.
    let rows = sql(
      session
        .execute_simple("SELECT nextval('seq_a')", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(matches!(rows.first(), Some(ExecOutput::RowSet(_))));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
