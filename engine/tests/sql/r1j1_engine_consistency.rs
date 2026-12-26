//! Wave 5 consistency regressions: snapshot pins, isolation validation and
//! dehydrated role restoration.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

async fn new_session(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed("r1j1", "r1j1_db", "r1j1_user", TimeoutCeiling::default())
    .await?;
  let identity = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  Ok(EmbedSqlSession::new(Rc::clone(engine), identity))
}

#[test]
fn explicit_transaction_pins_oldest_active_start_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = new_session(&engine).await?;
    assert_eq!(engine.oldest_active_start_ts(), 0);
    run(&mut session, "BEGIN").await?;
    let pinned = engine.oldest_active_start_ts();
    assert_ne!(pinned, 0, "BEGIN must publish its snapshot start timestamp");
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let lease = engine
      .probe()
      .kv
      .get_node_lease(engine.node_id.get(), TimeoutBudget::empty())
      .await?
      .ok_or("the node lease must exist after a heartbeat")?;
    assert_eq!(lease.oldest_active_start_ts, pinned);
    run(&mut session, "COMMIT").await?;
    assert_eq!(
      engine.oldest_active_start_ts(),
      0,
      "COMMIT must release the snapshot pin"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn invalid_isolation_level_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = new_session(&engine).await?;
    let abort = AbortSource::new();
    let err = session
      .execute_simple(
        "SET default_transaction_isolation = 'nonsense'",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("an unknown isolation level must be rejected")?;
    assert_eq!(err.sqlstate, "22023");
    // The standard level PostgreSQL promotes instead of rejecting still works.
    run(
      &mut session,
      "SET default_transaction_isolation = 'read uncommitted'",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rehydrated_session_restores_the_effective_role() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = new_session(&engine).await?;
    run(&mut session, "CREATE ROLE bob LOGIN").await?;
    run(&mut session, "SET ROLE bob").await?;
    assert_eq!(session.auth().principal_name.as_ref(), "bob");
    let delta = session.guc_delta();
    drop(session);

    let mut resumed = new_session(&engine).await?;
    assert_eq!(resumed.auth().principal_name.as_ref(), "r1j1_user");
    resumed.restore_guc_delta(&delta).await.map_err(diag)?;
    assert_eq!(
      resumed.auth().principal_name.as_ref(),
      "bob",
      "the dehydrated session must restore the role through the membership check"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pristine_session_has_empty_guc_overlay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = new_session(&engine).await?;
    // Defaults such as `session_authorization` and `search_path` are rebuilt
    // by the resumed session itself, so parking a pristine connection must
    // not persist an overlay at all.
    assert!(
      session.guc_delta().setting_li.is_empty(),
      "a pristine session must not persist its construction defaults"
    );
    run(&mut session, "SET application_name = 'probe'").await?;
    let delta = session.guc_delta();
    assert_eq!(delta.setting_li.len(), 1);
    assert_eq!(delta.setting_li[0].key.as_str(), "application_name");
    assert_eq!(delta.setting_li[0].val.as_str(), "probe");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
