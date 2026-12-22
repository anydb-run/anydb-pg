//! DROP ORG drives the registered cross-engine org destroy hooks.

use core::cell::Cell;
use std::{error::Error as StdError, io::Error as IoError, rc::Rc};

use anydb_base::{EngineKind, OrgId, TimeoutBudget};
use anydb_engine_spi::OrgDestroySpi;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_org::{
  OrgDestroyPhase, OrgLoader, register_org_destroy_handler, unregister_org_destroy_hook,
};
use anydb_pg_engine::{EmbedOrgStore, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  auth::login as login_role,
  support::{MockEngine, SimEngine, mock_engine},
};

type TestResult = Result<(), Box<dyn StdError>>;

fn diag(error: Box<anydb_base::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

struct RecordingHandler {
  token: Cell<u64>,
  finished: Cell<u32>,
  finished_token: Cell<u64>,
}

impl RecordingHandler {
  fn new(token: u64) -> Self {
    Self {
      token: Cell::new(token),
      finished: Cell::new(0),
      finished_token: Cell::new(0),
    }
  }
}

impl OrgDestroySpi for RecordingHandler {
  type Error = String;

  async fn prepare_org_destroy(
    &self,
    _org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> Result<u64, String> {
    Ok(self.token.get())
  }

  async fn finish_org_destroy(
    &self,
    _org_id: OrgId,
    reclaim_token: u64,
    _budget: TimeoutBudget,
  ) -> Result<(), String> {
    self.finished.set(self.finished.get().saturating_add(1));
    self.finished_token.set(reclaim_token);
    Ok(())
  }
}

#[test]
fn drop_org_invokes_registered_engine_cleanup_hooks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (_admin_org, _admin_db, _admin_role) = engine
      .seed("org_admin", "admin_db", "admin", Default::default())
      .await?;
    let (victim, _victim_db, _victim_role) = engine
      .seed("org_victim", "victim_db", "victim", Default::default())
      .await?;
    let valkey = Rc::new(RecordingHandler::new(77));
    let pg = Rc::new(RecordingHandler::new(0));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&valkey));
    register_org_destroy_handler(EngineKind::Pg, Rc::clone(&pg));
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("org_admin"))?;
    let identity = login_role(&auth, "org_admin", "admin", "admin_db")
      .await
      .map_err(IoError::other)?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);
    let result = session
      .execute_simple(
        "DROP ORG org_victim;",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag);
    unregister_org_destroy_hook(EngineKind::Valkey);
    unregister_org_destroy_hook(EngineKind::Pg);
    result?;
    assert_eq!(valkey.finished.get(), 1);
    assert_eq!(valkey.finished_token.get(), 77);
    assert_eq!(pg.finished.get(), 1);
    let store = engine.org_store()?;
    assert!(
      store
        .load_by_id(victim.org_id, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert!(
      store
        .pending_destroy_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

struct PgRecoveryHandler {
  engine: Rc<MockEngine>,
  store: EmbedOrgStore<ScopedMemKvStore>,
}

impl PgRecoveryHandler {
  async fn recover(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<(), String> {
    let task = self
      .store
      .get_org_destroy_task(org_id, budget)
      .await
      .map_err(|err| err.to_string())?
      .ok_or_else(|| String::from("missing org destroy task"))?;
    if task.dbs_cleared {
      return Ok(());
    }
    self
      .engine
      .recover_org_destroy(org_id, budget)
      .await
      .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
    self
      .store
      .mark_org_destroy_dbs_cleared(org_id, budget)
      .await
      .map_err(|err| err.to_string())
  }
}

impl OrgDestroySpi for PgRecoveryHandler {
  type Error = String;

  async fn prepare_org_destroy(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<u64, String> {
    self.recover(org_id, budget).await?;
    Ok(0)
  }

  async fn finish_org_destroy(
    &self,
    org_id: OrgId,
    _reclaim_token: u64,
    budget: TimeoutBudget,
  ) -> Result<(), String> {
    self.recover(org_id, budget).await
  }
}

#[test]
fn begin_destroy_freezes_and_restart_finishes_remaining_databases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (_admin_org, _admin_db, _admin_role) = engine
      .seed("org_admin", "admin_db", "admin", Default::default())
      .await?;
    let (victim, victim_db, _victim_role) = engine
      .seed("org_victim", "victim_db", "victim", Default::default())
      .await?;
    let budget = TimeoutBudget::empty();
    let store = engine.org_store()?;
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim.org_id, victim_db.db_id, budget)
        .await?
        .is_some()
    );
    // The intent commit freezes login and database teardown starts only after
    // it; no database has been dropped yet when we simulate an exit here.
    store.begin_org_destroy(victim.org_id, budget).await?;
    let frozen = store
      .get_org(victim.org_id, budget)
      .await?
      .expect("org stays visible while frozen");
    assert!(frozen.suspended);
    assert!(frozen.check_engine(EngineKind::Pg).is_err());
    let task = store
      .get_org_destroy_task(victim.org_id, budget)
      .await?
      .expect("intent is durable");
    assert_eq!(task.phase, OrgDestroyPhase::Intent);
    assert!(!task.dbs_cleared);
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim.org_id, victim_db.db_id, budget)
        .await?
        .is_some(),
      "the first irreversible database operation has not run yet"
    );

    // Restart: a new engine context and store resume from the durable task.
    let reopened = Rc::new(engine.clone_node(&cfg)?);
    let reopened_store = reopened.org_store()?;
    let handler = Rc::new(PgRecoveryHandler {
      engine: Rc::clone(&reopened),
      store: reopened_store.clone(),
    });
    register_org_destroy_handler(EngineKind::Pg, handler);
    let resumed = reopened_store.resume_org_destroy(budget).await;
    unregister_org_destroy_hook(EngineKind::Pg);
    assert_eq!(resumed?, 1);
    assert!(
      reopened_store
        .load_by_id(victim.org_id, budget)
        .await?
        .is_none()
    );
    assert!(
      reopened
        .probe()
        .kv
        .get_database(victim.org_id, victim_db.db_id, budget)
        .await?
        .is_none()
    );
    assert!(reopened_store.pending_destroy_li(budget).await?.is_empty());
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
