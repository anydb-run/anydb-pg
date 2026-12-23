//! Peer-node cold reload of `ALTER ROLE ... RESET role`.
//!
//! An org-wide startup role is stored under `(org_id, 0, 0)`; a reload
//! must treat that namespace as authoritative and drop every previous entry
//! before inserting the loaded set, otherwise a reset role survives as a ghost
//! on another node.

use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use hio::MockRuntime;

use super::login;
use crate::{
  pl_sql::{cell_str, exec_all},
  support::{SimEngine, mock_engine},
};

type TestResult = Result<(), String>;

const ORG: &str = "rev07f3e3_role_reset";

#[test]
fn peer_reload_drops_a_reset_org_wide_startup_role() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine
      .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(ORG)).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, ORG, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE sess_r NOLOGIN;
      CREATE ROLE sess_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO sess_u;
      GRANT USAGE ON SCHEMA public TO sess_u;
      GRANT sess_r TO sess_u;
      ALTER ROLE sess_u SET role = sess_r;
      "#,
    )
    .await?;

    // The peer loads while the startup role is configured.
    let peer = Rc::new(
      engine
        .clone_core(&AnyDbConfig::default())
        .map_err(|e| e.to_string())?,
    );
    let peer_auth = PgOrgAuth::new(Rc::clone(&peer), 0, Some(ORG)).map_err(|e| e.to_string())?;
    peer.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    peer
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    let before_id = login(&peer_auth, ORG, "sess_u", "main_db").await?;
    let mut before = EmbedSqlSession::new(Rc::clone(&peer), before_id.clone());
    assert_eq!(
      cell_str(&mut before, "SELECT current_user")
        .await?
        .as_deref(),
      Some("sess_r")
    );

    // Reset it, then force the peer through a cold reload of the same database.
    exec_all(&mut admin, "ALTER ROLE sess_u RESET role").await?;
    peer.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    peer
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;

    // The login role resumes and the user still logs in normally.
    let after_id = login(&peer_auth, ORG, "sess_u", "main_db").await?;
    let mut after = EmbedSqlSession::new(Rc::clone(&peer), after_id);
    assert_eq!(
      cell_str(&mut after, "SELECT current_user")
        .await?
        .as_deref(),
      Some("sess_u")
    );
    Ok(())
  })
}
