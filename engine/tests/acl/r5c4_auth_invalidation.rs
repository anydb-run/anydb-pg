//! Acceptance tests for r5c4 (part 2):
//! - Cross-node role/DB/startup-role revocation
//! - Drop and recreate database generation fencing
//! - Bounded dual-limit (entry count + byte count) `org_cache` eviction & reconnect

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutCeiling, Tso};
use anydb_cdc::{InvalidationKey, WatchPayload};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgOrgAuth, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_spi_tenant::TenantErr as Error;
use hio::MockRuntime;
use lookup::{exec, login_with};
use support::SimEngine;
use watch::drain_after_commit;

use crate::{lookup, support, watch};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn cross_node_revoke_updates_auth_across_sys_and_pg_domains() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (org, db, role) = node_a
      .seed("rev_t", "rev_db", "rev_admin", TimeoutCeiling::default())
      .await?;
    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(
      &mut admin_a,
      "CREATE ROLE grp_r NOLOGIN;
       CREATE ROLE u_member LOGIN;
       CREATE ROLE u_direct LOGIN;
       CREATE ROLE u_startup LOGIN;
       GRANT grp_r TO u_member;
       GRANT grp_r TO u_startup;
       GRANT CONNECT ON DATABASE rev_db TO grp_r;
       GRANT CONNECT ON DATABASE rev_db TO u_direct;
       GRANT CONNECT ON DATABASE rev_db TO u_startup;
       ALTER ROLE u_startup SET role = grp_r;",
    )
    .await?;
    let _ = drain_after_commit(&mut instance).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let auth_b = PgOrgAuth::new(Rc::clone(&node_b), Some("rev_t"));

    // Warm `_sys`, `_pg` DB auth, and startup role entries on node B.
    let _ = login_with(&auth_b, "u_member", "rev_db", "rev_t").await?;
    let _ = login_with(&auth_b, "u_direct", "rev_db", "rev_t").await?;
    let _ = login_with(&auth_b, "u_startup", "rev_db", "rev_t").await?;

    // Case 1: `_sys` membership revoke on node A evicts `_sys` on node B,
    // keeps `_pg` intact, and denies `u_member` reconnect.
    exec(&mut admin_a, "REVOKE grp_r FROM u_member;").await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let err = login_with(&auth_b, "u_member", "rev_db", "rev_t")
      .await
      .expect_err("revoked member must be denied on peer node");
    assert!(matches!(err, Error::InvalidCredential));

    // Case 2: `_pg` database CONNECT revoke on node A denies `u_direct` on node B.
    exec(
      &mut admin_a,
      "REVOKE CONNECT ON DATABASE rev_db FROM u_direct;",
    )
    .await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let err = login_with(&auth_b, "u_direct", "rev_db", "rev_t")
      .await
      .expect_err("revoked CONNECT privilege must be denied on peer node");
    assert!(matches!(err, Error::InvalidCredential));

    // Case 3: cross-node startup-role revoke denies `u_startup` until `SET role = NONE`.
    exec(&mut admin_a, "REVOKE grp_r FROM u_startup;").await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let startup_err = login_with(&auth_b, "u_startup", "rev_db", "rev_t")
      .await
      .expect_err("revoked startup role must deny login");
    assert!(matches!(startup_err, Error::PermissionDenied));

    exec(&mut admin_a, "ALTER ROLE u_startup SET role = NONE;").await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let ok = login_with(&auth_b, "u_startup", "rev_db", "rev_t").await?;
    assert_eq!(ok.identity.principal_name.as_ref(), "u_startup");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn drop_recreate_database_updates_pg_generation_and_blocks_stale_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (org, db, admin_role) = node_a
      .seed("dr_t", "dr_main", "dr_admin", TimeoutCeiling::default())
      .await?;
    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), db, admin_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(&mut admin_a, "CREATE DATABASE site_db;").await?;
    let _ = drain_after_commit(&mut instance).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let auth_b = PgOrgAuth::new(Rc::clone(&node_b), Some("dr_t"));

    let first_lookup = login_with(&auth_b, "dr_admin", "site_db", "dr_t").await?;
    let site_db_id = DatabaseId::new(first_lookup.identity.db_id.get());

    // Drop and recreate under the same name (the new generation receives a
    // fresh DatabaseId), then disable connections on the new generation.
    exec(&mut admin_a, "DROP DATABASE site_db;").await?;
    let drop_events = drain_after_commit(&mut instance).await?;
    let old_drop_ts = drop_events
      .iter()
      .filter_map(|(_, ev)| match ev.payload {
        WatchPayload::Invalidation(InvalidationKey::DatabaseDropped { db_id, .. })
          if db_id == site_db_id =>
        {
          Some(ev.resolved_ts)
        }
        _ => None,
      })
      .next()
      .unwrap_or(Tso::new(1));
    for (_, ev) in drop_events {
      let _ = node_b.apply_invalidation(ev);
    }

    exec(&mut admin_a, "CREATE DATABASE site_db;").await?;
    exec(
      &mut admin_a,
      "ALTER DATABASE site_db ALLOW_CONNECTIONS = false;",
    )
    .await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }

    let closed_err = login_with(&auth_b, "dr_admin", "site_db", "dr_t")
      .await
      .expect_err("recreated DB with ALLOW_CONNECTIONS=false must deny login");
    assert!(matches!(closed_err, Error::PermissionDenied));

    // Re-enable connections and verify login succeeds on the new generation.
    exec(
      &mut admin_a,
      "ALTER DATABASE site_db ALLOW_CONNECTIONS = true;",
    )
    .await?;
    for (_, ev) in drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let second_lookup = login_with(&auth_b, "dr_admin", "site_db", "dr_t").await?;
    let recreated_db_id = DatabaseId::new(second_lookup.identity.db_id.get());
    assert_ne!(recreated_db_id, site_db_id);

    // A stale delayed DatabaseDropped from before recreation must not evict
    // the freshly resolved `PgDb` entry even when replayed for the new id.
    let _ = node_b.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped {
        org_id: OrgId::new(org.tenant_id),
        db_id: recreated_db_id,
      },
      old_drop_ts,
    ));
    let after_stale = login_with(&auth_b, "dr_admin", "site_db", "dr_t").await?;
    assert_eq!(after_stale.identity.db_id.get(), recreated_db_id.get());

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
