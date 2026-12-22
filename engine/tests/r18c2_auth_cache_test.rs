//! Tests for r18c2: zero-IO warm PG logins, frozen-account invalidation,
//! single-TSO concurrent snapshot loads, and `SingleFlight` coalescing.

use std::{error, rc::Rc, time::Duration};

use anydb_admin_core::{AdminIdentity, FrozenAdminSpi};
use anydb_base::{EngineKind, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_org::{RoleMember, org_role_member_rev_key};
use anydb_pg_engine::{EngineCtx, PgOrgAuth, session_identity};
use anydb_runtime::AnyDbConfig;
use hio::{MockRuntime, spawn_local};
use hio_exec::timeout;
use hio_sync::{AbortSource, Notify};
use probe_store::{ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

type TestSetup = (Rc<EngineCtx<ProbeStore>>, Rc<ProbeMetric>, ScopedMemKvStore);

fn setup() -> Result<TestSetup, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let cfg = AnyDbConfig::default();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let raw_store = cluster.scoped(keyspace.clone());
  let (client, metric) = ProbeStore::new(raw_store.clone());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    client, keyspace, &cfg,
  )?);
  Ok((engine, metric, raw_store))
}

fn platform_identity(org_id: anydb_base::OrgId) -> AdminIdentity {
  AdminIdentity {
    org_id,
    org_name: String::from("anydb"),
    role_id: RoleId::new(1),
    role_name: String::from("root"),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

#[test]
fn warm_pg_login_performs_zero_kv_reads_and_zero_tso() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric, _raw) = setup()?;
    let (org, db, _role) = engine
      .seed("warm_org", "warm_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("warm_org"))?;
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "alice",
      database_name: db.name.as_str(),
      org_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    // First login warms auth, frozen, org snapshot, DB, and role default caches.
    let lookup = auth
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;

    // Subsequent warm logins must issue 0 KV reads and 0 TSOs.
    metric.reset();
    for _ in 0..8 {
      let warm = auth
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await?;
      engine
        .validate_session_access(&warm.identity, false, TimeoutBudget::empty())
        .await
        .map_err(|d| d.message.to_string())?;
    }
    assert_eq!(metric.begin_cnt.get(), 0, "warm login must consume 0 TSOs");
    assert_eq!(
      metric.get_req_cnt.get(),
      0,
      "warm login must consume 0 KV Gets"
    );
    assert_eq!(
      metric.scan_req_cnt.get(),
      0,
      "warm login must consume 0 KV Scans"
    );
    Ok(())
  }))
}

#[test]
fn frozen_account_invalidation_rejects_and_restores_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric, _raw) = setup()?;
    let (org, db, role) = engine
      .seed("frz_org", "frz_db", "bob", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("frz_org"))?;
    let plane = engine.admin_plane();
    let plat = platform_identity(org.org_id);
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "bob",
      database_name: db.name.as_str(),
      org_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    let lookup = auth
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;

    assert!(
      plane
        .freeze_account(
          &plat,
          role.name.as_str(),
          org.org_id,
          TimeoutBudget::empty()
        )
        .await?
    );
    assert!(
      auth
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await
        .is_err()
    );
    assert!(
      engine
        .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
        .await
        .is_err()
    );

    assert!(
      plane
        .unfreeze_account(
          &plat,
          role.name.as_str(),
          org.org_id,
          TimeoutBudget::empty()
        )
        .await?
    );
    metric.reset();
    let restored = auth
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await?;
    engine
      .validate_session_access(&restored.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;
    Ok(())
  }))
}

#[test]
fn single_flight_coalesces_concurrent_cold_org_snapshot_loads_to_one_tso() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric, _raw) = setup()?;
    let (org, db, alice) = engine
      .seed("sf_org", "sf_db", "alice", TimeoutCeiling::default())
      .await?;
    let team = engine
      .create_role(
        org.org_id,
        db.db_id,
        "team",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    engine
      .grant_role_member(
        &RoleMember {
          org_id: org.org_id,
          engine: EngineKind::Pg,
          role_id: team.role_id,
          member_id: alice.role_id,
          admin_option: false,
          inherit_option: true,
          set_option: true,
        },
        TimeoutBudget::empty(),
      )
      .await?;

    // Verify on-demand role closure loads transitive roles at a single TSO.
    engine.invalidate_org_cache(org.org_id);
    metric.reset();
    let closure = engine
      .load_role_closure(org.org_id, alice.role_id, TimeoutBudget::empty())
      .await?;
    assert!(closure.contains(&alice.role_id));
    assert!(closure.contains(&team.role_id));
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "load_role_closure uses a single TSO"
    );

    // Now test concurrent `validate_session_access` coalescing through `org_snapshot`.
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("sf_org"))?;
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "alice",
      database_name: db.name.as_str(),
      org_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let lookup = auth
      .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
      .await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;
    // Evict `_sys` org snapshot via `alter_role`.
    engine.alter_role(&alice).await?;
    metric.reset();
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    *metric.scan_gate.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&resume)));

    let mut auth_handles = Vec::new();
    for _ in 0..4 {
      let eng = Rc::clone(&engine);
      let id = lookup.identity.clone();
      auth_handles.push(spawn_local(async move {
        eng
          .validate_session_access(&id, false, TimeoutBudget::empty())
          .await
      }));
    }
    timeout(Duration::from_millis(200), entered.notified()).await?;
    resume.notify_one();
    for h in auth_handles {
      assert!(h.await?.is_ok());
    }
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "concurrent cold org_snapshot loads must coalesce onto a single TSO"
    );
    Ok(())
  }))
}

#[test]
fn role_closure_cold_load_uses_inline_reverse_flags_without_get() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric, _raw) = setup()?;
    let (org, db, alice) = engine
      .seed("flag_org", "flag_db", "alice", TimeoutCeiling::default())
      .await?;
    for index in 0..20_u64 {
      let granted = engine
        .create_role(
          org.org_id,
          db.db_id,
          &format!("granted_{index}"),
          RoleScope::DatabaseScoped,
          None,
        )
        .await?;
      engine
        .grant_role_member(
          &RoleMember {
            org_id: org.org_id,
            engine: EngineKind::Pg,
            role_id: granted.role_id,
            member_id: alice.role_id,
            admin_option: false,
            inherit_option: true,
            set_option: true,
          },
          TimeoutBudget::empty(),
        )
        .await?;
    }
    engine.invalidate_org_cache(org.org_id);
    metric.reset();
    let closure = engine
      .load_role_closure(org.org_id, alice.role_id, TimeoutBudget::empty())
      .await?;
    assert_eq!(closure.len(), 21);
    assert_eq!(metric.begin_cnt.get(), 1, "closure load uses one TSO");
    assert_eq!(
      metric.get_req_cnt.get(),
      0,
      "inline reverse flags must not issue fallback Gets"
    );
    Ok(())
  }))
}

#[test]
fn legacy_empty_reverse_flags_batch_into_one_get() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric, raw_store) = setup()?;
    let (org, db, alice) = engine
      .seed(
        "legacy_org",
        "legacy_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut granted_li = Vec::new();
    for index in 0..20_u64 {
      let granted = engine
        .create_role(
          org.org_id,
          db.db_id,
          &format!("legacy_{index}"),
          RoleScope::DatabaseScoped,
          None,
        )
        .await?;
      engine
        .grant_role_member(
          &RoleMember {
            org_id: org.org_id,
            engine: EngineKind::Pg,
            role_id: granted.role_id,
            member_id: alice.role_id,
            admin_option: false,
            inherit_option: true,
            set_option: true,
          },
          TimeoutBudget::empty(),
        )
        .await?;
      granted_li.push(granted.role_id);
    }
    for granted_id in granted_li {
      let reverse = org_role_member_rev_key(org.org_id, EngineKind::Pg, alice.role_id, granted_id);
      raw_store
        .write_batch(
          &[WriteItem {
            key: reverse,
            op: WriteOp::Put(Vec::new()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await?;
    }
    metric.reset();
    let closure = engine
      .load_role_closure(org.org_id, alice.role_id, TimeoutBudget::empty())
      .await?;
    assert_eq!(closure.len(), 21);
    assert_eq!(
      metric.get_req_cnt.get(),
      1,
      "legacy empty reverse flags must coalesce into one batch Get"
    );
    Ok(())
  }))
}

#[test]
fn different_roles_of_same_org_do_not_block_cold_role_snapshot_load() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric, _raw) = setup()?;
    let (org, db, alice) = engine
      .seed(
        "role_sf_org",
        "role_sf_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let bob = engine
      .create_role(org.org_id, db.db_id, "bob", RoleScope::DatabaseScoped, None)
      .await?;
    let alice_id = session_identity(&org, &db, &alice);
    let bob_id = session_identity(&org, &db, &bob);
    engine
      .validate_session_access(&alice_id, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| diag.message.to_string())?;
    engine.alter_role(&alice).await?;
    metric.reset();
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    *metric.scan_gate.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&resume)));
    let first = spawn_local({
      let engine = Rc::clone(&engine);
      let alice_id = alice_id.clone();
      async move {
        engine
          .validate_session_access(&alice_id, false, TimeoutBudget::empty())
          .await
      }
    });
    timeout(Duration::from_millis(200), entered.notified()).await?;
    let second = timeout(
      Duration::from_millis(200),
      engine.validate_session_access(&bob_id, false, TimeoutBudget::empty()),
    )
    .await?;
    assert!(
      second.is_ok(),
      "another role of the same org must not wait on alice's role load"
    );
    resume.notify_one();
    assert!(first.await?.is_ok());
    Ok(())
  }))
}

#[test]
fn over_budget_role_snapshot_insert_is_rejected_but_session_access_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, _metric, _raw) = setup()?;
    let (org, db, alice) = engine
      .seed(
        "role_budget_org",
        "role_budget_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let alice_id = session_identity(&org, &db, &alice);

    engine.set_org_cache_limits_for_test(0, usize::MAX);
    engine
      .validate_session_access(&alice_id, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| diag.message.to_string())?;
    assert!(
      !engine.has_pg_role_snapshot_for_test(org.org_id, alice.role_id),
      "a zero-entry cache must not report an installed snapshot"
    );

    engine.set_org_cache_limits_for_test(usize::MAX, 1);
    engine
      .validate_session_access(&alice_id, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| diag.message.to_string())?;
    assert!(
      !engine.has_pg_role_snapshot_for_test(org.org_id, alice.role_id),
      "an over-budget snapshot must not be reported as installed"
    );
    Ok(())
  }))
}
