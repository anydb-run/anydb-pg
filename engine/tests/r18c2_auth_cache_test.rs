//! Tests for r18c2: zero-IO warm PG logins, frozen-account invalidation,
//! single-TSO concurrent snapshot loads, and `SingleFlight` coalescing.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EngineCtx, PgOrgAuth, PgRoleMember, auth::try_session_identity,
};
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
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

fn setup_with(cfg: AnyDbConfig) -> Result<TestSetup, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let raw_store = cluster.scoped(keyspace.clone());
  let (client, metric) = ProbeStore::new(raw_store.clone());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    client, keyspace, &cfg,
  )?);
  Ok((engine, metric, raw_store))
}

fn setup() -> Result<TestSetup, Box<dyn error::Error>> {
  setup_with(AnyDbConfig::default())
}

async fn set_frozen(
  engine: &EngineCtx<ProbeStore>,
  tenant: u64,
  principal: u64,
  frozen: bool,
) -> Result<(), Box<dyn error::Error>> {
  let tid = TenantId::new(tenant).ok_or("zero tenant")?;
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      PrincipalRow::TABLE,
    )
    .await?;
  let key = PrincipalRowKey {
    tenant_id: tenant,
    principal_id: principal,
  };
  let mut row = PrincipalRow::get(&txn, &key)
    .await?
    .ok_or("principal missing")?;
  row.frozen = frozen;
  PrincipalRow::put(&mut txn, &row).await?;
  txn.commit().await?;
  engine.invalidate_org_cache(OrgId::new(tenant));
  Ok(())
}

#[test]
fn warm_pg_login_performs_zero_kv_reads_and_zero_tso() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric, _raw) = setup()?;
    let (org, db, _role) = engine
      .seed("warm_org", "warm_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("warm_org"));
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: db.name.as_str(),
      tenant_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    // First login warms auth, frozen, org snapshot, DB, and role default caches.
    let lookup = auth.resolve_auth(&req, None, &token).await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;

    // Subsequent warm logins must issue 0 KV reads and 0 TSOs.
    metric.reset();
    for _ in 0..8 {
      let warm = auth.resolve_auth(&req, None, &token).await?;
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
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("frz_org"));
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "bob",
      database_name: db.name.as_str(),
      tenant_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    let lookup = auth.resolve_auth(&req, None, &token).await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;

    set_frozen(&engine, org.tenant_id, role.role_id.get(), true).await?;
    let auth_err = auth
      .resolve_auth(&req, None, &token)
      .await
      .expect_err("frozen role must fail resolve_auth");
    assert_eq!(auth_err, anydb_spi_tenant::TenantErr::InvalidCredential);
    let access_diag = engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .expect_err("frozen role must fail validate_session_access");
    assert_eq!(access_diag.sqlstate, "28000");

    set_frozen(&engine, org.tenant_id, role.role_id.get(), false).await?;
    metric.reset();
    let restored = auth.resolve_auth(&req, None, &token).await?;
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
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "team",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    engine
      .grant_role_member(
        &PgRoleMember {
          org_id: OrgId::new(org.tenant_id),
          role_id: team.role_id,
          member_id: alice.role_id,
          grantor_id: alice.role_id,
          admin_option: false,
        },
        TimeoutBudget::empty(),
      )
      .await?;

    // Verify on-demand role membership loads at a single TSO.
    engine.invalidate_org_cache(OrgId::new(org.tenant_id));
    metric.reset();
    let member_li = engine
      .list_role_member_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await?;
    assert!(
      member_li
        .iter()
        .any(|m| m.member_id == alice.role_id && m.role_id == team.role_id)
    );
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "list_role_member_li uses a single TSO"
    );

    // Now test concurrent `validate_session_access` coalescing through `org_snapshot`.
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("sf_org"));
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: db.name.as_str(),
      tenant_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let lookup = auth.resolve_auth(&req, None, &abort.token()).await?;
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
      let tso = h.await?.map_err(|d| d.message.to_string())?;
      assert!(tso.get() > 0);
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
        .create_role(CreateRoleSpec::login(
          OrgId::new(org.tenant_id),
          db.db_id,
          &format!("granted_{index}"),
          false,
          CapMask::from_raw(0),
          None,
        ))
        .await?;
      engine
        .grant_role_member(
          &PgRoleMember {
            org_id: OrgId::new(org.tenant_id),
            role_id: granted.role_id,
            member_id: alice.role_id,
            grantor_id: alice.role_id,
            admin_option: false,
          },
          TimeoutBudget::empty(),
        )
        .await?;
    }
    engine.invalidate_org_cache(OrgId::new(org.tenant_id));
    metric.reset();
    let member_li = engine
      .list_role_member_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await?;
    assert_eq!(member_li.len(), 20);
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
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "bob",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    let alice_id = try_session_identity(&org, &db, &alice)
      .expect("session identity requires non-zero tenant and role ids");
    let bob_id = try_session_identity(&org, &db, &bob)
      .expect("session identity requires non-zero tenant and role ids");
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
    let second_tso = second.map_err(|d| {
      format!(
        "another role of the same org must not wait on alice's role load: {}",
        d.message
      )
    })?;
    assert!(second_tso.get() > 0);
    resume.notify_one();
    let first_tso = first.await?.map_err(|d| d.message.to_string())?;
    assert!(first_tso.get() > 0);
    Ok(())
  }))
}

#[test]
fn over_budget_role_snapshot_insert_is_rejected_but_session_access_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for (tag, cfg) in [
      (
        "zero_entries",
        AnyDbConfig {
          org_cache_max_entry_cnt: 0,
          ..AnyDbConfig::default()
        },
      ),
      (
        "tiny_bytes",
        AnyDbConfig {
          org_cache_max_byte_cnt: 1,
          ..AnyDbConfig::default()
        },
      ),
    ] {
      let (engine, metric, _raw) = setup_with(cfg)?;
      let (org, db, alice) = engine
        .seed(
          &format!("role_budget_{tag}"),
          "role_budget_db",
          "alice",
          TimeoutCeiling::default(),
        )
        .await?;
      let alice_id = try_session_identity(&org, &db, &alice)
        .expect("session identity requires non-zero tenant and role ids");

      engine
        .validate_session_access(&alice_id, false, TimeoutBudget::empty())
        .await
        .map_err(|diag| diag.message.to_string())?;
      metric.reset();
      engine
        .validate_session_access(&alice_id, false, TimeoutBudget::empty())
        .await
        .map_err(|diag| diag.message.to_string())?;
      assert!(
        metric.get_req_cnt.get() > 0 || metric.scan_req_cnt.get() > 0,
        "{tag}: uncached role snapshot must re-read storage while still succeeding"
      );
    }
    Ok(())
  }))
}
