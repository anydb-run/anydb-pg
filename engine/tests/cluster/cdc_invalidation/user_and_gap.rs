use anydb_base::OrgId;
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use hio::Runtime;

use super::*;

#[test]
fn cdc_poll_gap_fences_old_sessions_until_the_feed_recovers() -> TestResult {
  Runtime::new()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let (engine, _cluster) = support::engine_parts(&cfg)?;
    let mut instance = AnyDbBuilder::new(cfg)
      .build_with_engine::<_, FlakyFeed>(engine, Tso::ZERO)
      .await?;
    for _ in 0..8 {
      instance.infra_tick().await?;
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
    }
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("gap_t", "gap_db", "admin", TimeoutCeiling::default())
      .await?;
    let idle = IdlePoolGroup::default();
    let mut fx = park_real_sessions(
      &idle,
      vec![build_test_session(
        61,
        OrgId::new(org.tenant_id),
        db.db_id,
        Tso::ZERO,
        CancelSecret::Mac([7; 4]),
      )],
    )
    .await?;
    let auth = try_auth_lookup(org.clone(), db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let old = EmbedSqlSession::new(Rc::clone(&engine), auth);
    engine.register_local_abort_hook(0, LocalAbortHook::new(CancelRegistry::new()?, idle.clone()));

    FlakyFeed::fail_next();
    let err = instance
      .infra_tick()
      .await
      .expect_err("a feed failure must surface");
    assert!(matches!(err, AnydbError::Cdc(_)));
    assert!(
      old.is_terminated(),
      "a reconnect gap must fence sessions admitted before its checkpoint"
    );
    let swept = fx.pool.sweep();
    assert_eq!(swept.resumed_ids().collect::<Vec<_>>(), vec![61]);
    assert!(!fx.slots.contains_pid(61));
    let gap = engine.revoke_status(OrgId::new(org.tenant_id));
    assert!(
      !gap.complete,
      "an unrecovered feed gap must not claim full delivery"
    );
    assert!(!engine.admission_allowed(OrgId::new(org.tenant_id), Tso::ZERO));
    let checkpoint = instance.cdc_checkpoint();
    assert!(engine.admission_allowed(OrgId::new(org.tenant_id), Tso::new(checkpoint)));

    instance.infra_tick().await?;
    assert!(
      engine.revoke_status(OrgId::new(org.tenant_id)).complete,
      "the next committed batch re-confirms the gap"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn disabled_user_terminates_pg_sessions_and_keeps_other_users() -> TestResult {
  rt()?.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, db, admin) = engine
      .seed("reap_t", "reap_db", "admin", TimeoutCeiling::default())
      .await?;
    let (alice_id, mut alice) =
      bind_disabled_user_session(&engine, &mut instance, &org, &db, "alice_login", "alice").await?;
    let (_bob_id, mut bob) =
      bind_disabled_user_session(&engine, &mut instance, &org, &db, "bob_login", "bob").await?;
    let caller = anydb_spi_tenant::AuthSession {
      tenant_id: TenantId::new(org.tenant_id).ok_or("zero tenant")?,
      principal_id: PrincipalId::new(admin.role_id.get()).ok_or("zero role")?,
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(anydb_tenant::CAP_TENANT_ADMIN),
      trigger_ctx: Default::default(),
      is_system: false,
    };
    engine
      .tenant_plane()
      .disable_principal(&caller, alice_id.get())
      .await?;
    for (_, event) in drain_after_commit(&mut instance).await? {
      engine.apply_invalidation(event);
    }
    assert!(
      alice.is_terminated(),
      "a disabled user's existing Pg session must be terminated by the CDC apply"
    );
    assert!(
      exec(&mut alice, "SELECT 1").await.is_err(),
      "a disabled user's terminated session must reject further queries"
    );
    assert!(
      !bob.is_terminated(),
      "disabling one user must not terminate another user's session"
    );
    assert_eq!(scalar(&exec(&mut bob, "SELECT 1").await?), "1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn disabled_user_rejects_queries_after_org_invalidation_only() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let engine = instance.engine_handle();
    let (org, db, admin) = engine
      .seed(
        "reap_peer_t",
        "reap_peer_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let (alice_id, _) = bind_disabled_user_session(
      &engine,
      &mut instance,
      &org,
      &db,
      "alice_peer_login",
      "alice_peer",
    )
    .await?;
    let (_bob_id, _) = bind_disabled_user_session(
      &engine,
      &mut instance,
      &org,
      &db,
      "bob_peer_login",
      "bob_peer",
    )
    .await?;
    let peer = Rc::new(engine.clone_node(&cfg)?);
    let alice_role = engine
      .get_role_by_name(
        OrgId::new(org.tenant_id),
        "alice_peer_login",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing alice role")?;
    let bob_role = engine
      .get_role_by_name(
        OrgId::new(org.tenant_id),
        "bob_peer_login",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing bob role")?;
    let mut peer_alice = EmbedSqlSession::new(
      Rc::clone(&peer),
      try_auth_lookup(org.clone(), db.clone(), alice_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut peer_bob = EmbedSqlSession::new(
      Rc::clone(&peer),
      try_auth_lookup(org.clone(), db.clone(), bob_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(&mut peer_alice, "SELECT 1").await?;
    exec(&mut peer_bob, "SELECT 1").await?;
    let caller = anydb_spi_tenant::AuthSession {
      tenant_id: TenantId::new(org.tenant_id).ok_or("zero tenant")?,
      principal_id: PrincipalId::new(admin.role_id.get()).ok_or("zero role")?,
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(anydb_tenant::CAP_TENANT_ADMIN),
      trigger_ctx: Default::default(),
      is_system: false,
    };
    engine
      .tenant_plane()
      .disable_principal(&caller, alice_id.get())
      .await?;
    let ts = Tso::new(engine.probe().tso.tso().await?);
    peer.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(org.tenant_id),
      },
      ts,
    ));
    assert!(
      exec(&mut peer_alice, "SELECT 1").await.is_err(),
      "a peer that only received the org invalidation must reject the disabled user"
    );
    assert_eq!(
      scalar(&exec(&mut peer_bob, "SELECT 1").await?),
      "1",
      "an unrelated user on the peer must remain usable"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dual_keyspace_sys_autoid_change_invalidates_peer_cache() -> TestResult {
  rt()?.block_on(async {
    let cluster = MockKvCluster::new();
    let sys_ks = cluster.register_keyspace("anydb")?;
    let pg_ks = cluster.register_keyspace("pg")?;
    let sys = cluster.scoped(sys_ks.clone());
    let pg = cluster.scoped(pg_ks.clone());
    let cfg = AnyDbConfig::default();
    let engine = support::MockEngine::from_backends_with_keyspace(
      pg,
      pg_ks.clone(),
      sys,
      sys_ks.clone(),
      &cfg,
    )?;
    let cluster_b = cluster.clone();
    let mut instance: support::MockInstance = AnyDbBuilder::new(cfg.clone())
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let budget = TimeoutBudget::empty();
    let _ = drain_after_commit(&mut instance).await?;
    let sys_b = cluster_b.scoped(sys_ks.clone());
    let pg_b = cluster_b.scoped(pg_ks.clone());
    let node_b = Rc::new(support::MockEngine::from_backends_with_keyspace(
      pg_b,
      pg_ks,
      sys_b.clone(),
      sys_ks,
      &cfg,
    )?);
    let key = AutoIdKey::column(1, 2, 3, 4);
    let store = KvAutoIdStore::new(sys_b);
    store.rebase(key, 1000, i64::MAX, budget).await?;
    let _ = drain_after_commit(&mut instance).await?;
    let first = node_b
      .probe()
      .auto_id
      .0
      .alloc_one_budget(key, AutoIdKind::Int8, now_ms(), budget)
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(first, 1001);
    assert!(node_b.probe().auto_id.0.slot_of(key).is_some());

    // Node A resets the durable watermark downward on the control-plane
    // keyspace; node B must observe the `_sys` change through CatalogFeed.
    store.reset(key, 500, i64::MAX, budget).await?;
    let event_li = drain_after_commit(&mut instance).await?;
    let mut seen = false;
    for (_, event) in event_li {
      if matches!(
        event.invalidation(),
        Some(InvalidationKey::AutoId {
          watermark: Some(500),
          ..
        })
      ) {
        seen = true;
      }
      node_b.apply_invalidation(event);
    }
    assert!(seen, "SYS_AUTOID change on _sys must reach CatalogFeed");
    assert!(
      node_b.probe().auto_id.0.slot_of(key).is_none(),
      "the peer auto-id window must be invalidated"
    );
    let next = node_b
      .probe()
      .auto_id
      .0
      .alloc_one_budget(key, AutoIdKind::Int8, now_ms(), budget)
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      next > 500,
      "next allocation {next} must exceed the new watermark"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
