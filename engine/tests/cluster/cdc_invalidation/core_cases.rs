use super::*;

#[test]
fn suspended_org_terminates_only_its_sessions_even_when_resumed_in_same_batch() -> TestResult {
  rt()?.block_on(async {
    let cluster = MockKvCluster::new();
    let sys_ks = cluster.register_keyspace("anydb")?;
    let pg_ks = cluster.register_keyspace("pg")?;
    let sys = cluster.scoped(sys_ks.clone());
    let pg = cluster.scoped(pg_ks.clone());
    let cfg = AnyDbConfig::default();
    let engine =
      support::MockEngine::from_backends_with_keyspace(pg, pg_ks, sys, sys_ks, &cfg)?;
    let mut instance: support::MockInstance = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let store = engine.org_store()?;
    let budget = TimeoutBudget::empty();
    let id = store.ensure_bound_org(9, 42, budget).await?;
    let (org, db, role) = engine
      .seed("other", "shop", "app", TimeoutCeiling::default())
      .await?;
    let mut auth = auth_lookup(org, db, role).identity;
    let peer = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    auth.org_id = id;
    let first = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    auth.db_id = DatabaseId::new(991);
    let second = EmbedSqlSession::new(Rc::clone(&engine), auth);
    store.set_org_suspended(9, 42, true, budget).await?;
    store.set_org_suspended(9, 42, false, budget).await?;
    // Simulate a post-resume admission before the earlier revocation reaches this worker.
    let (_, admitted) = store.org_snapshot_at_read(id, budget).await?;
    let idle = IdlePoolGroup::default();
    let db_id = DatabaseId::new(991);
    for (pid, ts) in [(41, Tso::ZERO), (42, admitted)] {
      idle.test_insert(pid, id, db_id, ts, CancelSecret::Mac([7; 4]));
    }
    engine.register_local_abort_hook(0, LocalAbortHook::new(CancelRegistry::new()?, idle.clone()));
    for (_, event) in drain_after_commit(&mut instance).await? {
      engine.apply_invalidation(event);
    }
    assert!(idle.test_is_aborted(41) && !idle.test_is_aborted(42));
    assert!(first.is_terminated() && second.is_terminated());
    assert!(!peer.is_terminated());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn single_tick_consumes_a_ready_batch() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    // Drain the bootstrap catalog writes so the next frame only carries the
    // table change under test.
    for _ in 0..8 {
      instance.infra_tick().await?;
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
    }
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("ready_t", "ready_db", "admin", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    exec(&mut session, "CREATE TABLE ready_items (id int8)").await?;
    instance.infra_tick().await?;
    let event_li = drain_in_order(&instance);
    assert!(
      !event_li.is_empty(),
      "one infra tick must consume the ready CDC batch instead of returning None"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn created_user_keeps_session_until_disabled() -> TestResult {
  rt()?.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    for _ in 0..8 {
      instance.infra_tick().await?;
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
    }
    let engine = instance.engine_handle();
    let store = engine.org_store()?;
    let budget = TimeoutBudget::empty();
    let (org, db, role) = engine
      .seed("user_revoke", "user_db", "admin", TimeoutCeiling::default())
      .await?;
    for _ in 0..8 {
      instance.infra_tick().await?;
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
    }
    let (user, _) = store
      .create_user(org.org_id, "member", None, budget)
      .await?;
    let org_id = org.org_id;
    let base_identity = auth_lookup(org, db, role).identity;
    let mut identity = base_identity.clone();
    identity.user_id = Some(user.user_id);
    let session = EmbedSqlSession::new(Rc::clone(&engine), identity);
    drain_after_commit(&mut instance).await?;
    assert!(
      !session.is_terminated(),
      "creating a user must keep its new session"
    );
    store
      .set_user_disabled(org_id, user.user_id, true, budget)
      .await?;
    drain_after_commit(&mut instance).await?;
    assert!(
      session.is_terminated(),
      "disabling a user must revoke its session"
    );
    let (other, _) = store.create_user(org_id, "other", None, budget).await?;
    let mut other_identity = base_identity;
    other_identity.user_id = Some(other.user_id);
    let other_session = EmbedSqlSession::new(Rc::clone(&engine), other_identity);
    drain_after_commit(&mut instance).await?;
    assert!(
      !other_session.is_terminated(),
      "creating another user must keep its new session"
    );
    store.delete_user(org_id, other.user_id, budget).await?;
    drain_after_commit(&mut instance).await?;
    assert!(
      other_session.is_terminated(),
      "deleting a user must revoke its session"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cdc_invalidation_covers_every_family_in_commit_order() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: WORKER_CORE_CNT,
      ..AnyDbConfig::default()
    };
    let mut instance = support::new_instance(cfg).await?;
    let engine = instance.engine_handle();
    let org = engine
      .create_org("cdc_t", TimeoutCeiling::default())
      .await?;
    let db = engine
      .create_database(org.org_id, "cdc_db", RoleId::new(1))
      .await
      .map_err(|err| err.to_string())?;
    let role = engine
      .create_role(
        org.org_id,
        db.db_id,
        "cdc_u",
        RoleScope::ClusterSuperuser,
        None,
      )
      .await?;
    let mut renamed = org.clone();
    renamed.name = LocalHipStr::from("cdc_t2");
    engine.update_org(&renamed).await?;
    let mut renamed_role = role.clone();
    renamed_role.name = LocalHipStr::from("cdc_u2");
    engine.alter_role(&renamed_role).await?;

    let auth = auth_lookup(org.clone(), db.clone(), role.clone())
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(
      &mut session,
      "CREATE TABLE cdc_items (id int8 GENERATED ALWAYS AS IDENTITY, label text)",
    )
    .await?;
    exec(&mut session, "INSERT INTO cdc_items (label) VALUES ('a')").await?;

    let event_li = drain_after_commit(&mut instance).await?;
    assert!(
      !event_li.is_empty(),
      "the Infra core must publish CDC invalidations"
    );
    let core_cnt = instance.core_cnt();
    let mut key_li_by_core: Vec<Vec<InvalidationKey>> = vec![Vec::new(); core_cnt];
    let mut last_ts = vec![Tso::ZERO; core_cnt];
    for (core, event) in &event_li {
      assert!(
        *core > 0 && *core < core_cnt,
        "an invalidation must target a worker core, got {core}"
      );
      assert!(
        event.resolved_ts >= last_ts[*core],
        "CDC invalidations must keep their commit order on core {core}"
      );
      last_ts[*core] = event.resolved_ts;
      if let Some(key) = event.invalidation() {
        key_li_by_core[*core].push(key);
      }
    }
    let reference_li = key_li_by_core[1].clone();
    assert!(
      !reference_li.is_empty(),
      "worker core 1 must receive CDC invalidations"
    );
    for (core, key_li) in key_li_by_core.iter().enumerate().skip(1) {
      assert_eq!(
        key_li, &reference_li,
        "worker core {core} must observe the same invalidation set as core 1"
      );
      assert!(
        !key_li.contains(&InvalidationKey::All),
        "worker core {core} must not degrade to a full wipe"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::Org { .. })),
        "org rows must reach OrgPlane invalidation on core {core}"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::OrgName { .. })),
        "the SYS_ORG name index must invalidate by name hash on core {core}"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::Table { table_id, .. } if table_id.get() != 0)),
        "object DDL must invalidate the table handler on core {core}"
      );
      assert!(
        key_li
          .iter()
          .any(|key| matches!(key, InvalidationKey::AutoId { .. })),
        "identity allocation must invalidate the auto-increment handler on core {core}"
      );
    }
    // The allocating core also applies its own committed AutoId invalidation.
    // At the window ceiling that self-echo must keep the resident range
    // instead of rebasing the next identity value onto the durable watermark.
    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(org.org_id, db.db_id, "cdc_items")
      .ok_or("missing cdc_items")?
      .meta
      .clone();
    let id_col = meta
      .identity_col
      .ok_or("cdc_items must own an identity column")?;
    let seq_key = AutoIdKey::column(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.table_id.get(),
      id_col.get(),
    );
    let slot_before = engine.probe().auto_id.0.slot_of(seq_key).ok_or_else(|| {
      String::from("the identity allocation must leave a resident auto-id window")
    })?;
    // The allocating core applies its own committed AutoId invalidation. A
    // watermark at the window ceiling describes this very reservation, so the
    // self-echo must keep the range instead of rebasing the next value.
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::AutoId {
        org_id: OrgId::new(seq_key.org_id()),
        db_id: DatabaseId::new(seq_key.db_id()),
        kind: seq_key.kind(),
        object_id: seq_key.object_id(),
        sub_id: seq_key.sub_id(),
        watermark: Some(slot_before.end),
      },
      Tso::new(slot_before.commit_ts.saturating_add(1)),
    ));
    let slot_after = engine.probe().auto_id.0.slot_of(seq_key).ok_or_else(|| {
      String::from("a self-echo at the window ceiling must keep the resident auto-id window")
    })?;
    assert_eq!(
      slot_after.next, slot_before.next,
      "a self-echo must keep the next identifier of the resident window"
    );
    assert_eq!(
      slot_after.end, slot_before.end,
      "a self-echo must keep the ceiling of the resident window"
    );
    assert_eq!(
      engine
        .probe()
        .auto_id
        .0
        .alloc_one_budget(seq_key, AutoIdKind::Int8, now_ms(), TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?,
      2,
      "a retained window must continue with the next cached value"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn second_node_converges_after_applying_cdc_invalidation() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    assert_ne!(node_a.node_id, node_b.node_id);

    let (org, db, role) = node_a
      .seed("wire_t", "wire_db", "wire_u", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), db.clone(), role.clone())
      .identity
      .clone();
    let mut session_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
    exec(
      &mut session_a,
      "CREATE TABLE wire_rows (id int8 GENERATED ALWAYS AS IDENTITY, label text)",
    )
    .await?;
    exec(
      &mut session_a,
      "INSERT INTO wire_rows (label) VALUES ('from-a')",
    )
    .await?;

    let event_li = drain_after_commit(&mut instance).await?;
    for (_, event) in &event_li {
      node_b.apply_invalidation(event.clone());
    }

    let mut session_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
    assert_eq!(
      scalar(&exec(&mut session_b, "SELECT count(*) FROM wire_rows").await?),
      "1"
    );
    exec(
      &mut session_b,
      "INSERT INTO wire_rows (label) VALUES ('from-b')",
    )
    .await?;
    let id_li = exec(&mut session_a, "SELECT id FROM wire_rows ORDER BY id").await?;
    assert_eq!(id_li.row_li.len(), 2);
    let mut seen_li = Vec::new();
    for row in &id_li.row_li {
      seen_li.push(
        row
          .first()
          .and_then(|cell| cell.as_deref())
          .map(<[u8]>::to_vec),
      );
    }
    assert_ne!(
      seen_li[0], seen_li[1],
      "both nodes must allocate disjoint identities"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partition_invalidation_evicts_a_non_zero_schema_entry() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let cache = engine.probe().kv.cache();
    cache.put(partition_table(1, 2, 7, 42));
    cache.put(partition_table(1, 2, 8, 42));
    cache.put(partition_table(1, 2, 7, 43));
    assert_eq!(cache.len(), 3);

    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Partition {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        table_id: TableId::new(42),
      },
      Tso::new(9),
    ));

    assert_eq!(
      cache.len(),
      1,
      "every schema entry of the partitioned table must be evicted"
    );
    let survivor = TableKey::new(
      OrgId::new(1),
      DatabaseId::new(2),
      SchemaId::new(7),
      TableId::new(43),
    );
    assert!(cache.get(survivor).is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cdc_checkpoint_advances_on_empty_frames() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    // Drain the bootstrap catalog writes so later frames carry no metadata row.
    for _ in 0..8 {
      instance.infra_tick().await?;
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
    }
    let engine = instance.engine_handle();
    engine.probe().tso.tso().await?;
    let before = instance.cdc_checkpoint();
    instance.infra_tick().await?;
    assert!(
      instance.cdc_checkpoint() > before,
      "an empty resolved-timestamp frame must still advance the checkpoint"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cdc_poll_failure_marks_engine_and_workers_dirty() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let (engine, _cluster) = support::engine_parts(&cfg)?;
    let mut instance = AnyDbBuilder::new(cfg)
      .build_with_engine::<_, FlakyFeed>(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let cache = engine.probe().kv.cache();
    cache.put(partition_table(1, 2, 7, 42));
    assert!(!cache.is_empty());

    // Large transactions stream in batches. Fail the poll directly.
    let opened = FlakyFeed::open_count();
    FlakyFeed::fail_next();
    let err = instance
      .infra_tick()
      .await
      .expect_err("the injected CDC failure must surface");
    assert!(matches!(err, AnydbError::Cdc(_)));
    assert_eq!(FlakyFeed::open_count(), opened + 1);
    assert!(
      cache.is_empty(),
      "a poll failure must clear the local metadata cache"
    );
    let invalidation_li = instance.drain_invalidation(1);
    assert!(
      invalidation_li.contains(&InvalidationKey::All),
      "every worker must receive a full invalidation"
    );
    instance.infra_tick().await?;
    assert_eq!(FlakyFeed::open_count(), opened + 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn runtime_invalidation_fences_the_catalog_epoch() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = support::mock_engine(&cfg)?;
    let before = engine.bump_catalog_epoch(OrgId::new(1), DatabaseId::new(1), None);
    let applied = engine.apply_invalidation(RuntimeInvalidation {
      key: InvalidationKey::Table {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        schema_id: SchemaId::new(1),
        table_id: TableId::new(7),
        new_epoch: before + 7,
      },
      commit_ts: Tso::new(5),
      new_epoch: before + 7,
      user_revoke: None,
    });
    assert_eq!(applied, before + 7);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
