use super::*;

#[test]
fn org_role_rename_and_conn_limit_follow_cdc_invalidation() -> TestResult {
  use anydb_engine_spi::EngineAuthSpi;
  use anydb_pg_engine::{PgOrgAuth, auth::auth_lookup};

  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (org, db, role) = node_a
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut capped = org.clone();
    capped.max_conn = 1;
    node_a.update_org(&capped).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let auth = PgOrgAuth::new(Rc::clone(&node_b), 1, Some("acme"))?;
    let first = lookup(&auth, "alice", "acme_db", "acme").await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let lease = auth
      .acquire_conn_lease(&first, TimeoutBudget::empty(), &token)
      .await
      .expect("the first slot fits the org cap");
    let err = auth
      .acquire_conn_lease(&first, TimeoutBudget::empty(), &token)
      .await
      .expect_err("the second slot exceeds the org cap");
    assert!(matches!(err, Error::LimitExceeded(_)));
    auth.release_conn_lease(lease).await?;

    let mut renamed = org.clone();
    renamed.name = LocalHipStr::from("acme2");
    node_a.update_org(&renamed).await?;
    let mut renamed_role = role.clone();
    renamed_role.name = LocalHipStr::from("alice2");
    node_a.alter_role(&renamed_role).await?;

    let event_li = drain_after_commit(&mut instance).await?;
    for (_, event) in &event_li {
      node_b.apply_invalidation(event.clone());
    }

    let err = lookup(&auth, "alice2", "acme_db", "acme")
      .await
      .expect_err("the old org name must be evicted");
    assert_eq!(err.sqlstate(), "28000");
    // The evicted role name must be rejected instead of becoming an empty role.
    let denied = lookup(&auth, "alice", "acme_db", "acme2")
      .await
      .expect_err("the old role name must be evicted");
    assert_eq!(denied.sqlstate(), "28000");
    let renamed_lookup = lookup(&auth, "alice2", "acme_db", "acme2").await?;
    assert_eq!(renamed_lookup.identity.org_name.as_str(), "acme2");
    assert_eq!(renamed_lookup.identity.role_name.as_str(), "alice2");
    drop(auth_lookup(org, db, role));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_cdc_burst_keeps_sibling_db_autoid_window() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, site0_db, role) = engine
      .seed("site_cdc", "site0", "admin", TimeoutCeiling::default())
      .await?;
    let tpl_db = engine
      .create_database(org.org_id, "site_tpl", role.role_id)
      .await
      .map_err(|err| err.to_string())?;

    let mut site0_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), site0_db.clone(), role.clone()).identity,
    );
    exec(&mut site0_sess, "CREATE SEQUENCE site_id_seq").await?;

    // Populate the template database with >300 metadata rows (tables + routines)
    // so cloning it emits a CDC burst that exceeds the legacy 256-slot cap if
    // not coalesced per batch.
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), tpl_db.clone(), role.clone()).identity,
    );
    exec(&mut tpl_sess, "CREATE TABLE t_seed (id int8 PRIMARY KEY)").await?;
    for idx in 0..320_usize {
      exec(
        &mut tpl_sess,
        &format!(
          "CREATE FUNCTION fn_{idx}() RETURNS int8 LANGUAGE sql AS $$ SELECT {idx}::int8 $$"
        ),
      )
      .await?;
    }
    // Drain setup DDL before warming `site0`'s `AutoIdCache` window, then verify
    // cloning the heavy template preserves `site0`'s cached `[1..=8]` range.
    drain_after_commit(&mut instance).await?;

    assert_eq!(
      scalar(&exec(&mut site0_sess, "SELECT nextval('site_id_seq')").await?),
      "1"
    );
    assert_eq!(
      scalar(&exec(&mut site0_sess, "SELECT nextval('site_id_seq')").await?),
      "2"
    );
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, site0_db, role).identity,
    );
    exec(&mut dst_sess, "CREATE DATABASE site_dst TEMPLATE site_tpl").await?;
    let event_li = drain_after_commit(&mut instance).await?;
    assert!(
      !event_li.iter().any(|(_, event)| matches!(
        event.payload,
        WatchPayload::Invalidation(InvalidationKey::All)
      )),
      "coalesced template clone CDC burst must never overflow into InvalidationKey::All"
    );

    let third = scalar(&exec(&mut site0_sess, "SELECT nextval('site_id_seq')").await?);
    assert_eq!(third, "3");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_invalidation_and_do_ddl_loop_reload_evicted_scope() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg).await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("do_t", "do_db", "alice", TimeoutCeiling::default())
      .await?;
    let identity = auth_lookup(org.clone(), db.clone(), role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity);

    exec(&mut sess, "CREATE ROLE bob WITH LOGIN").await?;
    exec(&mut sess, "CREATE TABLE public.agent (id int8 PRIMARY KEY)").await?;
    exec(&mut sess, "INSERT INTO public.agent VALUES (7)").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION public.admin_rm(p_uid u64) RETURNS void LANGUAGE sql AS $$ DELETE FROM public.agent WHERE id = p_uid::int8; $$",
    )
    .await?;
    let table_id = engine
      .probe().dir
      .borrow()
      .table(org.org_id, db.db_id, "agent")
      .ok_or("missing agent table")?
      .meta
      .table_id;

    // 1. Applying `InvalidationKey::Table` marks the DB scope cold so the next
    // query reloads the evicted table descriptor instead of raising 42P01.
    engine.apply_invalidation(RuntimeInvalidation {
      key: InvalidationKey::Table {
        org_id: org.org_id,
        db_id: db.db_id,
        schema_id: SchemaId::new(1),
        table_id,
        new_epoch: 0,
      },
      commit_ts: Tso::ZERO,
      new_epoch: 0,
      user_revoke: None,
    });
    assert!(!engine.db_loaded(org.org_id, db.db_id));
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM public.agent WHERE id = 7").await?),
      "7"
    );
    assert!(engine.db_loaded(org.org_id, db.db_id));

    // 2. Multi-statement DO DDL transfers must survive interleaved CDC invalidation
    // without losing table or routine metadata mid-block.
    drain_after_commit(&mut instance).await?;
    exec(
      &mut sess,
      r#"
      DO $do$
      BEGIN
        ALTER SCHEMA public OWNER TO bob;
        ALTER TABLE public.agent OWNER TO bob;
        ALTER FUNCTION public.admin_rm(p_uid u64) OWNER TO bob;
      END
      $do$;
      "#,
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM public.agent WHERE id = 7").await?),
      "7"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_core_template_clone_inherits_durable_sequence_watermark() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg)?);
    let (org, site0_db, role) = node_a
      .seed("wm_t", "site0", "admin", TimeoutCeiling::default())
      .await?;
    let tpl_db = node_a
      .create_database(org.org_id, "tpl_seq", role.role_id)
      .await
      .map_err(|err| err.to_string())?;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(org.clone(), tpl_db, role.clone()).identity,
    );
    exec(&mut tpl_sess, "CREATE SEQUENCE public.mig_id_seq").await?;
    exec(
      &mut tpl_sess,
      "CREATE TABLE public.mig (id int8 PRIMARY KEY DEFAULT nextval('mig_id_seq'), ver int4)",
    )
    .await?;
    exec(&mut tpl_sess, "INSERT INTO public.mig (ver) VALUES (1)").await?;

    // Clone on a fresh core whose in-memory SequenceEntry still starts at called=false.
    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let mut clone_sess = EmbedSqlSession::new(
      Rc::clone(&node_b),
      auth_lookup(org.clone(), site0_db, role.clone()).identity,
    );
    exec(&mut clone_sess, "CREATE DATABASE dst_seq TEMPLATE tpl_seq").await?;
    let dst_db = node_b
      .probe()
      .kv
      .list_database_li(org.org_id, TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_seq")
      .ok_or("missing cloned dst_seq")?;
    let mut dst_sess =
      EmbedSqlSession::new(Rc::clone(&node_b), auth_lookup(org, dst_db, role).identity);
    let inserted_id: i64 = scalar(
      &exec(
        &mut dst_sess,
        "INSERT INTO public.mig (ver) VALUES (2) RETURNING id",
      )
      .await?,
    )
    .parse()?;
    assert!(
      inserted_id > 1,
      "cloned sequence must start above durable template watermark (got {inserted_id})"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn login_binding_refreshes_local_and_peer_authentication() -> TestResult {
  use anydb_pg_engine::PgOrgAuth;

  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node = instance.engine_handle();
    let (org, db, role) = node
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let peer = Rc::new(node.clone_core(&cfg)?);
    let local = PgOrgAuth::new(Rc::clone(&node), 0, Some("acme"))?;
    let remote = PgOrgAuth::new(Rc::clone(&peer), 1, Some("acme"))?;
    for auth in [&local, &remote] {
      assert_eq!(
        lookup(auth, "alice", "acme_db", "acme")
          .await?
          .identity
          .user_id,
        None
      );
    }
    let store = node.org_store()?;
    let (user, _) = store
      .create_user(
        org.org_id,
        "alice_user",
        Some(db.db_id),
        TimeoutBudget::empty(),
      )
      .await?;
    let commit = store
      .bind_login(
        org.org_id,
        user.user_id,
        EngineKind::Pg,
        role.role_id,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(commit.is_some());
    let owner = user.user_id;
    for (_, event) in drain_after_commit(&mut instance).await? {
      node.apply_invalidation(event.clone());
      peer.apply_invalidation(event);
    }
    assert_eq!(
      lookup(&local, "alice", "acme_db", "acme")
        .await?
        .identity
        .user_id,
      Some(owner)
    );
    assert_eq!(
      lookup(&remote, "alice", "acme_db", "acme")
        .await?
        .identity
        .user_id,
      Some(owner)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn revoke_status_tracks_committed_and_disconnected_sessions() -> TestResult {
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
    auth.org_id = id;
    let first = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    auth.db_id = DatabaseId::new(991);
    let second = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let before = engine.revoke_status(id);
    assert_eq!(before.committed_ts, Tso::ZERO);
    assert!(before.complete);

    store.set_org_suspended(9, 42, true, budget).await?;
    let mut revoke_ts = Tso::ZERO;
    for (_, event) in drain_after_commit(&mut instance).await? {
      if matches!(
        event.invalidation(),
        Some(InvalidationKey::OrgRevoked { .. })
      ) {
        revoke_ts = event.resolved_ts;
      }
      engine.apply_invalidation(event);
    }
    assert!(revoke_ts > Tso::ZERO);
    let during = engine.revoke_status(id);
    assert_eq!(during.committed_ts, revoke_ts);
    assert!(
      during.pending_sessions >= 2,
      "sessions still registered after abort count as pending"
    );
    assert!(
      !during.complete,
      "an open disconnect must not be reported as complete"
    );

    drop(first);
    drop(second);
    let done = engine.revoke_status(id);
    assert_eq!(done.committed_ts, revoke_ts);
    assert_eq!(done.disconnected_ts, revoke_ts);
    assert_eq!(done.pending_sessions, 0);
    assert!(done.complete);

    // A new login admitted after the revocation must not be killed by a late
    // replay of the older revocation row.
    let (org, db, role) = engine
      .seed("fresh_t", "fresh_db", "app", TimeoutCeiling::default())
      .await?;
    let mut fresh_auth = auth_lookup(org, db, role).identity;
    fresh_auth.org_id = id;
    let fresh = EmbedSqlSession::new(Rc::clone(&engine), fresh_auth);
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::OrgRevoked {
        org_id: id,
        engine: EngineKind::Pg,
      },
      Tso::new(revoke_ts.get().saturating_sub(1)),
    ));
    assert!(
      !fresh.is_terminated(),
      "a delayed older revocation must not kill a newer session"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn user_create_and_delete_never_revoke_the_org() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg).await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "user_cdc",
        "user_cdc_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db, role).identity,
    );
    let store = engine.org_store()?;
    let budget = TimeoutBudget::empty();
    let _ = drain_after_commit(&mut instance).await?;

    let (user, commit) = store
      .create_user(org.org_id, "member", None, budget)
      .await?;
    assert!(commit.is_some());
    let event_li = drain_after_commit(&mut instance).await?;
    assert!(
      !event_li.is_empty(),
      "user creation must reach the CDC feed"
    );
    for (_, event) in event_li {
      assert!(
        !matches!(
          event.invalidation(),
          Some(InvalidationKey::OrgRevoked { .. })
        ),
        "creating a user must not revoke the organization"
      );
      engine.apply_invalidation(event);
    }
    assert!(
      !session.is_terminated(),
      "creating a second user must keep the live session open"
    );
    exec(&mut session, "SELECT 1").await?;

    let removed = store.delete_user(org.org_id, user.user_id, budget).await?;
    assert!(removed.is_some());
    let event_li = drain_after_commit(&mut instance).await?;
    assert!(
      !event_li.is_empty(),
      "user deletion must reach the CDC feed"
    );
    for (_, event) in event_li {
      assert!(
        !matches!(
          event.invalidation(),
          Some(InvalidationKey::OrgRevoked { .. })
        ),
        "deleting a user must not revoke the organization"
      );
      engine.apply_invalidation(event);
    }
    assert!(
      !session.is_terminated(),
      "deleting a second user must keep the live session open"
    );
    exec(&mut session, "SELECT 1").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
