//! Ordered CDC invalidation delivery across independent nodes.
//!
//! Two `EngineCtx<MockTiKvClient>` nodes share only the TiKV mock cluster. The Infra core polls
//! the committed stream through `engine/cdc`, projects each change onto the
//! worker invalidation families, and the second node applies the drained events
//! without any node-to-node RPC.

use std::{error, rc::Rc};

use anydb_autoid::{AutoIdKey, AutoIdKind, AutoIdStore, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, EngineKind, Error, OrgId, RoleId, RoleScope, SchemaId, SqlType, TableId,
  TierPolicy, TimeoutBudget, TimeoutCeiling, Tso, now_ms,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableKey};
use anydb_cdc::{InvalidationKey, WatchPayload};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::CancelRegistry;
use anydb_pg_engine::{
  AnyDbBuilder, EmbedSqlSession, RuntimeInvalidation, auth::auth_lookup, cluster::LocalAbortHook,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_server::{CancelSecret, IdlePoolGroup};
use anydb_runtime::{AnyDbConfig, Error as AnydbError};
use cdc::{rt, scalar};
use flaky_feed::FlakyFeed;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use simple::exec;
use support::SimEngine;
use watch::{drain_after_commit, drain_in_order};

use crate::{cdc, flaky_feed, simple, support, watch};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Worker cores needed to prove per-core invalidation delivery.
const WORKER_CORE_CNT: usize = 3;

#[test]
fn suspended_org_terminates_only_its_sessions_even_when_resumed_in_same_batch() -> TestResult {
  rt()?.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("pg");
    let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let pg = MockTiKvClient::new(cluster.clone(), cluster.codec("pg")?);
    let cfg = AnyDbConfig::default();
    let engine = support::MockEngine::from_backends(pg, sys, &cfg)?;
    let mut instance: support::MockInstance = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO, Rc::new(cluster))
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

/// Builds one table descriptor for cache-eviction tests.
fn partition_table(
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
) -> anydb_catalog::TableMeta {
  anydb_catalog::TableMeta {
    org_id: OrgId::new(org_id),
    db_id: DatabaseId::new(db_id),
    schema_id: SchemaId::new(schema_id),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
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
    let (engine, cluster) = support::engine_parts(&cfg)?;
    let mut instance = AnyDbBuilder::new(cfg)
      .build_with_engine::<_, FlakyFeed, _>(engine, Tso::ZERO, Rc::new(cluster))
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

async fn lookup(
  auth: &anydb_pg_engine::PgOrgAuth<MockTiKvClient>,
  role: &str,
  database: &str,
  org: &str,
) -> Result<anydb_pg_proto::AuthLookup, anydb_base::Error> {
  use anydb_engine_spi::EngineAuthSpi;
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &anydb_engine_spi::EngineLoginReq {
        engine: EngineKind::Pg,
        role_name: role,
        database_name: database,
        org_hint: Some(org),
        sni_host: None,
        is_tls: false,
        default_org: Some(org),
      },
      TimeoutBudget::empty(),
      &token,
    )
    .await
}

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
    let cluster = MockCluster::new();
    cluster.add_keyspace("pg");
    let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let pg = MockTiKvClient::new(cluster.clone(), cluster.codec("pg")?);
    let cfg = AnyDbConfig::default();
    let engine = support::MockEngine::from_backends(pg, sys, &cfg)?;
    let mut instance: support::MockInstance = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO, Rc::new(cluster))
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

#[test]
fn cdc_poll_gap_fences_old_sessions_until_the_feed_recovers() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster) = support::engine_parts(&cfg)?;
    let mut instance = AnyDbBuilder::new(cfg)
      .build_with_engine::<_, FlakyFeed, _>(engine, Tso::ZERO, Rc::new(cluster))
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
    idle.test_insert(
      61,
      org.org_id,
      db.db_id,
      Tso::ZERO,
      CancelSecret::Mac([7; 4]),
    );
    let auth = auth_lookup(org.clone(), db, role).identity;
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
    assert!(idle.test_is_aborted(61));
    let gap = engine.revoke_status(org.org_id);
    assert!(
      !gap.complete,
      "an unrecovered feed gap must not claim full delivery"
    );
    assert!(!engine.admission_allowed(org.org_id, Tso::ZERO));
    let checkpoint = instance.cdc_checkpoint();
    assert!(engine.admission_allowed(org.org_id, Tso::new(checkpoint)));

    instance.infra_tick().await?;
    assert!(
      engine.revoke_status(org.org_id).complete,
      "the next committed batch re-confirms the gap"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn bind_disabled_user_session(
  engine: &Rc<support::MockEngine>,
  instance: &mut support::MockInstance,
  org: &anydb_org::OrgMeta,
  db: &anydb_catalog::DatabaseMeta,
  role_name: &str,
  user_name: &str,
) -> Result<
  (
    anydb_base::UserId,
    anydb_pg_engine::EmbedSqlSession<MockTiKvClient>,
  ),
  Box<dyn error::Error>,
> {
  let store = engine.org_store()?;
  let budget = TimeoutBudget::empty();
  let role = engine
    .create_role(
      org.org_id,
      db.db_id,
      role_name,
      RoleScope::DatabaseScoped,
      None,
    )
    .await?;
  let (user, _) = store
    .create_user(org.org_id, user_name, Some(db.db_id), budget)
    .await?;
  store
    .bind_login(
      org.org_id,
      user.user_id,
      EngineKind::Pg,
      role.role_id,
      budget,
    )
    .await?;
  let bound = store
    .get_role(org.org_id, EngineKind::Pg, role.role_id, budget)
    .await?
    .ok_or("missing bound role")?;
  let auth = auth_lookup(org.clone(), db.clone(), bound).identity;
  assert_eq!(auth.user_id, Some(user.user_id));
  let event_li = drain_after_commit(instance).await?;
  for (_, event) in event_li {
    engine.apply_invalidation(event);
  }
  let mut session = EmbedSqlSession::new(Rc::clone(engine), auth);
  exec(&mut session, "SELECT 1").await?;
  Ok((user.user_id, session))
}

#[test]
fn disabled_user_terminates_pg_sessions_and_keeps_other_users() -> TestResult {
  rt()?.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, db, _admin) = engine
      .seed("reap_t", "reap_db", "admin", TimeoutCeiling::default())
      .await?;
    let (alice_id, mut alice) =
      bind_disabled_user_session(&engine, &mut instance, &org, &db, "alice_login", "alice").await?;
    let (_bob_id, mut bob) =
      bind_disabled_user_session(&engine, &mut instance, &org, &db, "bob_login", "bob").await?;
    let store = engine.org_store()?;
    assert!(
      store
        .set_user_disabled(org.org_id, alice_id, true, TimeoutBudget::empty())
        .await?
        .is_some(),
      "disabling an active user must commit"
    );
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
    let (org, db, _admin) = engine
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
      .org_store()?
      .get_role_by_name(
        org.org_id,
        EngineKind::Pg,
        "alice_peer_login",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing alice role")?;
    let bob_role = engine
      .org_store()?
      .get_role_by_name(
        org.org_id,
        EngineKind::Pg,
        "bob_peer_login",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing bob role")?;
    let mut peer_alice = EmbedSqlSession::new(
      Rc::clone(&peer),
      auth_lookup(org.clone(), db.clone(), alice_role).identity,
    );
    let mut peer_bob = EmbedSqlSession::new(
      Rc::clone(&peer),
      auth_lookup(org.clone(), db.clone(), bob_role).identity,
    );
    exec(&mut peer_alice, "SELECT 1").await?;
    exec(&mut peer_bob, "SELECT 1").await?;
    engine
      .org_store()?
      .set_user_disabled(org.org_id, alice_id, true, TimeoutBudget::empty())
      .await?;
    let ts = Tso::new(engine.probe().tso.tso().await?);
    peer.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org { org_id: org.org_id },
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
    let cluster = MockCluster::new();
    cluster.add_keyspace("pg");
    let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let pg = MockTiKvClient::new(cluster.clone(), cluster.codec("pg")?);
    let cfg = AnyDbConfig::default();
    let engine = support::MockEngine::from_backends(pg, sys, &cfg)?;
    let cluster_b = cluster.clone();
    let mut instance: support::MockInstance = AnyDbBuilder::new(cfg.clone())
      .build_with_engine(engine, Tso::ZERO, Rc::new(cluster))
      .await?;
    let budget = TimeoutBudget::empty();
    let _ = drain_after_commit(&mut instance).await?;
    let sys_b = MockTiKvClient::new(cluster_b.clone(), cluster_b.codec("anydb")?);
    let pg_b = MockTiKvClient::new(cluster_b.clone(), cluster_b.codec("pg")?);
    let node_b = Rc::new(support::MockEngine::from_backends(pg_b, sys_b.clone(), &cfg)?);
    let key = AutoIdKey::column(1, 2, 3, 4);
    let store = TiKvAutoIdStore::new(sys_b);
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
    assert!(next > 500, "next allocation {next} must exceed the new watermark");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
