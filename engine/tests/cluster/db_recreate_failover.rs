//! Local same-name recreation after a remote drop whose CDC event is delayed.

use std::{pin::pin, rc::Rc, time::Instant};

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, NodeId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutCeiling, Tso, tso_physical_ms,
};
use anydb_catalog::{
  CatalogNameKind, ColumnMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, NodeLease,
  ReplicaIdentity, SchemaFence, TableExtList, TableKey, TableMeta, meta_name_key, node_lease_key,
  schema_ver_key,
};
use anydb_cdc::InvalidationKey;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgRoleRecord, RuntimeInvalidation, auth::try_auth_lookup,
  engine::seed_id,
};
use anydb_spi_kv::{KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_tenant::SessionIdentity;
use anydb_tenant::TenantMeta;
use execute::exec_all;
use hio::MockRuntime;
use poll::{poll_once, poll_ready};
use support::SimEngine;

use crate::{execute, poll, support};

type TestResult = Result<(), String>;

fn session_identity(
  org: &TenantMeta,
  db: &anydb_catalog::DatabaseMeta,
  role: &PgRoleRecord,
) -> SessionIdentity {
  try_auth_lookup(org.clone(), db.clone(), role.clone())
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
}

fn table_meta(org_id: OrgId, db_id: DatabaseId, table_id: u64, phys: i64, name: &str) -> TableMeta {
  TableMeta {
    org_id,
    db_id,
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: name.into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(0),
    phys_table_id: phys,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: Some(ColId::new(1)),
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
fn local_recreate_evicts_old_generation_and_ignores_delayed_drop() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, db, role) = engine
      .seed(
        "recreate_local",
        "postgres",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = session_identity(&org, &db, &role);
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_all(&mut sess, "CREATE TABLE ghost(id bigint PRIMARY KEY)").await?;
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "ghost")
        .is_some()
    );

    // The remote node dropped the database but its CDC event has not arrived.
    let drop_ts = engine
      .probe()
      .kv
      .delete_database_ts(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "ghost")
        .is_some(),
      "the local view must still hold the old generation before the drop event"
    );

    let recreated = engine
      .create_database_budget(
        org_id,
        db.name.as_str(),
        role.role_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    assert_ne!(recreated.db_id, db_id);
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, recreated.db_id, "ghost")
        .is_none(),
      "the old generation objects must be evicted before the new database is written"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "ghost")
        .is_none(),
      "the previous generation scope must be evicted from the local directory"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(org_id, recreated.db_id, "public")
        .is_some(),
      "the recreated database must own a clean public schema"
    );

    // The delayed drop is causally older than the recreation and must be skipped.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(org_id, recreated.db_id, "public")
        .is_some(),
      "a delayed drop must not erase the recreated public schema"
    );
    Ok(())
  }))
}

#[test]
fn ensure_database_evicts_old_generation_seen_by_a_sibling_core() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, db, role) = node_a
      .seed(
        "recreate_sibling",
        "postgres",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = session_identity(&org, &db, &role);
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
    exec_all(&mut sess_a, "CREATE TABLE ghost(id bigint PRIMARY KEY)").await?;

    // A sibling core loads the same database before the remote drop.
    let node_b = Rc::new(node_a.clone_core(&cfg).map_err(|err| err.to_string())?);
    node_b
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      node_b
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "ghost")
        .is_some(),
      "the sibling core must have loaded the first generation"
    );
    // A sibling DDL registers the old-generation descriptor in node B's
    // directory and tracks its L1 fence epoch, which recreation must evict.
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
    exec_all(&mut sess_b, "CREATE TABLE sibling(id bigint PRIMARY KEY)").await?;
    let sibling_key = {
      let dir = node_b.probe().dir.borrow();
      let sib = dir
        .table(org_id, db_id, "sibling")
        .ok_or("the sibling DDL must register the table in the sibling directory")?;
      TableKey::new(org_id, db_id, sib.meta.schema_id, sib.meta.table_id)
    };
    let sibling_ep = node_b
      .probe()
      .kv
      .cache()
      .fence()
      .observed_epoch(sibling_key);

    // Drop and recreate only in storage (through node A), while node B keeps
    // its stale first-generation view until its own ensure call.
    let drop_ts = node_a
      .probe()
      .kv
      .delete_database_ts(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    let recreated = node_a
      .create_database_budget(
        org_id,
        db.name.as_str(),
        role.role_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    assert_ne!(recreated.db_id, db_id);

    let restored = node_b
      .ensure_database(org_id, db.name.as_str(), role.role_id)
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(restored.db_id, recreated.db_id);
    assert!(
      node_b.probe().kv.cache().is_empty()
        && node_b
          .probe()
          .kv
          .cache()
          .fence()
          .observed_epoch(sibling_key)
          > sibling_ep,
      "recreating the database must advance the L1 fence and leave the L1 cache empty"
    );
    assert!(
      node_b
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "sibling")
        .is_none(),
      "recreating the database must evict old-generation descriptors on the sibling core"
    );
    assert!(
      node_b
        .probe()
        .dir
        .borrow()
        .table(org_id, recreated.db_id, "ghost")
        .is_none(),
      "ensure_database must evict the previous generation before restoring metadata"
    );
    assert!(
      node_b
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "ghost")
        .is_none(),
      "ensure_database must evict the old same-name generation on the sibling core"
    );
    node_b
      .ensure_db_loaded(org_id, recreated.db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      node_b
        .probe()
        .dir
        .borrow()
        .schema(org_id, recreated.db_id, "public")
        .is_some(),
      "the recreated database must load its own public schema"
    );

    let _ = node_b.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));
    assert!(
      node_b
        .probe()
        .dir
        .borrow()
        .schema(org_id, recreated.db_id, "public")
        .is_some(),
      "the delayed drop must not evict the recreated database on the sibling core"
    );
    Ok(())
  }))
}

#[test]
fn older_same_generation_load_does_not_overwrite_a_newer_snapshot() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, db, _role) = engine
      .seed(
        "recreate_race",
        "postgres",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    engine
      .probe()
      .kv
      .register_table_with_ext(
        &table_meta(org_id, db_id, 4, FIRST_USER_PHYS_TABLE_ID, "t1"),
        1,
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;

    // Load A reads its snapshot and parks before publishing.
    let mut load_a = pin!(engine.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()));
    assert!(poll_once(load_a.as_mut()).await.is_pending());

    // A newer DDL commits and load B publishes a snapshot that contains it.
    engine
      .probe()
      .kv
      .register_table_with_ext(
        &table_meta(org_id, db_id, 5, FIRST_USER_PHYS_TABLE_ID + 1, "t2"),
        1,
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      engine
        .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "t2")
        .is_some()
    );

    // The older snapshot must be discarded instead of rolling the view back.
    poll_ready(load_a.as_mut())
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "t2")
        .is_some(),
      "an older concurrent snapshot must not overwrite the newer published view"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "t1")
        .is_some()
    );
    Ok(())
  }))
}

#[test]
fn drop_database_sql_removes_rows_and_evicts_the_scope() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, db, role) = engine
      .seed("drop_sql", "postgres", "admin", TimeoutCeiling::default())
      .await
      .map_err(|err| err.to_string())?;
    let org_id = OrgId::new(org.tenant_id);
    let auth = session_identity(&org, &db, &role);
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_all(&mut sess, "CREATE DATABASE scratch").await?;
    let scratch_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), "scratch"));
    assert!(
      engine
        .probe()
        .kv
        .get_database(org_id, scratch_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .is_some()
    );
    exec_all(&mut sess, "DROP DATABASE scratch").await?;
    assert!(
      engine
        .probe()
        .kv
        .get_database(org_id, scratch_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .is_none(),
      "the descriptor must be gone after DROP DATABASE"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database_meta(org_id, scratch_id)
        .is_none(),
      "the dropped scope must be evicted locally"
    );
    Ok(())
  }))
}

#[test]
fn failed_rollback_keeps_the_existence_fence() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, db, role) = engine
      .seed(
        "rollback_fence",
        "postgres",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let org_id = OrgId::new(org.tenant_id);
    let auth = session_identity(&org, &db, &role);
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_all(
      &mut sess,
      "CREATE ROLE rollback_owner LOGIN; CREATE TABLE tpl_t (id int PRIMARY KEY);",
    )
    .await?;

    let name = "rollback_db";
    let db_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), name));
    let stale_ts = engine
      .probe()
      .tso
      .tso()
      .await
      .map_err(|err| err.to_string())?;
    // A foreign owner holds live locks on the org row, the destination table
    // name row and the new database's schema-version row. The template clone
    // hits the table name lock and fails, and the rollback deletion also hits
    // the schema-version lock, so the descriptor row survives.
    let lock_key_li = [
      meta_name_key(
        org_id.get(),
        db_id.get(),
        1,
        CatalogNameKind::Table,
        "tpl_t",
      ),
      schema_ver_key(org_id.get(), db_id.get()),
    ];
    let mut lock_txn = engine
      .kv_backend()
      .begin(None)
      .await
      .map_err(|err| err.to_string())?;
    let lock_ref_li: Vec<&[u8]> = lock_key_li.iter().map(Vec::as_slice).collect();
    lock_txn
      .lock_keys(
        &lock_ref_li,
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .map_err(|err| err.to_string())?;

    let out = exec_all(
      &mut sess,
      "CREATE DATABASE rollback_db OWNER rollback_owner TEMPLATE postgres",
    )
    .await;
    let _ = lock_txn.rollback().await;
    assert!(
      out.is_err(),
      "the foreign schema-version lock must fail the template clone"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_database(org_id, db_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .is_some(),
      "the descriptor row must survive the failed rollback deletion"
    );

    // A delayed drop at a timestamp older than the creation must stay causally
    // stale. It would advance the scope epoch if the failed rollback had zeroed
    // `exist_ts`.
    let epoch = engine.db_epoch(org_id, db_id);
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      Tso::new(stale_ts),
    ));
    assert_eq!(
      engine.db_epoch(org_id, db_id),
      epoch,
      "a stale drop must not evict the database whose failed rollback kept its existence fence"
    );
    Ok(())
  }))
}

#[test]
fn template_clone_failure_cleans_install_and_allocates_new_generation() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, db, role) = engine
      .seed(
        "tpl_fail_clean",
        "postgres",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let org_id = OrgId::new(org.tenant_id);
    let auth = session_identity(&org, &db, &role);
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_all(
      &mut sess,
      "CREATE ROLE tpl_fail_owner LOGIN;
       CREATE TABLE tpl_fail_t (id bigint PRIMARY KEY);",
    )
    .await?;

    let name = "tpl_fail_dst";
    let db_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), name));
    let key = meta_name_key(
      org_id.get(),
      db_id.get(),
      1,
      CatalogNameKind::Table,
      "tpl_fail_t",
    );
    let mut lock_txn = engine
      .kv_backend()
      .begin(None)
      .await
      .map_err(|err| err.to_string())?;
    lock_txn
      .lock_keys(
        &[key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .map_err(|err| err.to_string())?;
    let out = exec_all(&mut sess, "CREATE DATABASE tpl_fail_dst TEMPLATE postgres").await;
    let _ = lock_txn.rollback().await;
    assert!(out.is_err(), "the locked schema name must fail the clone");
    assert!(
      engine
        .probe()
        .kv
        .get_database_by_name(org_id, name, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .is_none(),
      "failed template clone must remove the incomplete database"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(org_id, db_id, "public")
        .is_none(),
      "failed template clone must evict the local partial scope"
    );
    exec_all(&mut sess, "CREATE DATABASE tpl_fail_dst").await?;
    let recreated = engine
      .probe()
      .kv
      .get_database_by_name(org_id, name, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?
      .ok_or("retried database missing")?;
    assert_ne!(
      recreated.db_id, db_id,
      "a retried installation must not reuse the failed generation id"
    );
    Ok(())
  }))
}

#[test]
fn uncommitted_node_lease_does_not_fake_liveness() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    engine
      .publish_node_lease(TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    let node_id = engine.node_id.get();
    assert!(
      engine
        .probe()
        .cluster_view
        .borrow()
        .node_lease_li
        .iter()
        .any(|lease| lease.node_id.get() == node_id),
      "a committed heartbeat must be visible in the cluster view"
    );

    // Another incarnation took over this node id while this core was paused.
    let ts = engine
      .probe()
      .tso
      .tso()
      .await
      .map_err(|err| err.to_string())?;
    let stolen = NodeLease {
      node_id: NodeId::new(node_id).ok_or("zero node id")?,
      owner_id: LeaseOwnerId::new([0x5A; 16]),
      expire_ts_ms: tso_physical_ms(ts).saturating_add(60_000),
      applied_control_ts: 0,
      oldest_active_start_ts: 0,
    };
    engine
      .probe()
      .kv
      .put_raw(
        &node_lease_key(node_id),
        &stolen.encode(),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;

    engine
      .publish_node_lease(TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    let probe_fence = SchemaFence {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(1),
      version: 1,
    };
    engine.record_schema_fence_verified(&probe_fence, Instant::now());
    assert!(
      !engine.is_schema_fence_fresh(&probe_fence, Instant::now()),
      "a heartbeat that was not committed must not keep the local proof alive"
    );
    assert!(
      engine
        .probe()
        .cluster_view
        .borrow()
        .node_lease_li
        .iter()
        .all(|lease| lease.node_id.get() != node_id),
      "the cluster view must drop this node's stale observation"
    );
    Ok(())
  }))
}

#[test]
fn rv45_07_database_ext_write_failure_surfaces_from_create_and_rename() -> TestResult {
  use anydb_mock_kv::spi::MockKvCluster;
  use anydb_pg_engine::EngineCtx;
  use anydb_spi_kv::KvErr;

  use crate::probe_store::{ProbeFault, ProbeStore};

  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let pg_codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;
    let sys_codec = cluster
      .register_keyspace("anydb_sys")
      .map_err(|err| err.to_string())?;
    let (pg_client, _pg_metric) = ProbeStore::new(cluster.scoped(pg_codec.clone()));
    let (sys_client, sys_metric) = ProbeStore::new(cluster.scoped(sys_codec.clone()));
    let engine = Rc::new(
      EngineCtx::from_backends_with_keyspace(pg_client, pg_codec, sys_client, sys_codec, &cfg)
        .map_err(|err| err.to_string())?,
    );
    let (org, db, role) = engine
      .seed(
        "rv45_org",
        "rv45_seed",
        "rv45_owner",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let org_id = OrgId::new(org.tenant_id);

    // 1. Failing `DatabaseExtRow` commit during `create_database_budget` must fail explicitly.
    sys_metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable(
      "ext create commit failed".into(),
    )));
    let create_err = engine
      .create_database_budget(org_id, "rv45_new", role.role_id, TimeoutBudget::empty())
      .await
      .expect_err("create_database_budget must surface DatabaseExtRow write failures");
    assert!(
      create_err.to_string().contains("ext create commit failed"),
      "unexpected create error: {create_err}"
    );

    // 2. Failing `DatabaseExtRow` commit during `rename_database_budget` must fail explicitly.
    sys_metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable(
      "ext rename commit failed".into(),
    )));
    let rename_err = engine
      .rename_database_budget(org_id, db.db_id, "rv45_renamed", TimeoutBudget::empty())
      .await
      .expect_err("rename_database_budget must surface DatabaseExtRow write failures");
    assert!(
      rename_err.to_string().contains("ext rename commit failed"),
      "unexpected rename error: {rename_err}"
    );
    Ok(())
  }))
}
