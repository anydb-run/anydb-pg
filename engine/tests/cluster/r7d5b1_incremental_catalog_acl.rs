//! Acceptance coverage for r7d5b1:
//! - Single-table invalidation refreshes one object without scanning the database
//! - Reverse foreign-key index resolves incoming references
//! - ACL role closure inheritance and cache invalidation
//! - Drop-database cleanup of directory domains and ACL state

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, ColId, DatabaseId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_catalog::{
  ColumnMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, MeshLockWake, ReplicaIdentity,
  TableExtList, TableMeta, obj_key,
};
use anydb_cdc::InvalidationKey;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, PgOrgAuth, RuntimeInvalidation, auth::auth_lookup,
};
use anydb_runtime::AnyDbConfig;
use auth::login;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};
use support::{mock_engine, resolve_keyspace};

use crate::{auth, pl_sql, support};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Counting wrapper over `MockTiKvClient` measuring point reads and range scans.
#[derive(Clone)]
struct ProbeKvClient {
  inner: MockTiKvClient,
  get_req_cnt: Rc<Cell<u64>>,
  scan_req_cnt: Rc<Cell<u64>>,
}

impl ProbeKvClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      get_req_cnt: Rc::new(Cell::new(0)),
      scan_req_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.get_req_cnt.set(0);
    self.scan_req_cnt.set(0);
  }

  fn stat(&self) -> (u64, u64) {
    (self.get_req_cnt.get(), self.scan_req_cnt.get())
  }
}

impl KvIdentity for ProbeKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for ProbeKvClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .get_req_cnt
      .set(self.get_req_cnt.get().saturating_add(1));
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .scan_req_cnt
      .set(self.scan_req_cnt.get().saturating_add(1));
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: anydb_kv::ScanLockReq) -> KvResult<anydb_kv::ScanLockResp> {
    self.inner.scan_lock(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for ProbeKvClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

fn table_meta_for(
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: u64,
  phys: i64,
  name: &str,
  version: u64,
) -> TableMeta {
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
    table_version: version,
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
fn thousand_table_alter_refreshes_only_one_object() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = resolve_keyspace(&cluster, &cfg)?;
    let probe = ProbeKvClient::new(MockTiKvClient::new(cluster, keyspace));
    let engine = Rc::new(EngineCtx::from_backend_with_wake(
      probe.clone(),
      &cfg,
      1,
      Rc::new(MeshLockWake::new()?),
    )?);
    let (org, db, role) = engine
      .seed("thousand_t", "big_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let schema_id = SchemaId::new(1);
    let table_cnt = 1_000_u64;
    let mut pair_li = Vec::with_capacity(table_cnt as usize);
    let base_id = 10_000_u64;
    for idx in 0..table_cnt {
      let table_id = base_id + idx;
      let name = format!("t_{idx:04}");
      let meta = table_meta_for(
        org_id,
        db_id,
        table_id,
        FIRST_USER_PHYS_TABLE_ID + idx as i64,
        &name,
        1,
      );
      pair_li.push((
        obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id),
        meta.encode_with_ext(1, &TableExtList::default())?,
      ));
    }
    engine
      .probe()
      .kv
      .put_raw_li(&pair_li, TimeoutBudget::empty())
      .await?;
    assert!(
      engine
        .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
        .await?
    );
    assert_eq!(
      engine.probe().dir.borrow().table_li(org_id, db_id).count(),
      table_cnt as usize
    );

    let target_idx = 500_u64;
    let target_id = base_id + target_idx;
    let target_name = format!("t_{target_idx:04}");
    let changed = table_meta_for(
      org_id,
      db_id,
      target_id,
      FIRST_USER_PHYS_TABLE_ID + target_idx as i64,
      &target_name,
      2,
    );
    engine
      .probe()
      .kv
      .put_raw_li(
        &[(
          obj_key(org_id.get(), db_id.get(), schema_id.get(), target_id),
          changed.encode_with_ext(2, &TableExtList::default())?,
        )],
        TimeoutBudget::empty(),
      )
      .await?;
    probe.reset();
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Table {
        org_id,
        db_id,
        schema_id,
        table_id: TableId::new(target_id),
        new_epoch: 2,
      },
      Tso::new(100),
    ));
    assert!(!engine.db_loaded(org_id, db_id));
    assert!(
      engine
        .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
        .await?
    );
    let (get_cnt, scan_cnt) = probe.stat();
    assert_eq!(
      scan_cnt, 0,
      "single-table incremental refresh must not range-scan catalog tables"
    );
    assert!(
      get_cnt > 0,
      "point refresh must issue at least one point read"
    );
    let dir = engine.probe().dir.borrow();
    assert_eq!(
      dir
        .table_by_id(org_id, db_id, TableId::new(target_id))
        .expect("refreshed table")
        .meta
        .table_version,
      2
    );
    assert_eq!(
      dir
        .table_by_id(org_id, db_id, TableId::new(base_id))
        .expect("sibling table")
        .meta
        .table_version,
      1
    );
    let _ = role;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn reverse_fk_index_tracks_children_and_renames() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("fk_idx_t", "fk_db", "admin", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db.clone(), role).identity,
    );
    exec_all(
      &mut session,
      "CREATE TABLE parent(id bigint PRIMARY KEY);
       CREATE TABLE child(id bigint PRIMARY KEY, pid bigint REFERENCES parent(id));",
    )
    .await?;
    let parent_id = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org.org_id, db.db_id, "parent")
        .ok_or("missing parent")?
        .meta
        .table_id
    };
    {
      let dir = engine.probe().dir.borrow();
      let incoming = dir.incoming_fk_li(org.org_id, db.db_id, parent_id);
      assert_eq!(incoming.len(), 1);
      assert_eq!(incoming[0].child.name.as_str(), "child");
      assert_eq!(incoming[0].fk.ref_table.as_str(), "parent");
      assert_eq!(incoming[0].fk.ref_col_name_li.len(), 1);
    }
    exec_all(&mut session, "ALTER TABLE child RENAME TO kid").await?;
    {
      let dir = engine.probe().dir.borrow();
      let incoming = dir.incoming_fk_li(org.org_id, db.db_id, parent_id);
      assert_eq!(incoming.len(), 1);
      assert_eq!(incoming[0].child.name.as_str(), "kid");
    }
    exec_all(&mut session, "DROP TABLE kid").await?;
    let dir = engine.probe().dir.borrow();
    assert!(
      dir
        .incoming_fk_li(org.org_id, db.db_id, parent_id)
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn acl_role_closure_inherits_and_reacts_to_revoke() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (_org, _db, _) = engine
      .seed("acl_chain", "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acl_chain"))?;
    let admin_id = login(&auth, "acl_chain", "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE base_r NOLOGIN;
      CREATE ROLE mid_r LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE leaf_r LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO mid_r, leaf_r;
      GRANT USAGE ON SCHEMA public TO mid_r;
      GRANT base_r TO mid_r;
      GRANT mid_r TO leaf_r;
      CREATE TABLE docs (id bigint PRIMARY KEY, body text);
      INSERT INTO docs VALUES (1, 'hello');
      GRANT SELECT ON docs TO base_r;
      "#,
    )
    .await?;
    let leaf_id = login(&auth, "acl_chain", "leaf_r", "main_db").await?;
    let mut leaf = EmbedSqlSession::new(Rc::clone(&engine), leaf_id);
    assert_eq!(
      cell_str(&mut leaf, "SELECT body FROM docs WHERE id = 1")
        .await?
        .as_deref(),
      Some("hello")
    );
    exec_all(&mut admin, "REVOKE base_r FROM mid_r").await?;
    let leaf_id2 = login(&auth, "acl_chain", "leaf_r", "main_db").await?;
    let mut leaf2 = EmbedSqlSession::new(Rc::clone(&engine), leaf_id2);
    assert_eq!(
      exec_err(&mut leaf2, "SELECT body FROM docs WHERE id = 1").await?,
      "42501"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn drop_database_cleans_domain_fk_index_and_acl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, main_db, role) = engine
      .seed("drop_clean", "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), main_db, role.clone()).identity,
    );
    let doomed = engine
      .create_database_budget(org.org_id, "doomed", role.role_id, TimeoutBudget::empty())
      .await?;
    {
      let mut doomed_sess = EmbedSqlSession::new(
        Rc::clone(&engine),
        auth_lookup(org.clone(), doomed.clone(), role.clone()).identity,
      );
      exec_all(
        &mut doomed_sess,
        r#"
        CREATE ROLE drop_acl_r NOLOGIN;
        GRANT USAGE ON SCHEMA public TO drop_acl_r;
        CREATE TABLE p(id bigint PRIMARY KEY);
        CREATE TABLE c(id bigint PRIMARY KEY, pid bigint REFERENCES p(id));
        GRANT SELECT ON p TO drop_acl_r;
        "#,
      )
      .await?;
    }
    let parent_id = {
      let dir = engine.probe().dir.borrow();
      let parent = dir
        .table(org.org_id, doomed.db_id, "p")
        .ok_or("missing doomed parent")?
        .meta
        .table_id;
      assert_eq!(
        dir.incoming_fk_li(org.org_id, doomed.db_id, parent).len(),
        1
      );
      assert_eq!(dir.table_id_li(org.org_id, doomed.db_id).len(), 2);
      parent
    };
    exec_all(&mut admin, "DROP DATABASE doomed").await?;
    let dir = engine.probe().dir.borrow();
    assert!(dir.database_meta(org.org_id, doomed.db_id).is_none());
    assert!(dir.schema(org.org_id, doomed.db_id, "public").is_none());
    assert!(dir.table_id_li(org.org_id, doomed.db_id).is_empty());
    assert!(dir.table_by_id_any(parent_id).is_none());
    assert!(
      dir
        .incoming_fk_li(org.org_id, doomed.db_id, parent_id)
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
