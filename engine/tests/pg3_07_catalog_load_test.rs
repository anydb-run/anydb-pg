//! PG3_07 regressions: O(T + P) policy attachment, bounded concurrent catalog
//! scans, zero empty begin+rollback in point loads, and concurrent cold reload.

use core::{cell::Cell, str::from_utf8};
use std::{error::Error, rc::Rc};

use anydb_base::{OrgId, TableId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  CatalogInvalidation, MetaKind, MetaObject, TableMeta, meta_object_key, obj_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup, engine::DEFAULT_SCHEMA_ID,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Default)]
struct ProbeStats {
  begin_cnt: Cell<u64>,
  rollback_cnt: Cell<u64>,
  batch_get_cnt: Cell<u64>,
  scan_cnt: Cell<u64>,
  in_flight_scans: Cell<usize>,
  max_in_flight_scans: Cell<usize>,
  yield_on_scan: Cell<bool>,
}

impl ProbeStats {
  fn reset(&self) {
    self.begin_cnt.set(0);
    self.rollback_cnt.set(0);
    self.batch_get_cnt.set(0);
    self.scan_cnt.set(0);
    self.in_flight_scans.set(0);
    self.max_in_flight_scans.set(0);
  }
}

struct InFlightScanGuard<'a>(&'a ProbeStats);

impl<'a> InFlightScanGuard<'a> {
  fn enter(stats: &'a ProbeStats) -> Self {
    stats.scan_cnt.set(stats.scan_cnt.get().saturating_add(1));
    let cur = stats.in_flight_scans.get().saturating_add(1);
    stats.in_flight_scans.set(cur);
    if cur > stats.max_in_flight_scans.get() {
      stats.max_in_flight_scans.set(cur);
    }
    Self(stats)
  }
}

impl Drop for InFlightScanGuard<'_> {
  fn drop(&mut self) {
    self
      .0
      .in_flight_scans
      .set(self.0.in_flight_scans.get().saturating_sub(1));
  }
}

#[derive(Clone)]
struct LoadProbeStore {
  inner: ScopedMemKvStore,
  stats: Rc<ProbeStats>,
}

impl LoadProbeStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      stats: Rc::new(ProbeStats::default()),
    }
  }
}

struct LoadProbeTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  stats: Rc<ProbeStats>,
}

impl KvTxn for LoadProbeTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .stats
      .batch_get_cnt
      .set(self.stats.batch_get_cnt.get().saturating_add(1));
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<anydb_spi_kv::KvPair>> {
    let _guard = InFlightScanGuard::enter(&self.stats);
    if self.stats.yield_on_scan.get() {
      hio::yield_now().await;
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let _guard = InFlightScanGuard::enter(&self.stats);
    if self.stats.yield_on_scan.get() {
      hio::yield_now().await;
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self
      .stats
      .rollback_cnt
      .set(self.stats.rollback_cnt.get().saturating_add(1));
    self.inner.rollback().await
  }
}

impl KvStore for LoadProbeStore {
  type Txn = LoadProbeTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .stats
      .batch_get_cnt
      .set(self.stats.batch_get_cnt.get().saturating_add(1));
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<anydb_spi_kv::KvPair>> {
    let _guard = InFlightScanGuard::enter(&self.stats);
    if self.stats.yield_on_scan.get() {
      hio::yield_now().await;
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let _guard = InFlightScanGuard::enter(&self.stats);
    if self.stats.yield_on_scan.get() {
      hio::yield_now().await;
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let n = self.stats.begin_cnt.get().saturating_add(1);
    self.stats.begin_cnt.set(n);
    let inner = self.inner.begin(deadline).await?;
    Ok(LoadProbeTxn {
      inner,
      stats: Rc::clone(&self.stats),
    })
  }
}

async fn exec_sql<B: KvStore + Clone + 'static>(
  sess: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn Error>> {
  let abort = AbortSource::new();
  let mut out = sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .into_iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .and_then(|raw| from_utf8(raw).ok())
              .map(str::to_owned)
          })
          .collect()
      })
      .collect(),
  )
}

fn open_probe_store(cfg: &AnyDbConfig) -> Result<LoadProbeStore, Box<dyn Error>> {
  let cluster = MockKvCluster::new();
  Ok(LoadProbeStore::new(cluster.scoped_by_name(&cfg.keyspace)?))
}

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct PolicyMetaWire(
  u64,
  String,
  Option<String>,
  Option<String>,
  bool,
  bool,
  u8,
  #[icode(default)] Vec<String>,
);

#[derive(Debug, icode::Encode, icode::Decode)]
enum RlsExprNodeWire {
  True,
  False,
  Pred(String, bool),
  And(Vec<u32>),
  Or(Vec<u32>),
  Not(u32),
}

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct RlsPolicyWire(
  u64,
  u64,
  u8,
  bool,
  Vec<u64>,
  Option<Vec<RlsExprNodeWire>>,
  Option<Vec<RlsExprNodeWire>>,
  #[icode(default)] bool,
);

fn patch_policy_payload(
  tpl: &[u8],
  tpl_tid: u64,
  tpl_oid: u64,
  new_tid: u64,
  new_oid: u64,
  new_name: &str,
) -> Result<Vec<u8>, Box<dyn Error>> {
  if new_name.len() != 7 {
    return Err("unexpected template policy name".into());
  }
  let (mut pm, mut rls): (PolicyMetaWire, RlsPolicyWire) =
    icode::decode(tpl).map_err(|err| format!("corrupt template policy payload: {err}"))?;
  if pm.0 != tpl_tid || pm.1 != "p_00000" || rls.0 != tpl_oid || rls.1 != tpl_tid {
    return Err("template policy header mismatch".into());
  }
  pm.0 = new_tid;
  pm.1 = new_name.to_owned();
  rls.0 = new_oid;
  rls.1 = new_tid;
  Ok(icode::encode(&(pm, rls)))
}

#[test]
fn pg3_07_cold_load_2000_tables_4000_policies_and_concurrent_scans() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let store = open_probe_store(&cfg)?;
    let engine = Rc::new(EngineCtx::from_backend(store.clone(), &cfg)?);
    let budget = TimeoutBudget::empty();
    let (org_meta, db_meta, role) = engine
      .seed("pg3_07_org", "pg3_07_db", "alice", TimeoutCeiling::default())
      .await?;
    let org = OrgId::new(org_meta.tenant_id);
    let db = db_meta.db_id;
    let auth = try_auth_lookup(org_meta, db_meta, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec_sql(
      &mut sess,
      "CREATE TABLE t_0000 (id int); CREATE POLICY p_00000 ON t_0000 FOR ALL TO PUBLIC;",
    )
    .await?;

    let tpl_tid = engine
      .probe()
      .kv
      .list_table_li(org, db, budget)
      .await?
      .into_iter()
      .find(|tbl| tbl.name.as_str() == "t_0000")
      .ok_or("missing template table t_0000")?
      .table_id;
    let tpl_raw = engine
      .probe()
      .kv
      .get_raw(
        &obj_key(org.get(), db.get(), DEFAULT_SCHEMA_ID.get(), tpl_tid.get()),
        budget,
      )
      .await?
      .ok_or("missing raw template table")?;
    let (tpl_meta, tpl_ext, tpl_epoch) = TableMeta::decode_with_ext_epoch(&tpl_raw)?;
    let tpl_pol_obj = engine
      .probe()
      .kv
      .list_meta_object_db_li(MetaKind::Policy, org, db, budget)
      .await?
      .into_iter()
      .find(|obj| obj.name.as_str() == "p_00000")
      .ok_or("missing template policy p_00000")?;

    let mut pairs = Vec::with_capacity(6_000);
    let base_tid = tpl_tid.get().saturating_add(10_000);
    let base_pid = tpl_pol_obj.object_id.saturating_add(10_000);
    for idx in 1..2_000_usize {
      let tid = base_tid + idx as u64;
      let mut meta = tpl_meta.clone();
      meta.table_id = TableId::new(tid);
      meta.pg_oid = tpl_meta.pg_oid.saturating_add(idx as u32);
      meta.name = format!("t_{idx:04}").into();
      let key = obj_key(org.get(), db.get(), DEFAULT_SCHEMA_ID.get(), tid);
      pairs.push((key, meta.encode_with_ext(tpl_epoch, &tpl_ext)?));
    }
    for tidx in 0..2_000_usize {
      let tid = if tidx == 0 {
        tpl_tid.get()
      } else {
        base_tid + tidx as u64
      };
      for slot in 0..2_usize {
        let pidx = tidx * 2 + slot;
        if pidx == 0 {
          continue;
        }
        let oid = base_pid + pidx as u64;
        let name = format!("p_{pidx:05}");
        let payload = patch_policy_payload(
          &tpl_pol_obj.payload,
          tpl_tid.get(),
          tpl_pol_obj.object_id,
          tid,
          oid,
          &name,
        )?;
        let obj = MetaObject {
          org_id: org,
          db_id: db,
          schema_id: DEFAULT_SCHEMA_ID,
          object_id: oid,
          name: name.into(),
          pg_oid: tpl_pol_obj.pg_oid.saturating_add(pidx as u32),
          version: 0,
          payload,
        };
        let key = meta_object_key(
          MetaKind::Policy.table_id(),
          org.get(),
          db.get(),
          DEFAULT_SCHEMA_ID.get(),
          oid,
        );
        pairs.push((key, obj.encode()?));
      }
    }
    for chunk in pairs.chunks(500) {
      engine.probe().kv.put_raw_li(chunk, budget).await?;
    }

    let cold_engine = Rc::new(EngineCtx::from_backend_with_wake(
      store.clone(),
      &cfg,
      9,
      engine.lock_wake(),
    )?);
    store.stats.reset();
    store.stats.yield_on_scan.set(true);
    let was_cold = cold_engine.ensure_db_loaded(org, db, budget).await?;
    store.stats.yield_on_scan.set(false);

    assert!(was_cold, "fresh engine context must execute cold load_database");
    assert!(
      store.stats.max_in_flight_scans.get() >= 4,
      "load_database must fan out independent scans concurrently, observed max_in_flight={}",
      store.stats.max_in_flight_scans.get()
    );

    let mut cold_sess = EmbedSqlSession::new(cold_engine, auth);
    let total_rows = exec_sql(&mut cold_sess, "SELECT count(*) FROM pg_policies").await?;
    assert_eq!(total_rows[0][0].as_deref(), Some("4000"));
    let spot_rows = exec_sql(
      &mut cold_sess,
      "SELECT tablename, count(*) FROM pg_policies WHERE tablename IN ('t_0000', 't_0999', 't_1999') GROUP BY tablename ORDER BY tablename",
    )
    .await?;
    assert_eq!(
      spot_rows,
      vec![
        vec![Some("t_0000".to_owned()), Some("2".to_owned())],
        vec![Some("t_0999".to_owned()), Some("2".to_owned())],
        vec![Some("t_1999".to_owned()), Some("2".to_owned())],
      ]
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn pg3_07_incremental_schema_and_table_point_load_avoid_empty_rollback() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let store = open_probe_store(&cfg)?;
    let engine = Rc::new(EngineCtx::from_backend(store.clone(), &cfg)?);
    let budget = TimeoutBudget::empty();
    let (org_meta, db_meta, role) = engine
      .seed(
        "pg3_07_inc_org",
        "pg3_07_inc_db",
        "bob",
        TimeoutCeiling::default(),
      )
      .await?;
    let org = OrgId::new(org_meta.tenant_id);
    let db = db_meta.db_id;
    let auth = try_auth_lookup(org_meta, db_meta, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_sql(
      &mut sess,
      "CREATE TABLE t_pt (id int); CREATE VIEW v_pt AS SELECT id FROM t_pt;",
    )
    .await?;
    let tid = engine
      .probe()
      .kv
      .list_table_li(org, db, budget)
      .await?
      .into_iter()
      .find(|tbl| tbl.name.as_str() == "t_pt")
      .ok_or("missing table t_pt")?
      .table_id
      .get();

    // Queue both a table point refresh and a schema point refresh while the
    // database stays resident so ensure_db_loaded runs load_table_point_li +
    // load_schema_point via apply_incremental_refresh.
    engine.apply_invalidation(CatalogInvalidation::Table {
      org_id: org.get(),
      db_id: db.get(),
      schema_id: DEFAULT_SCHEMA_ID.get(),
      table_id: tid,
      new_epoch: 1,
    });
    engine.apply_invalidation(CatalogInvalidation::schema(
      org.get(),
      db.get(),
      DEFAULT_SCHEMA_ID.get(),
    ));

    store.stats.reset();
    store.stats.yield_on_scan.set(true);
    let refreshed = engine.ensure_db_loaded(org, db, budget).await?;
    store.stats.yield_on_scan.set(false);

    assert!(refreshed);
    assert_eq!(
      store.stats.rollback_cnt.get(),
      0,
      "load_table_point_li and load_schema_point must not open and rollback empty transactions"
    );
    assert!(
      store.stats.begin_cnt.get() <= 1,
      "only multi-kind schema snapshot may open one reused read txn, observed begin_cnt={}",
      store.stats.begin_cnt.get()
    );
    assert!(
      store.stats.batch_get_cnt.get() >= 1,
      "load_table_point_li must issue direct batch_get"
    );
    assert!(
      store.stats.max_in_flight_scans.get() >= 4,
      "load_schema_point must fan out schema scans concurrently, observed max_in_flight={}",
      store.stats.max_in_flight_scans.get()
    );
    let view_rows = exec_sql(&mut sess, "SELECT count(*) FROM v_pt").await?;
    assert_eq!(view_rows[0][0].as_deref(), Some("0"));
    Ok::<(), Box<dyn Error>>(())
  }))
}
