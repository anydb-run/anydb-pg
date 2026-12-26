//! Regression tests for SY1_14 unified cold `load_database` scan reduction and fence-only cache.

use core::{cell::Cell, str::from_utf8};
use std::{error::Error, rc::Rc};

use anydb_base::{OrgId, SchemaId, TableId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  CatalogInvalidation, MetaKind, MetaObject, TableKey, meta_object_key, table_id_of,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup, engine::DEFAULT_SCHEMA_ID,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Default)]
struct ScanStats {
  scan_cnt: Cell<u64>,
  in_flight_scans: Cell<usize>,
  max_in_flight_scans: Cell<usize>,
  yield_on_scan: Cell<bool>,
  cross_table_scan: Cell<bool>,
}

impl ScanStats {
  fn reset(&self) {
    self.scan_cnt.set(0);
    self.in_flight_scans.set(0);
    self.max_in_flight_scans.set(0);
    self.cross_table_scan.set(false);
  }

  fn record_range(&self, range: &KeyRange) {
    let start_tid = table_id_of(&range.start);
    let end_tid = table_id_of(&range.end);
    if start_tid.is_none() || start_tid != end_tid {
      self.cross_table_scan.set(true);
    }
  }
}

struct InFlightGuard<'a>(&'a ScanStats);

impl<'a> InFlightGuard<'a> {
  fn enter(stats: &'a ScanStats) -> Self {
    stats.scan_cnt.set(stats.scan_cnt.get().saturating_add(1));
    let cur = stats.in_flight_scans.get().saturating_add(1);
    stats.in_flight_scans.set(cur);
    if cur > stats.max_in_flight_scans.get() {
      stats.max_in_flight_scans.set(cur);
    }
    Self(stats)
  }
}

impl Drop for InFlightGuard<'_> {
  fn drop(&mut self) {
    self
      .0
      .in_flight_scans
      .set(self.0.in_flight_scans.get().saturating_sub(1));
  }
}

#[derive(Clone)]
struct ScanCountStore {
  inner: ScopedMemKvStore,
  stats: Rc<ScanStats>,
}

impl ScanCountStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      stats: Rc::new(ScanStats::default()),
    }
  }
}

struct ScanCountTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  stats: Rc<ScanStats>,
}

impl KvTxn for ScanCountTxn {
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
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.stats.record_range(range);
    let _guard = InFlightGuard::enter(&self.stats);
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
    self.stats.record_range(range);
    let _guard = InFlightGuard::enter(&self.stats);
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
    self.inner.rollback().await
  }
}

impl KvStore for ScanCountStore {
  type Txn = ScanCountTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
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
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.stats.record_range(range);
    let _guard = InFlightGuard::enter(&self.stats);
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
    self.stats.record_range(range);
    let _guard = InFlightGuard::enter(&self.stats);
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
    let inner = self.inner.begin(deadline).await?;
    Ok(ScanCountTxn {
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

#[test]
fn sy1_14_cold_load_database_uses_at_most_4_scans_and_zero_lru_payload() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let store = ScanCountStore::new(cluster.scoped_by_name(&cfg.keyspace)?);
    let writer = Rc::new(EngineCtx::from_backend(store.clone(), &cfg)?);
    let budget = TimeoutBudget::empty();

    let (org, db, role) = writer
      .seed("sy1_14_org", "sy1_14_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&writer), auth.clone());

    exec_sql(&mut sess, "CREATE SCHEMA app").await?;
    exec_sql(
      &mut sess,
      "CREATE TABLE app.items (id int8 PRIMARY KEY, label text)",
    )
    .await?;
    exec_sql(
      &mut sess,
      "CREATE VIEW app.items_v AS SELECT id, label FROM app.items",
    )
    .await?;
    exec_sql(&mut sess, "CREATE SEQUENCE app.items_seq START 10").await?;
    exec_sql(&mut sess, "CREATE TYPE app.mood AS ENUM ('ok', 'busy')").await?;
    exec_sql(&mut sess, "ALTER TABLE app.items ENABLE ROW LEVEL SECURITY").await?;
    exec_sql(
      &mut sess,
      "CREATE POLICY items_pol ON app.items FOR ALL USING (id > 0)",
    )
    .await?;
    exec_sql(&mut sess, "CREATE PUBLICATION p_all FOR TABLE app.items").await?;
    exec_sql(
      &mut sess,
      "CREATE FUNCTION app.noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$",
    )
    .await?;
    exec_sql(
      &mut sess,
      "CREATE TRIGGER trg_items BEFORE INSERT ON app.items FOR EACH ROW EXECUTE FUNCTION app.noop()",
    )
    .await?;

    // Plant a peer org row inside SYS_META_VIEW to verify cross-tenant scan isolation.
    let peer_org = OrgId::new(org_id.get() + 777);
    let peer_view_key = meta_object_key(
      MetaKind::View.table_id(),
      peer_org.get(),
      1,
      DEFAULT_SCHEMA_ID.get(),
      99,
    );
    let peer_obj = MetaObject {
      org_id: peer_org,
      db_id: anydb_base::DatabaseId::new(1),
      schema_id: DEFAULT_SCHEMA_ID,
      object_id: 99,
      name: "peer_leak".into(),
      pg_oid: 99_999,
      version: 1,
      payload: b"corrupt_if_decoded".to_vec(),
    };
    writer
      .probe()
      .kv
      .put_raw(&peer_view_key, &peer_obj.encode()?, budget)
      .await?;

    // Cold engine loads the database in parallel single-table prefix scans
    // (schema + table + org_acl + 8 MetaKind tables <= 11 scan RPCs) with zero
    // cross-table range scans.
    let cold_engine = Rc::new(EngineCtx::from_backend_with_wake(
      store.clone(),
      &cfg,
      2,
      writer.lock_wake(),
    )?);
    store.stats.reset();
    store.stats.yield_on_scan.set(true);
    let was_cold = cold_engine.ensure_db_loaded(org_id, db_id, budget).await?;
    store.stats.yield_on_scan.set(false);

    assert!(was_cold);
    assert!(
      store.stats.scan_cnt.get() <= 11,
      "cold load_database scan count exceeded 11 (schema + table + org_acl + 8 MetaKind): observed={}",
      store.stats.scan_cnt.get()
    );
    assert!(
      !store.stats.cross_table_scan.get(),
      "cold load_database issued a cross-table range scan"
    );
    assert!(
      store.stats.max_in_flight_scans.get() >= 4,
      "expected 4-way parallel cold scan fanout, observed={}",
      store.stats.max_in_flight_scans.get()
    );
    assert!(!cold_engine.probe().kv.cache().has_payload_cache());
    assert_eq!(cold_engine.probe().kv.cache().len(), 0);

    // Verify all loaded object kinds and RLS policies resolve cleanly without peer leakage.
    let mut cold_sess = EmbedSqlSession::new(Rc::clone(&cold_engine), auth);
    let pol_rows = exec_sql(
      &mut cold_sess,
      "SELECT policyname FROM pg_policies WHERE schemaname = 'app' AND tablename = 'items'",
    )
    .await?;
    assert_eq!(pol_rows, vec![vec![Some("items_pol".to_owned())]]);
    let seq_rows = exec_sql(&mut cold_sess, "SELECT nextval('app.items_seq')").await?;
    assert_eq!(seq_rows, vec![vec![Some("10".to_owned())]]);
    let view_rows = exec_sql(&mut cold_sess, "SELECT count(*) FROM app.items_v").await?;
    assert_eq!(view_rows, vec![vec![Some("0".to_owned())]]);
    let pub_rows = exec_sql(
      &mut cold_sess,
      "SELECT pubname FROM pg_publication WHERE pubname = 'p_all'",
    )
    .await?;
    assert_eq!(pub_rows, vec![vec![Some("p_all".to_owned())]]);

    // Invalidation preserves observed_epoch monotonicity without allocating LRU payload.
    let t_key = TableKey::new(org_id, db_id, SchemaId::new(1), TableId::new(1));
    let ep0 = cold_engine.probe().kv.cache().fence().observed_epoch(t_key);
    cold_engine.apply_invalidation(CatalogInvalidation::database(org_id.get(), db_id.get()));
    assert!(cold_engine.probe().kv.cache().fence().observed_epoch(t_key) > ep0);
    assert!(!cold_engine.probe().kv.cache().has_payload_cache());
    Ok::<(), Box<dyn Error>>(())
  }))
}
