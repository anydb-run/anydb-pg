//! `r31p07`: concurrent same-core DML must stage HNSW markers while a flush
//! holds the per-index lock across an await.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::hnsw_intent_db_prefix;
use anydb_index::{Handle, KvHnswIndex, VectorMetric};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::{MockRuntime, spawn_local, yield_now};
use hio_sync::Notify;
use hlc_clock::HlcTs;
use hnsw::{run_sql, scalar_text};
use mapping::index_spec;
use ordkey::prefix_end;
use worker::on_worker;

use crate::{hnsw, mapping, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Gates one asynchronous marker read inside the post-commit HNSW flush.
struct FlushGate {
  armed: Cell<bool>,
  entered: Cell<bool>,
  release: Notify,
  prefix: RefCell<Vec<u8>>,
}

impl FlushGate {
  /// Creates an unarmed gate.
  fn new() -> Self {
    Self {
      armed: Cell::new(false),
      entered: Cell::new(false),
      release: Notify::new(),
      prefix: RefCell::new(Vec::new()),
    }
  }
}

/// Forwarding store that pauses one marker read without blocking the core.
#[derive(Clone)]
struct GateKv {
  inner: ScopedMemKvStore,
  gate: Rc<FlushGate>,
}

impl GateKv {
  async fn maybe_pause(&self, key_li: &[&[u8]]) {
    let prefix = self.gate.prefix.borrow().clone();
    if self.gate.armed.get()
      && !prefix.is_empty()
      && key_li.iter().any(|key| key.starts_with(&prefix))
    {
      self.gate.armed.set(false);
      self.gate.entered.set(true);
      self.gate.release.notified().await;
    }
  }
}

struct GateTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  kv: GateKv,
}

impl KvTxn for GateTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.kv.maybe_pause(&[key]).await;
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.kv.maybe_pause(key_li).await;
    self.inner.batch_get(key_li, deadline).await
  }

  fn scan(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.inner.scan(range, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, out, deadline)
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

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fence_li, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for GateKv {
  type Txn = GateTxn;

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
    self.maybe_pause(&[key]).await;
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.maybe_pause(&[key]).await;
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.maybe_pause(key_li).await;
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.inner.scan(range, read_ts, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, read_ts, out, deadline)
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(GateTxn {
      inner: self.inner.begin(deadline).await?,
      kv: self.clone(),
    })
  }
}

/// Logical marker keys currently stored in the store.
async fn marker_keys(
  store: &ScopedMemKvStore,
  prefix: &[u8],
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let end = prefix_end(prefix).ok_or("marker prefix has no successor")?;
  Ok(
    store
      .scan(&KeyRange::forward(prefix, end, 1_000), None, None)
      .await?
      .into_iter()
      .map(|pair| pair.key)
      .collect(),
  )
}

#[test]
fn concurrent_insert_stages_marker_while_flush_holds_index_lock() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let cfg = AnyDbConfig::default().validate()?;
      let cluster = MockKvCluster::new();
      let codec = support::resolve_keyspace(&cluster, cfg.as_inner())?;
      let raw_store = cluster.scoped(codec.clone());
      let gate = Rc::new(FlushGate::new());
      let backend = GateKv {
        inner: raw_store.clone(),
        gate: Rc::clone(&gate),
      };
      let engine = EngineCtx::from_backend_with_keyspace(backend, codec, cfg.as_inner())?;
      let engine = Rc::new(engine);
      let (org, database, role) = engine
        .seed(
          "r31p07",
          "r31p07_db",
          "r31p07_user",
          TimeoutCeiling::default(),
        )
        .await
        .map_err(|err| err.to_string())?;
      let org_id = OrgId::new(org.tenant_id);
      let db_id = database.db_id;
      let auth = try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      run_sql(&mut setup, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut setup,
        "CREATE TABLE t (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut setup,
        "CREATE INDEX t_hnsw ON t USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut setup, "t", "t_hnsw", "i").await?;
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "t")
        .ok_or("table t is not resident")?
        .meta
        .table_id
        .get();
      let intent_prefix = hnsw_intent_db_prefix(org_id.get(), db_id.get());
      gate.prefix.replace(intent_prefix.clone());
      gate.armed.set(true);

      let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth);
      let insert_a =
        spawn_local(
          async move { run_sql(&mut session_a, "INSERT INTO t VALUES (1, '[1,0,0]')").await },
        );
      let mut reached = false;
      for _ in 0..2_000 {
        if gate.entered.get() {
          reached = true;
          break;
        }
        yield_now().await;
      }
      assert!(reached, "flush did not reach its marker read");

      let insert_b =
        spawn_local(
          async move { run_sql(&mut session_b, "INSERT INTO t VALUES (2, '[0,1,0]')").await },
        );
      let marker_b = anydb_catalog::hnsw_intent_key(
        org_id.get(),
        db_id.get(),
        table_id,
        spec.index_id.get(),
        0,
        &Handle::Int(2).encode_handle(),
      );
      let mut staged_while_paused = false;
      for _ in 0..2_000 {
        if marker_keys(&raw_store, &intent_prefix)
          .await?
          .contains(&marker_b)
        {
          staged_while_paused = true;
          break;
        }
        yield_now().await;
      }
      assert!(
        staged_while_paused,
        "concurrent DML skipped the HNSW marker while flush held the index lock"
      );

      gate.release.notify_one();
      insert_a.await??;
      insert_b.await??;
      assert!(
        marker_keys(&raw_store, &intent_prefix).await?.is_empty(),
        "both flush waiters must retire their markers"
      );
      assert_eq!(
        scalar_text(&mut setup, "SELECT count(*) FROM t").await?,
        "2"
      );
      let probe = KvHnswIndex::new(engine.kv_backend(), spec, VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;
      let budget = TimeoutBudget::empty();
      for id in [1_i64, 2_i64] {
        assert!(
          probe
            .node_of_handle(&Handle::Int(id), budget)
            .await
            .map_err(|err| err.to_string())?
            .is_some(),
          "HNSW row {id} must be bound after both flushes complete"
        );
      }
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
