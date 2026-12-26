//! Regression tests for R3L9_03:
//! - Strict FIFO ordered `TenantPlane::apply_cdc` execution across delayed batches
//! - Failure visibility (CDC gap + feed error propagation instead of silent `let _ =`)
//! - Fail-closed handling of corrupt `PrincipalRow` CDC events and `O(U)` revoke dedup

use core::{
  cell::{Cell, RefCell},
  error,
  future::Future,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::{CdcChange, CdcChangeBatch, InvalidationKey, PipelineCfg, WatchPayload};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, CreateRoleSpec, EmbedSqlSession, EngineCtx,
  Error as AnydbError,
  auth::try_auth_lookup,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey, TenantRow, TenantRowKey};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelRow};
use anydb_spi_tenant::{CapMask, sys_table_id};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceCodec, KeyspaceSlot, TenantId};
use anydb_tenant::TenantPlane;
use hio::{Runtime, yield_now};
use hio_sync::{AbortSource, Notify};
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[path = "r3l9_03_cdc_order/ur3_11.rs"]
mod ur3_11;

thread_local! {
  static BATCH_QUEUE: RefCell<VecDeque<CdcChangeBatch>> = const { RefCell::new(VecDeque::new()) };
}

struct BurstFeed;

impl CdcFeedSpi for BurstFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(BATCH_QUEUE.with(|queue| queue.borrow_mut().pop_front()))
  }

  fn abort(&mut self) {}
}

impl<B: KvStore + Clone + 'static> CdcOpen<B> for BurstFeed {
  fn open(
    _store: &B,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> anydb_pg_engine::Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

#[derive(Clone, Default)]
struct TenantReadCtrl {
  pause_next: Rc<Cell<bool>>,
  fail_next: Rc<Cell<bool>>,
  hit_notify: Rc<Notify>,
  resume_notify: Rc<Notify>,
  read_seq: Rc<RefCell<Vec<usize>>>,
}

fn is_tenant_row_key(key: &[u8]) -> bool {
  key.len() >= 19
    && key[0] == b's'
    && key[1] == 8
    && key[10..18] == sys_table_id::TENANT.get().to_be_bytes()
    && key[18] == b'r'
}

struct CtrlKvTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  ctrl: TenantReadCtrl,
}

impl KvTxn for CtrlKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if is_tenant_row_key(key) {
      if self.ctrl.fail_next.get() {
        return Err(KvErr::Unavailable(Box::from(
          "injected tenant CDC read failure",
        )));
      }
      let out = self.inner.get(key, deadline).await?;
      let seq = self.ctrl.read_seq.borrow().len() + 1;
      self.ctrl.read_seq.borrow_mut().push(seq);
      if self.ctrl.pause_next.replace(false) {
        self.ctrl.hit_notify.notify_one();
        self.ctrl.resume_notify.notified().await;
      }
      return Ok(out);
    }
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
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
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

#[derive(Clone)]
struct CtrlKvStore {
  inner: ScopedMemKvStore,
  ctrl: TenantReadCtrl,
}

impl KvStore for CtrlKvStore {
  type Txn = CtrlKvTxn;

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
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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
    Ok(CtrlKvTxn {
      inner: self.inner.begin(deadline).await?,
      ctrl: self.ctrl.clone(),
    })
  }
}

impl CdcSource for CtrlKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

type CtrlInstance = AnyDbInstance<CtrlKvStore, BurstFeed>;

/// Builds one instance over a controllable mock store and its CDC feed.
async fn ctrl_instance(
  cfg: AnyDbConfig,
) -> Result<(CtrlInstance, TenantReadCtrl, ScopedMemKvStore), Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let ks = cluster.register_keyspace(&cfg.keyspace)?;
  let ctrl = TenantReadCtrl::default();
  let raw = cluster.scoped(ks.clone());
  let store = CtrlKvStore {
    inner: raw.clone(),
    ctrl: ctrl.clone(),
  };
  let engine = EngineCtx::from_backend_with_keyspace(store, ks, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  Ok((instance, ctrl, raw))
}

/// Runs one infra tick that must surface a CDC error.
async fn tick_err(instance: &mut CtrlInstance) -> Result<AnydbError, Box<dyn error::Error>> {
  match instance.infra_tick().await {
    Err(err) => Ok(err),
    Ok(_) => Err("infra tick must surface the tenant CDC fence".into()),
  }
}

fn colocated_key(org: u64, table_id: u64, handle: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(19 + handle.len());
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&org.to_be_bytes());
  out.extend_from_slice(&table_id.to_be_bytes());
  out.push(b'r');
  out.extend_from_slice(handle);
  out
}

fn tenant_row_key(org: u64) -> Vec<u8> {
  let handle = TenantRowKey { tenant_id: org }.to_handle();
  colocated_key(org, TenantRow::TABLE.get(), &handle)
}

fn tenant_change(org: u64, val: &[u8], ts: Tso) -> CdcChange {
  CdcChange::put(tenant_row_key(org), val.to_vec(), Tso::ZERO, ts)
}

fn tenant_put_batch(org: u64, ts: Tso) -> CdcChangeBatch {
  tenant_batch([org], b"x", ts)
}

fn tenant_batch(org_li: impl IntoIterator<Item = u64>, val: &[u8], ts: Tso) -> CdcChangeBatch {
  CdcChangeBatch {
    slot: KeyspaceSlot::Sys,
    resolved_ts: ts,
    change_li: org_li
      .into_iter()
      .map(|org| tenant_change(org, val, ts))
      .collect(),
  }
}

fn empty_batch(ts: Tso) -> CdcChangeBatch {
  CdcChangeBatch {
    slot: KeyspaceSlot::Sys,
    resolved_ts: ts,
    change_li: Vec::new(),
  }
}

fn push_batch(batch: CdcChangeBatch) {
  BATCH_QUEUE.with(|q| q.borrow_mut().push_back(batch));
}

#[test]
fn r3l9_03_tenant_cdc_batches_apply_in_strict_fifo_order_despite_async_delay() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw_scoped) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, _db, _role) = engine
      .seed("fifo_t", "fifo_db", "admin", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;

    // Warm the local gate slot so subsequent CDC events enter `fetch_tenant_uncached`.
    assert!(!engine.tenant_plane().load_gate(tid).await?.suspended);
    ctrl.read_seq.borrow_mut().clear();

    // Mutate KV via an independent plane so local `gate_cache` updates solely via CDC.
    let admin_plane = TenantPlane::new(raw_scoped)?;
    admin_plane.set_suspended(TenantId::ROOT, tid, true).await?;

    push_batch(tenant_put_batch(tid.get(), Tso::new(100)));
    ctrl.pause_next.set(true);
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    // While batch 1 (`suspended=true`) is paused in flight, commit `suspended=false` and enqueue batch 2.
    admin_plane
      .set_suspended(TenantId::ROOT, tid, false)
      .await?;
    push_batch(tenant_put_batch(tid.get(), Tso::new(200)));
    instance.infra_tick().await?;
    for _ in 0..4 {
      yield_now().await;
    }
    assert_eq!(
      ctrl.read_seq.borrow().as_slice(),
      &[1],
      "batch 2 must wait in FIFO queue while batch 1 is still in flight"
    );

    ctrl.resume_notify.notify_one();
    // Each `TenantPlane::apply_cdc` call on a tenant with a warm rule cache
    // performs two `TenantRow::get` reads (`fetch_tenant_uncached` and
    // `fetch_rules_with_epoch_uncached`), so batches 1 and 2 yield 4 reads
    // strictly sequentially: `[1, 2]` from batch 1, then `[3, 4]` from batch 2.
    for _ in 0..32 {
      if ctrl.read_seq.borrow().len() >= 4 && !engine.tenant_plane().cached_gate(tid).suspended {
        break;
      }
      yield_now().await;
    }

    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);
    assert!(
      !engine.tenant_plane().cached_gate(tid).suspended,
      "batch 2 (`suspended=false`) must prevail over delayed batch 1 (`suspended=true`)"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r3l9_03_tenant_cdc_apply_failure_surfaces_gap_instead_of_swallowing() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw_scoped) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, _db, _role) = engine
      .seed("err_t", "err_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    engine.tenant_plane().load_gate(tid).await?;
    assert!(engine.revoke_status(org_id).complete);

    let admin_plane = TenantPlane::new(raw_scoped)?;
    admin_plane.set_suspended(TenantId::ROOT, tid, true).await?;
    assert!(!engine.tenant_plane().cached_gate(tid).suspended);

    ctrl.fail_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(300)));
    instance.infra_tick().await?;
    for _ in 0..8 {
      yield_now().await;
    }

    let err = match instance.infra_tick().await {
      Err(err) => err,
      Ok(_) => {
        return Err("failed tenant apply_cdc must surface instead of being swallowed".into());
      }
    };
    assert!(matches!(err, AnydbError::Cdc(_)));
    assert!(
      !engine.revoke_status(org_id).complete,
      "failed tenant apply_cdc must leave CDC gap open until recovery"
    );

    push_batch(empty_batch(Tso::new(301)));
    let retry_err = match instance.infra_tick().await {
      Err(err) => err,
      Ok(_) => {
        return Err(
          "empty batch must not close CDC gap while target tenant replay still fails".into(),
        );
      }
    };
    assert!(matches!(retry_err, AnydbError::Cdc(_)));
    assert!(
      !engine.revoke_status(org_id).complete,
      "empty batch must not leave stale suspended=false behind a closed CDC gap"
    );

    ctrl.fail_next.set(false);
    push_batch(empty_batch(Tso::new(302)));
    instance.infra_tick().await?;
    assert!(engine.revoke_status(org_id).complete);
    assert!(
      engine.tenant_plane().cached_gate(tid).suspended,
      "recovery empty batch must replay failed tenant and observe suspended=true"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r3l9_03_corrupt_principal_row_revokes_fail_closed_and_dedups_user_revokes() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, _ctrl, _raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, db, _admin) = engine
      .seed(
        "corrupt_t",
        "corrupt_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let eve_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "eve_login",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), eve_role.clone())?.identity;
    let mut eve_session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    eve_session
      .execute_simple("SELECT 1", TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))?;

    let eve_handle = PrincipalRowKey {
      tenant_id: org.tenant_id,
      principal_id: eve_role.role_id.get(),
    }
    .to_handle();
    let mut change_li = vec![CdcChange::put(
      colocated_key(org.tenant_id, PrincipalRow::TABLE.get(), &eve_handle),
      vec![0xff, 0x00, 0x13, 0x37],
      Tso::ZERO,
      Tso::new(400),
    )];
    // Include 500 repeated corrupt/revoking entries to exercise O(U) HashMap deduplication.
    for idx in 0..500_u64 {
      let handle = PrincipalRowKey {
        tenant_id: org.tenant_id,
        principal_id: 10_000 + (idx % 128),
      }
      .to_handle();
      change_li.push(CdcChange::put(
        colocated_key(org.tenant_id, PrincipalRow::TABLE.get(), &handle),
        vec![0xaa, 0xbb],
        Tso::ZERO,
        Tso::new(401 + idx),
      ));
    }

    push_batch(CdcChangeBatch {
      slot: KeyspaceSlot::Sys,
      resolved_ts: Tso::new(1000),
      change_li,
    });
    instance.infra_tick().await?;

    assert!(
      eve_session.is_terminated(),
      "corrupt PrincipalRow CDC payload must terminate active sessions fail-closed"
    );
    let diag = match eve_session
      .execute_simple(
        "SELECT 1",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
    {
      Err(diag) => diag,
      Ok(_) => return Err("terminated session must reject further statements".into()),
    };
    assert_eq!(diag.sqlstate, "57P01");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r3l9_03_multicore_broadcasts_all_invalidation_on_tenant_cdc_failure_and_saturation() -> TestResult
{
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: 2,
      ..AnyDbConfig::default()
    };
    let (mut instance, ctrl, _raw) = ctrl_instance(cfg).await?;
    let engine = instance.engine_handle();
    let (org, _db, _role) = engine
      .seed("mc_t", "mc_db", "admin", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    engine.tenant_plane().load_gate(tid).await?;
    for core in 1..instance.core_cnt() {
      let _ = instance.drain_watch(core);
    }

    ctrl.fail_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(500)));
    instance.infra_tick().await?;
    for _ in 0..8 {
      yield_now().await;
    }
    let err = match instance.infra_tick().await {
      Err(err) => err,
      Ok(_) => return Err("apply failure must trigger gap recovery".into()),
    };
    assert!(matches!(err, AnydbError::Cdc(_)));
    for core in 1..instance.core_cnt() {
      let events = instance.drain_watch(core);
      assert!(
        events
          .iter()
          .any(|ev| matches!(ev.payload, WatchPayload::Invalidation(InvalidationKey::All))),
        "worker core {core} must receive InvalidationKey::All on apply_cdc failure"
      );
    }

    ctrl.fail_next.set(false);
    push_batch(empty_batch(Tso::new(501)));
    instance.infra_tick().await?;
    for core in 1..instance.core_cnt() {
      let _ = instance.drain_watch(core);
    }

    // Pause the worker on one tenant task, then saturate all 64 FIFO slots.
    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(502)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    let sat_changes: Vec<CdcChange> = (1..=(65 * 64_u64))
      .map(|idx| tenant_change(10_000 + idx, b"x", Tso::new(503 + idx)))
      .collect();
    for (batch_idx, chunk) in sat_changes.chunks(64).enumerate() {
      push_batch(CdcChangeBatch {
        slot: KeyspaceSlot::Sys,
        resolved_ts: Tso::new(10_000 + batch_idx as u64),
        change_li: chunk.to_vec(),
      });
    }
    // Drain worker invalidation rings between ticks (simulating active worker cores)
    // so `org_revocation_blocked()` does not stall `infra_tick` before batch 65.
    let mut sat_err = None;
    for _ in 0..80 {
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
      if let Err(err) = instance.infra_tick().await {
        sat_err = Some(err);
        break;
      }
    }
    let sat_err = sat_err.ok_or("queue saturation must surface CDC gap recovery")?;
    assert!(matches!(sat_err, AnydbError::Cdc(_)));
    for core in 1..instance.core_cnt() {
      let events = instance.drain_watch(core);
      assert!(
        events
          .iter()
          .any(|ev| matches!(ev.payload, WatchPayload::Invalidation(InvalidationKey::All))),
        "worker core {core} must receive InvalidationKey::All on queue saturation"
      );
    }
    ctrl.resume_notify.notify_one();
    for _ in 0..8 {
      yield_now().await;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r3l9_03_instance_drop_stops_worker_without_retaining_plane_rc() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, _raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let plane_weak = Rc::downgrade(engine.tenant_plane());
    let (org, _db, _role) = engine
      .seed("drop_t", "drop_db", "admin", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    engine.tenant_plane().load_gate(tid).await?;

    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(600)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    drop(engine);
    drop(instance);
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(
      plane_weak.upgrade().is_none(),
      "dropping AnyDbInstance must stop the tenant CDC worker and release all Rc<TenantPlane> refs"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r3l9_03_tenant_cdc_retry_buffer_fences_saturation_and_recovers() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, _db, _role) = engine
      .seed("fence_t", "fence_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    engine.tenant_plane().load_gate(tid).await?;
    // A decodable tenant row keeps synthetic events out of the revocation path.
    let val = raw
      .get(&tenant_row_key(tid.get()), None, None)
      .await?
      .ok_or("seeded tenant row")?;
    let admin_plane = TenantPlane::new(raw)?;
    let cap = CtrlInstance::TENANT_CDC_RETRY_FENCE;

    // Park the worker in flight so every bounded FIFO slot fills up.
    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(700)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;
    // The first queued task also carries the real tenant for post-fence recovery.
    let fill_li: Vec<u64> = [tid.get()].into_iter().chain(20_000..20_063).collect();
    push_batch(tenant_batch(fill_li, &val, Tso::new(701)));
    for idx in 2..=64_u64 {
      push_batch(tenant_batch(
        (0..64).map(|n| 20_000 + idx * 100 + n),
        &val,
        Tso::new(700 + idx),
      ));
    }
    for _ in 0..512 {
      if BATCH_QUEUE.with(|q| q.borrow().is_empty()) {
        break;
      }
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
      instance.infra_tick().await?;
    }
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));

    // Include the cached real tenant so `replay_failed` exercises KV I/O
    // when `ctrl.fail_next` is armed, and exceed the fence by 128 entries.
    let overflow_li: Vec<u64> = [tid.get()]
      .into_iter()
      .chain((1..cap as u64 + 128).map(|n| 30_000 + n))
      .collect();
    push_batch(tenant_batch(overflow_li, &val, Tso::new(900)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));
    // The fence keeps `gap_ts` set, so the next tick rebuilds from the checkpoint.
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));

    // Resume the parked worker so its paused apply finishes before the failure
    // below is injected and the replay cannot block on it.
    ctrl.resume_notify.notify_one();
    for _ in 0..128 {
      yield_now().await;
    }

    // A failing replay re-pushes the same tenants and cannot exceed the fence.
    ctrl.fail_next.set(true);
    push_batch(tenant_batch(
      (0..128).map(|n| 40_000 + n),
      &val,
      Tso::new(901),
    ));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));

    // Recovery drains the fenced buffer and pending tasks re-apply the tenant.
    ctrl.fail_next.set(false);
    admin_plane.set_suspended(TenantId::ROOT, tid, true).await?;
    push_batch(empty_batch(Tso::new(902)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert!(engine.revoke_status(org_id).complete);
    for _ in 0..4096 {
      if engine.tenant_plane().cached_gate(tid).suspended {
        break;
      }
      yield_now().await;
    }
    assert!(
      engine.tenant_plane().cached_gate(tid).suspended,
      "fenced tenant must converge on fresh KV state after the fence recovers"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
