//! Thread-safe forwarding client used by cross-thread table-lock regression tests.
//!
//! [`MockTiKvClient`] is a single-core handle built on `Rc<RefCell<_>>`, while
//! production runs one engine per pinned worker thread. This wrapper keeps the
//! mock client in a capacity-1 handoff channel so independent OS threads can
//! take exclusive ownership of it, share the same durable storage, and pause or
//! fail selected KV calls to make cross-thread interleavings deterministic.

use std::{
  cell::RefCell,
  ops::Deref,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanLockReq, ScanLockResp, ScanReq, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::MockTiKvClient;
use hio::chan::{MRx, MTx, mpmc};

/// Per-thread heartbeat hub type of the forwarding client.
type Hub = Rc<TxnHeartbeatHub<SharedMockClient>>;
/// Per-store adaptive window cache entry keyed by store id.
type WindowEntry = (u64, Rc<AdaptiveWindow>);

/// Capacity-1 blocking sender holding the mock client token.
type TokenTx = MTx<mpmc::Ring<SendMock>>;
/// Capacity-1 blocking receiver holding the mock client token.
type TokenRx = MRx<mpmc::Ring<SendMock>>;

/// Mock client moved across threads as an exclusive handoff token.
struct SendMock(MockTiKvClient);

// SAFETY: the mock client is created with one token and only ever crosses
// threads as the sole element of the capacity-1 channel; a blocking receive
// grants one thread exclusive ownership until the guard sends it back.
unsafe impl Send for SendMock {}

/// Exclusive ownership guard of the shared mock client.
struct ClientGuard<'a> {
  /// Channel sender used to return the token.
  tx: &'a TokenTx,
  /// Owned mock client token.
  client: Option<SendMock>,
}

impl Deref for ClientGuard<'_> {
  type Target = MockTiKvClient;

  fn deref(&self) -> &MockTiKvClient {
    &self.client.as_ref().expect("mock client token held").0
  }
}

impl Drop for ClientGuard<'_> {
  fn drop(&mut self) {
    if let Some(client) = self.client.take() {
      let _ = self.tx.send(client);
    }
  }
}

/// KV call that a test can gate or fail on one thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatePoint {
  /// Two-phase-commit prewrite.
  Prewrite,
  /// Two-phase-commit commit.
  Commit,
  /// Range scan.
  Scan,
  /// Coprocessor dispatch.
  Coprocessor,
}

/// Handle of one armed gate.
pub struct GateHandle {
  /// Signalled once the gated thread entered the call.
  entered_rx: MRx<mpmc::Ring<()>>,
  /// Signalled by the controller to release the gated thread.
  release_tx: MTx<mpmc::Ring<()>>,
}

impl GateHandle {
  /// Waits up to `timeout` for the gated thread to enter the call.
  pub fn wait_entered(&self, timeout: Duration) -> bool {
    self.entered_rx.recv_timeout(timeout).is_ok()
  }

  /// Releases the gated thread.
  pub fn release(&self) {
    let _ = self.release_tx.send(());
  }
}

/// One armed gate bound to the current thread and call point.
struct GateEntry {
  /// Call point that pauses.
  point: GatePoint,
  /// Remaining matching calls to skip before pausing.
  skip: usize,
  /// Signalled when the gated thread enters the call.
  entered_tx: MTx<mpmc::Ring<()>>,
  /// Waited on until the controller releases the gate.
  release_rx: MRx<mpmc::Ring<()>>,
}

thread_local! {
  /// Currently armed gate of the calling thread.
  static GATE: RefCell<Option<GateEntry>> = const { RefCell::new(None) };
  /// One-shot failures armed on the calling thread.
  static FAULTS: RefCell<Vec<GatePoint>> = const { RefCell::new(Vec::new()) };
  /// Per-thread heartbeat hubs of this forwarding client.
  static HUB: RefCell<Option<Hub>> = const { RefCell::new(None) };
  /// Per-thread adaptive windows of this forwarding client.
  static WINDOW_LI: RefCell<Vec<WindowEntry>> = const { RefCell::new(Vec::new()) };
}

/// Cloneable thread-safe client over one shared simulator cluster.
pub struct SharedMockClient {
  /// Keyspace handle returned through [`KvIdentity`].
  keyspace: KeyspaceCodec,
  /// Cluster id cached for [`KvIdentity`].
  cluster_id: u64,
  /// Sender returning the exclusive client token.
  client_tx: TokenTx,
  /// Receiver acquiring the exclusive client token.
  client_rx: TokenRx,
}

impl Clone for SharedMockClient {
  fn clone(&self) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(self.keyspace.id(), self.keyspace.name()),
      cluster_id: self.cluster_id,
      client_tx: self.client_tx.clone(),
      client_rx: self.client_rx.clone(),
    }
  }
}

// SAFETY: every clone rebuilds its own non-atomic `KeyspaceCodec` handle on the
// cloning thread, while the shared mock client is only owned by one thread at a
// time through the capacity-1 handoff channel.
unsafe impl Send for SharedMockClient {}
// SAFETY: the handoff channel endpoints are thread-safe and cloneable, and the
// mock client token is never shared between threads.
unsafe impl Sync for SharedMockClient {}

impl SharedMockClient {
  /// Binds a forwarding client to one shared simulator cluster and keyspace.
  pub fn new(cluster: anydb_kv_mock::MockCluster, keyspace: KeyspaceCodec) -> Self {
    let cluster_id = cluster.cluster_id();
    let client = MockTiKvClient::new(cluster, keyspace.clone());
    let (client_tx, client_rx) = mpmc::bounded_block::<SendMock>(1);
    if client_tx.send(SendMock(client)).is_err() {
      panic!("shared mock token channel must accept the initial client");
    }
    Self {
      keyspace,
      cluster_id,
      client_tx,
      client_rx,
    }
  }

  /// Arms a gate on the current thread for the next matching `point` call.
  pub fn arm_gate_current(&self, point: GatePoint, skip: usize) -> GateHandle {
    let (entered_tx, entered_rx) = mpmc::bounded_block(1);
    let (release_tx, release_rx) = mpmc::bounded_block(1);
    GATE.with(|cell| {
      *cell.borrow_mut() = Some(GateEntry {
        point,
        skip,
        entered_tx,
        release_rx,
      });
    });
    GateHandle {
      entered_rx,
      release_tx,
    }
  }

  /// Arms one one-shot failure on the current thread for the next matching call.
  pub fn arm_fault_current(&self, point: GatePoint) {
    FAULTS.with(|cell| cell.borrow_mut().push(point));
  }

  /// Consumes a fault or pauses at a gate matching `point` on this thread.
  fn hit_hook(&self, point: GatePoint) -> KvResult<()> {
    let fault = FAULTS.with(|cell| {
      let mut faults = cell.borrow_mut();
      if let Some(pos) = faults.iter().position(|armed| *armed == point) {
        faults.remove(pos);
        true
      } else {
        false
      }
    });
    if fault {
      return Err(KvError::RegionError("injected table-lock failure"));
    }
    let wait = GATE.with(|cell| {
      let mut slot = cell.borrow_mut();
      let take = if let Some(gate) = slot.as_mut()
        && gate.point == point
      {
        if gate.skip > 0 {
          gate.skip -= 1;
          false
        } else {
          true
        }
      } else {
        false
      };
      if take { slot.take() } else { None }
    });
    if let Some(gate) = wait {
      let _ = gate.entered_tx.send(());
      let _ = gate.release_rx.recv_timeout(Duration::from_secs(10));
    }
    Ok(())
  }

  /// Acquires exclusive ownership of the shared mock client.
  fn lock_client(&self) -> ClientGuard<'_> {
    let client = self
      .client_rx
      .recv_timeout(Duration::from_secs(30))
      .expect("shared mock client token timed out");
    ClientGuard {
      tx: &self.client_tx,
      client: Some(client),
    }
  }
}

impl KvIdentity for SharedMockClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    self.cluster_id
  }
}

impl KvTxnRpc for SharedMockClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.hit_hook(GatePoint::Prewrite)?;
    let client = self.lock_client();
    client.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.hit_hook(GatePoint::Commit)?;
    let client = self.lock_client();
    client.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    let client = self.lock_client();
    client.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let client = self.lock_client();
    client.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    let client = self.lock_client();
    client.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    let client = self.lock_client();
    client.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    let client = self.lock_client();
    client.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    let client = self.lock_client();
    client.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let client = self.lock_client();
    client.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    let client = self.lock_client();
    client.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let client = self.lock_client();
    client.buffer_get(req).await
  }
}

impl KvClient for SharedMockClient {
  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    Some(HUB.with(|cell| {
      cell
        .borrow_mut()
        .get_or_insert_with(|| TxnHeartbeatHub::spawn(self.clone()))
        .clone()
    }))
  }

  async fn tso(&self) -> KvResult<u64> {
    let client = self.lock_client();
    client.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let client = self.lock_client();
    client.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.hit_hook(GatePoint::Scan)?;
    let client = self.lock_client();
    client.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.hit_hook(GatePoint::Scan)?;
    let client = self.lock_client();
    client.scan_reverse(req).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.hit_hook(GatePoint::Scan)?;
    let client = self.lock_client();
    client.scan_byte(req, byte_max).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    let client = self.lock_client();
    client.scan_lock(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    let client = self.lock_client();
    client
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.hit_hook(GatePoint::Coprocessor)?;
    let client = self.lock_client();
    client.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    let client = self.lock_client();
    client.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    let client = self.lock_client();
    client.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    WINDOW_LI.with(|cell| {
      let mut window_li = cell.borrow_mut();
      if let Some((_, window)) = window_li.iter().find(|(id, _)| *id == store_id) {
        return Rc::clone(window);
      }
      let window = Rc::new(AdaptiveWindow::new(WindowCfg::new()));
      window_li.push((store_id, Rc::clone(&window)));
      window
    })
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    let client = self.lock_client();
    client.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    let client = self.lock_client();
    client.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let client = self.lock_client();
    client.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let client = self.lock_client();
    client.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    let client = self.lock_client();
    client.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    let client = self.lock_client();
    client.warm_region_cnt(key_li).await
  }
}
