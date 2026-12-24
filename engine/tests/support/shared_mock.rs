//! Thread-safe forwarding store used by cross-thread table-lock regression tests.
//!
//! [`ScopedMemKvStore`] is a single-core handle built on `Rc<RefCell<_>>`, while
//! production runs one engine per pinned worker thread. This wrapper keeps the
//! scoped store and open transactions in a capacity-1 handoff channel so independent
//! OS threads can take exclusive ownership of them, share the same durable storage,
//! and pause or fail selected KV calls to make cross-thread interleavings deterministic.

use std::{
  cell::RefCell,
  ops::{Deref, DerefMut},
  time::Duration,
};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, KeyspaceCodec};
use hio_chan::{MRx, MTx, mpmc};
use hio_exec::{sleep, try_now_ms};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

/// Capacity-1 blocking sender holding the mock store state token.
type TokenTx = MTx<mpmc::Ring<SendState>>;
/// Capacity-1 blocking receiver holding the mock store state token.
type TokenRx = MRx<mpmc::Ring<SendState>>;

/// Scoped mock store and open transactions moved across threads as an exclusive token.
struct SendState {
  store: ScopedMemKvStore,
  txns: HashMap<u64, ScopedMemKvTxn>,
  next_id: u64,
  ts_offset_ms: u64,
  scan_limit_li: Vec<u32>,
  scan_call_cnt: u64,
  commit_call_cnt: u64,
}

// SAFETY: the state bundle is created with one token and only ever crosses
// threads as the sole element of the capacity-1 channel; a blocking receive
// grants one thread exclusive ownership until the guard sends it back.
unsafe impl Send for SendState {}

/// Exclusive ownership guard of the shared mock store state.
struct StateGuard<'a> {
  tx: &'a TokenTx,
  state: Option<SendState>,
}

impl Deref for StateGuard<'_> {
  type Target = SendState;

  fn deref(&self) -> &SendState {
    self.state.as_ref().expect("shared mock state token held")
  }
}

impl DerefMut for StateGuard<'_> {
  fn deref_mut(&mut self) -> &mut SendState {
    self.state.as_mut().expect("shared mock state token held")
  }
}

impl Drop for StateGuard<'_> {
  fn drop(&mut self) {
    if let Some(state) = self.state.take() {
      let _ = self.tx.send(state);
    }
  }
}

/// KV operation point that a test can gate or fail on one thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatePoint {
  /// Transaction prewrite phase (checked at commit).
  Prewrite,
  /// Transaction commit phase.
  Commit,
  /// Range scan.
  Scan,
  /// Legacy scan hook alias.
  Coprocessor,
}

/// Handle of one armed gate.
pub struct GateHandle {
  entered_rx: MRx<mpmc::Ring<()>>,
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
  point: GatePoint,
  skip: usize,
  entered_tx: MTx<mpmc::Ring<()>>,
  release_rx: MRx<mpmc::Ring<()>>,
}

thread_local! {
  static GATE: RefCell<Option<GateEntry>> = const { RefCell::new(None) };
  static FAULTS: RefCell<Vec<GatePoint>> = const { RefCell::new(Vec::new()) };
}

/// Cloneable thread-safe [`KvStore`] over one shared simulator cluster.
#[derive(Clone)]
pub struct SharedMockClient {
  state_tx: TokenTx,
  state_rx: TokenRx,
}

impl SharedMockClient {
  /// Binds a forwarding store to one shared simulator cluster and keyspace.
  pub fn new(cluster: MockKvCluster, keyspace: KeyspaceCodec) -> Self {
    let store = cluster.scoped(keyspace);
    let (state_tx, state_rx) = mpmc::bounded_block::<SendState>(1);
    let init = SendState {
      store,
      txns: HashMap::new(),
      next_id: 1,
      ts_offset_ms: 0,
      scan_limit_li: Vec::new(),
      scan_call_cnt: 0,
      commit_call_cnt: 0,
    };
    if state_tx.send(init).is_err() {
      panic!("shared mock token channel must accept the initial store");
    }
    Self { state_tx, state_rx }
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

  /// Returns recorded scan page limits since the last clear.
  pub fn scan_limit_li(&self) -> Vec<u32> {
    self.lock_state().scan_limit_li.clone()
  }

  /// Clears recorded scan page limits.
  pub fn clear_scan_limit_li(&self) {
    self.lock_state().scan_limit_li.clear();
  }

  /// Advances the simulated physical clock for subsequent transactions and TSO reads.
  pub fn advance_physical_ms(&self, delta_ms: u64) {
    let mut guard = self.lock_state();
    guard.ts_offset_ms = guard.ts_offset_ms.saturating_add(delta_ms);
  }

  /// Number of committed write transactions observed by this shared store.
  pub fn commit_call_cnt(&self) -> u64 {
    self.lock_state().commit_call_cnt
  }

  /// Number of range scan calls observed by this shared store.
  pub fn scan_call_cnt(&self) -> u64 {
    self.lock_state().scan_call_cnt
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
      return Err(KvErr::Unavailable("injected table-lock failure".into()));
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

  /// Acquires exclusive ownership of the shared mock store state.
  fn lock_state(&self) -> StateGuard<'_> {
    let state = self
      .state_rx
      .recv_timeout(Duration::from_secs(30))
      .expect("shared mock state token timed out");
    StateGuard {
      tx: &self.state_tx,
      state: Some(state),
    }
  }
}

/// Active transaction handle managed inside [`SharedMockClient`].
pub struct SharedMockTxn {
  client: SharedMockClient,
  id: u64,
  start_ts: HlcTs,
  done: bool,
}

impl Drop for SharedMockTxn {
  fn drop(&mut self) {
    if !self.done {
      let mut guard = self.client.lock_state();
      guard.txns.remove(&self.id);
    }
  }
}

impl KvTxn for SharedMockTxn {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    let guard = self.client.lock_state();
    let txn = guard
      .txns
      .get(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let guard = self.client.lock_state();
    let txn = guard
      .txns
      .get(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.client.hit_hook(GatePoint::Scan)?;
    let mut guard = self.client.lock_state();
    guard
      .scan_limit_li
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    let txn = guard
      .txns
      .get(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.client.hit_hook(GatePoint::Scan)?;
    let mut guard = self.client.lock_state();
    guard
      .scan_limit_li
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    let txn = guard
      .txns
      .get(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    loop {
      let attempt = {
        let mut guard = self.client.lock_state();
        let txn = guard
          .txns
          .get_mut(&self.id)
          .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
        txn
          .lock_keys(key_li, mode, LockWaitPolicy::NoWait, deadline)
          .await
      };
      match attempt {
        Err(KvErr::KeyLocked) if wait == LockWaitPolicy::Block => {
          if let Some(limit) = deadline
            && (limit.get() == 0 || try_now_ms().is_ok_and(|now| now >= limit.get()))
          {
            return Err(KvErr::LockTimeout);
          }
          sleep(Duration::from_millis(2)).await;
        }
        other => return other,
      }
    }
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    let mut guard = self.client.lock_state();
    if let Some(txn) = guard.txns.get_mut(&self.id) {
      txn.set_txn_source(txn_source);
    }
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.unlock_keys(key_li).await
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.client.hit_hook(GatePoint::Prewrite)?;
    self.client.hit_hook(GatePoint::Commit)?;
    self.done = true;
    let mut guard = self.client.lock_state();
    guard.commit_call_cnt = guard.commit_call_cnt.saturating_add(1);
    let txn = guard
      .txns
      .remove(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.commit(fence_li, deadline).await
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.done = true;
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .remove(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared mock txn".into()))?;
    txn.rollback().await
  }
}

impl KvStore for SharedMockClient {
  type Txn = SharedMockTxn;

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.lock_state().store.shard_fence(key)
  }

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.lock_state().store.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    let guard = self.lock_state();
    guard.store.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    let guard = self.lock_state();
    guard.store.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let guard = self.lock_state();
    guard.store.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.hit_hook(GatePoint::Scan)?;
    let mut guard = self.lock_state();
    guard.scan_call_cnt = guard.scan_call_cnt.saturating_add(1);
    guard
      .scan_limit_li
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    guard.store.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.hit_hook(GatePoint::Scan)?;
    let mut guard = self.lock_state();
    guard.scan_call_cnt = guard.scan_call_cnt.saturating_add(1);
    guard
      .scan_limit_li
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    guard.store.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let guard = self.lock_state();
    guard.store.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    let guard = self.lock_state();
    guard
      .store
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let mut guard = self.lock_state();
    let txn = guard.store.begin(deadline).await?;
    let mut start_ts = txn.start_ts();
    start_ts.physical_ms = start_ts.physical_ms.saturating_add(guard.ts_offset_ms);
    let id = guard.next_id;
    guard.next_id = guard.next_id.saturating_add(1);
    guard.txns.insert(id, txn);
    Ok(SharedMockTxn {
      client: self.clone(),
      id,
      start_ts,
      done: false,
    })
  }
}

const _: () = {
  let _ = (
    GatePoint::Prewrite,
    GatePoint::Commit,
    GatePoint::Scan,
    GatePoint::Coprocessor,
  );
  let _ = GateHandle::wait_entered;
  let _ = GateHandle::release;
  let _ = SharedMockClient::arm_gate_current;
  let _ = SharedMockClient::arm_fault_current;
  let _ = SharedMockClient::scan_limit_li;
  let _ = SharedMockClient::clear_scan_limit_li;
  let _ = SharedMockClient::commit_call_cnt;
  let _ = SharedMockClient::scan_call_cnt;
  let _ = SharedMockClient::advance_physical_ms;
};
