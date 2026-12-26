use core::{future::poll_fn, mem::take, pin::pin, task::Poll};

use anydb_catalog::{CATALOG_SCAN_PAGE_ROW_MAX, RawPair};
use anydb_cdc::{CdcChangeBatch, OwnedMutation};
use anydb_net::PID_NODE_MASK;
use anydb_pg_server::cluster::WireCancel;
use hio_chan::{AsyncRx, spsc};
use hio_exec::yield_now;

use super::{
  fanout::{NodeCancelMsg, NodeNotifyMsg, apply_fanout_cancel, deliver_fanout_notify},
  *,
};
use crate::cdc_feed::reopen_feed;

/// Maximum reclaim writes committed by one cancel-signal cleanup batch.
const CANCEL_SIGNAL_DELETE_BATCH: usize = 256;

/// One side effect of a verified cancel signal, replayed only after the row
/// cleanup committed so a failed delete never delivers the signal twice.
enum SignalAction {
  /// Abort one local backend pid.
  Pid(u32),
  /// Abort every local backend of this node.
  Node(CancelReason),
  /// Forward one verified wire cancel request to the protocol listener.
  Wire(WireCancel),
}

/// Node prefix owner of one listener, derived from the wire node pid.
fn local_node_id<B: KvStore + Clone + 'static>(engine: &EngineCtx<B>) -> u64 {
  node_id_of_pid(engine.node_pid_u32())
}

/// Builds the cancel-signal subscription of one compute node.
///
/// The feed is narrowed to the local node's prefix, so a core never wakes for
/// a signal addressed to a peer. `SYS_CANCEL_SIGNAL` keys carry the target node
/// first, which makes the prefix bound exact.
fn cancel_cfg(start: Tso, local_node: u64) -> CdcResult<PipelineCfg> {
  let begin = cancel_signal_prefix(local_node);
  let end = prefix_end(&begin).ok_or(AnydbCdcError::Aborted)?;
  let mut cfg = PipelineCfg::new(EngineId::PG, start);
  cfg.old_value = false;
  cfg.filter_loop = false;
  Ok(cfg.with_key_range(begin, end))
}

/// Backing source of one [`EmbedCancelListener`].
enum CancelSource<S: CdcFeedSpi> {
  /// Dedicated `SYS_CANCEL_SIGNAL` CDC feed (single-loop mode).
  Feed(RuntimeCdcFeed<S>),
  /// Lock-free SPSC fanout fed by the Infra core's single CDC stream.
  Fanout(AsyncRx<spsc::Ring<NodeCancelMsg>>),
}

/// One cross-node cancel-signal listener fed by `SYS_CANCEL_SIGNAL`.
pub struct EmbedCancelListener<B: KvStore + Clone + 'static, S: CdcFeedSpi = BackgroundCdcFeed> {
  engine: Rc<EngineCtx<B>>,
  /// Local backend pids aborted by the latest poll.
  pid_li: Vec<u32>,
  /// Wire requests whose secret is owned by the protocol server.
  wire_li: Vec<WireCancel>,
  /// Cancel-hub core of the server that owns this listener.
  ///
  /// When set, a row is claimed only when its wire pid routes to this core, so
  /// sibling listener cores never race over each other's cancel signals.
  core_id: Option<usize>,
  /// Ordered change stream or lock-free Infra fanout receiver.
  source: CancelSource<S>,
  /// Last commit timestamp fully consumed from the stream.
  checkpoint: Tso,
  /// Whether a terminal stream failure still has to be rebuilt.
  invalid: bool,
  /// Whether the startup catch-up scan already ran.
  started: bool,
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> EmbedCancelListener<B, S> {
  /// Builds one listener consuming fanned-out events from the Infra core.
  #[must_use]
  pub fn from_fanout(engine: Rc<EngineCtx<B>>, rx: AsyncRx<spsc::Ring<NodeCancelMsg>>) -> Self {
    Self {
      engine,
      pid_li: Vec::new(),
      wire_li: Vec::new(),
      core_id: None,
      source: CancelSource::Fanout(rx),
      checkpoint: Tso::ZERO,
      invalid: false,
      started: true,
    }
  }

  /// Builds one listener over the selected static feed body.
  ///
  /// The ordered pipeline is opened eagerly, so a construction failure reaches
  /// the server instead of leaving cross-node cancellation disabled.
  ///
  /// # Errors
  ///
  /// Returns the feed start timestamp, range or pipeline construction failure.
  pub async fn with_feed(engine: Rc<EngineCtx<B>>) -> ServerResult<Self> {
    let ts = engine
      .store
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let cfg = cancel_cfg(Tso::new(ts), local_node_id(&engine))
      .map_err(|_| AnydbPgServerError::State("cancel signal range failed"))?;
    let cdc = S::open(&engine.backend, &engine.store.keyspace, cfg)
      .map_err(|_| AnydbPgServerError::State("cancel signal pipeline failed"))?;
    Ok(Self {
      engine,
      pid_li: Vec::new(),
      wire_li: Vec::new(),
      core_id: None,
      source: CancelSource::Feed(cdc),
      checkpoint: Tso::new(ts),
      invalid: false,
      started: false,
    })
  }

  /// Reopens the dead signal stream from the last consumed checkpoint.
  ///
  /// The rebuild reuses the shared ordered-feed recovery entry, so a terminal
  /// gRPC failure restarts from the same checkpoint the catalog feed uses and a
  /// signal committed during the outage is replayed instead of being lost.
  async fn rebuild(&mut self) -> ServerResult<()> {
    if matches!(self.source, CancelSource::Fanout(_)) {
      return Ok(());
    }
    let cfg = cancel_cfg(self.checkpoint, local_node_id(&self.engine))
      .map_err(|_| AnydbPgServerError::State("cancel signal range failed"))?;
    self.source = CancelSource::Feed(
      reopen_feed(
        "cancel signal",
        &self.engine.backend,
        &self.engine.store.keyspace,
        cfg,
      )
      .map_err(|_| AnydbPgServerError::State("cancel signal pipeline failed"))?,
    );
    self.invalid = false;
    self.started = false;
    Ok(())
  }

  /// Restricts this listener to the rows owned by one cancel-hub core.
  #[must_use]
  pub fn with_core(mut self, core_id: usize) -> Self {
    self.core_id = Some(core_id);
    self
  }

  /// Executes one full prefix scan as the startup catch-up of the ordered
  /// stream.
  async fn scan_once(&mut self) -> ServerResult<bool> {
    let ts = self
      .engine
      .store
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let now_ms = tso_physical_ms(ts);
    let node_pid = self.engine.node_pid_u32();
    let begin = cancel_signal_prefix(node_id_of_pid(node_pid));
    let end = prefix_end(&begin).ok_or(AnydbPgServerError::State(
      "cancel signal prefix is not incrementable",
    ))?;
    let mut cursor = begin;
    let mut deleted = false;
    loop {
      let (pair_li, next) = self
        .engine
        .catalog
        .kv
        .scan_page_at(
          cursor,
          end.clone(),
          ts,
          CATALOG_SCAN_PAGE_ROW_MAX,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|_| AnydbPgServerError::State("cancel signal scan failed"))?;
      if !pair_li.is_empty() && self.apply_signal_page(pair_li, now_ms).await? {
        deleted = true;
      }
      let Some(next) = next else {
        break;
      };
      cursor = next;
    }
    Ok(deleted)
  }

  /// Plans one decoded or corrupt signal row without mutating listener state.
  fn plan_signal(
    &self,
    key: Vec<u8>,
    raw: &[u8],
    now_ms: u64,
  ) -> (Option<Vec<u8>>, Option<SignalAction>) {
    let Ok(signal) = CancelSignal::decode(raw) else {
      // A corrupt row can never become actionable, so it is reclaimed too.
      return (Some(key), None);
    };
    if !signal.is_live(now_ms) {
      return (Some(key), None);
    }
    let node_pid = self.engine.node_pid_u32();
    // A node-wide broadcast belongs to every listener; a session signal is
    // claimed only by the listener core that allocated its wire pid.
    if signal.pid != node_pid
      && let Some(core) = self.core_id
      && !self.engine.owns_wire_pid(core, signal.pid)
    {
      return (None, None);
    }
    if signal.pid == node_pid {
      // A broadcast has no session secret, so only a trusted in-process signal
      // may abort every backend; an unauthenticated wire broadcast is
      // malicious and reclaimed.
      if !signal.admits(signal.pid, None) {
        return (Some(key), None);
      }
      return (Some(key), Some(SignalAction::Node(signal.reason)));
    }
    match signal.auth {
      CancelAuth::Trusted => {
        if self.engine.cancel_backend_with(signal.pid, signal.reason) {
          // A trusted signal is spent only once it reached an active or parked
          // session. An unmatched pid may belong to a session that is still
          // registering, so the row is kept and retried until its TTL expires.
          (Some(key), Some(SignalAction::Pid(signal.pid)))
        } else {
          (None, None)
        }
      }
      CancelAuth::WireSecret(wire) => {
        // A wire signal is verified by the protocol server, which owns the
        // active registry and the idle cancel table. It stays single-track
        // here and is consumed exactly once by the listener owning the pid, so
        // a forged secret never aborts a real session.
        (
          Some(key),
          Some(SignalAction::Wire(WireCancel {
            pid: signal.pid,
            secret: wire,
          })),
        )
      }
    }
  }

  /// Verifies one page of cancel signals, reclaims them in bounded batches and
  /// applies the recorded side effects only after each reclaim commit.
  async fn apply_signal_page(&mut self, row_li: Vec<RawPair>, now_ms: u64) -> ServerResult<bool> {
    let mut delete_li = Vec::new();
    let mut action_li = Vec::new();
    let mut deleted = false;
    for (key, raw) in row_li {
      let (delete_key, action) = self.plan_signal(key, &raw, now_ms);
      if let Some(key) = delete_key {
        delete_li.push(key);
      }
      if let Some(action) = action {
        action_li.push(action);
      }
      if delete_li.len() < CANCEL_SIGNAL_DELETE_BATCH {
        continue;
      }
      self
        .flush_signal_batch(&mut delete_li, &mut action_li)
        .await?;
      deleted = true;
    }
    if !delete_li.is_empty() {
      self
        .flush_signal_batch(&mut delete_li, &mut action_li)
        .await?;
      deleted = true;
    }
    Ok(deleted)
  }

  /// Commits one reclaim batch and then publishes its signal actions.
  async fn flush_signal_batch(
    &mut self,
    delete_li: &mut Vec<Vec<u8>>,
    action_li: &mut Vec<SignalAction>,
  ) -> ServerResult<()> {
    let delete_li = take(delete_li);
    let action_li = take(action_li);
    self
      .engine
      .catalog
      .kv
      .delete_raw_li(&delete_li, TimeoutBudget::empty())
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal delete failed"))?;
    for action in action_li {
      match action {
        SignalAction::Pid(pid) => self.pid_li.push(pid),
        SignalAction::Node(reason) => {
          self
            .pid_li
            .extend(self.engine.cancel_node_backend_li(reason));
        }
        SignalAction::Wire(wire) => self.wire_li.push(wire),
      }
    }
    Ok(())
  }

  /// Blocks on the next ordered change batch of the local node prefix.
  ///
  /// Filters matching non-empty `Put` rows before inspecting time and prefers
  /// `batch.resolved_ts` so idle heartbeats issue zero PD TSO RPCs.
  async fn wait_batch(&mut self) -> ServerResult<()> {
    let batch = match &mut self.source {
      CancelSource::Fanout(rx) => {
        let msg = rx
          .recv()
          .await
          .map_err(|_| AnydbPgServerError::State("cancel fanout closed"))?;
        apply_fanout_cancel(&self.engine, msg, &mut self.pid_li, &mut self.wire_li).await?;
        while let Ok(msg) = rx.try_recv() {
          apply_fanout_cancel(&self.engine, msg, &mut self.pid_li, &mut self.wire_li).await?;
        }
        return Ok(());
      }
      CancelSource::Feed(cdc) => cdc
        .next()
        .await?
        .ok_or(AnydbPgServerError::State("cancel signal feed ended"))?,
    };
    self.checkpoint = self.checkpoint.max(batch.resolved_ts);
    let prefix = cancel_signal_prefix(local_node_id(&self.engine));
    let mut row_li = Vec::new();
    for change in &batch.change_li {
      let OwnedMutation::Put(value) = &change.change else {
        continue;
      };
      if !change.key.starts_with(&prefix) {
        continue;
      }
      row_li.push((change.key.clone(), value.to_vec()));
    }
    if row_li.is_empty() {
      return Ok(());
    }
    let now_ms = if batch.resolved_ts.get() != 0 {
      tso_physical_ms(batch.resolved_ts.get())
    } else {
      let ts = self
        .engine
        .store
        .tso
        .tso()
        .await
        .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
      tso_physical_ms(ts)
    };
    self.apply_signal_page(row_li, now_ms).await?;
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> CancelListenerSpi
  for EmbedCancelListener<B, S>
{
  async fn poll(&mut self) -> ServerResult<()> {
    if self.invalid {
      self.rebuild().await?;
    }
    if !self.started {
      // The stream is already open, so a signal committed across the scan is
      // either seen by the scan or replayed by the stream.
      let deleted = self.scan_once().await?;
      self.started = true;
      if deleted || !self.pid_li.is_empty() || !self.wire_li.is_empty() {
        return Ok(());
      }
    }
    match self.wait_batch().await {
      Ok(()) => Ok(()),
      Err(err) => {
        // The stream is terminal: mark the listener invalid so the next poll
        // rebuilds it instead of waiting on a dead feed.
        self.invalid = true;
        Err(err)
      }
    }
  }

  fn take_pid_li(&mut self) -> Vec<u32> {
    take(&mut self.pid_li)
  }

  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    take(&mut self.wire_li)
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi> EmbedClusterHook<B, S> {
  /// Persists one wire `CancelRequest` for the target compute node.
  ///
  /// The request is authenticated by the session secret the client received in
  /// `BackendKeyData`; the target node verifies it against its own registry.
  /// The row expires with the shared TTL, so a target that is gone never keeps
  /// a stale signal alive.
  pub async fn forward_cancel(
    &self,
    target_node_id: u32,
    pid: u32,
    secret: &[u8],
  ) -> ServerResult<()> {
    let ts = self
      .engine
      .store
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let auth =
      CancelAuth::wire_secret(secret).ok_or(AnydbPgServerError::State("invalid cancel secret"))?;
    let signal = CancelSignal {
      origin_id: LeaseOwnerId::new(self.engine.node_owner_raw()),
      expire_ts_ms: tso_physical_ms(ts).saturating_add(CANCEL_SIGNAL_TTL_MS),
      pid,
      reason: CancelReason::Cancel,
      auth,
    };
    self
      .engine
      .catalog
      .kv
      .put_cancel_signal(
        // Listeners poll the projected wire node prefix, so a full 32-bit
        // target id must be narrowed to the same pid field before it becomes
        // a signal key.
        u64::from(target_node_id & PID_NODE_MASK),
        pid,
        &signal,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal write failed"))
  }
}

/// Keeps one session's cancel source alive while the backend is registered.
pub(crate) struct SessionCancel {
  source: Rc<AbortSource>,
}

impl SessionCancel {
  /// Builds and registers one cancel source.
  pub(crate) fn register<B: KvStore + Clone + 'static>(
    engine: &EngineCtx<B>,
    pid: u32,
    activity: SessionActivity,
  ) -> Self {
    let source = Rc::new(AbortSource::new());
    engine.register_session(pid, activity, Rc::clone(&source));
    Self { source }
  }

  /// Consumes one cancel signal and rearms the registration for later ones.
  ///
  /// The abort source is replaced in place on the existing `CancelReg`, so the
  /// activity row, the server-side abort hook registration and the recorded
  /// cancel reason of `pid` all survive the rearm; rebuilding the whole
  /// registration would drop them.
  pub(crate) fn take_cancelled<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &EngineCtx<B>,
    pid: u32,
  ) -> bool {
    if !self.source.is_aborted() {
      return false;
    }
    let fresh = Rc::new(AbortSource::new());
    match engine.cluster.cancel_map.borrow_mut().get_mut(&pid) {
      Some(reg) => reg.source = Rc::clone(&fresh),
      None => log::warn!("anydb: cancel rearm for an unregistered backend {pid}"),
    }
    self.source = fresh;
    true
  }

  /// Moves the registration from `old_pid` to `new_pid`.
  pub(crate) fn rebind<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &EngineCtx<B>,
    old_pid: u32,
    new_pid: u32,
    activity: SessionActivity,
  ) {
    if old_pid == new_pid {
      return;
    }
    engine.unregister_session(old_pid);
    *self = Self::register(engine, new_pid, activity);
  }
}
/// Backing source of one [`EmbedNotifyListener`].
enum NotifySource<S: CdcFeedSpi> {
  /// Dedicated `SYS_NOTIFY_LOG` CDC feed (single-loop mode).
  Feed(RuntimeCdcFeed<S>),
  /// Lock-free SPSC fanout fed by the Infra core's single CDC stream.
  Fanout(AsyncRx<spsc::Ring<NodeNotifyMsg>>),
}

/// One node-level notification listener fed by the `SYS_NOTIFY_LOG` CDC stream.
pub struct EmbedNotifyListener<B: KvStore + Clone + 'static, S: CdcFeedSpi = BackgroundCdcFeed> {
  engine: Rc<EngineCtx<B>>,
  source: NotifySource<S>,
  /// Last commit timestamp fully consumed from the stream.
  checkpoint: Tso,
  /// Whether a terminal stream failure still has to be rebuilt.
  invalid: bool,
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> EmbedNotifyListener<B, S> {
  /// Builds one listener consuming fanned-out events from the Infra core.
  #[must_use]
  pub fn from_fanout(engine: Rc<EngineCtx<B>>, rx: AsyncRx<spsc::Ring<NodeNotifyMsg>>) -> Self {
    Self {
      engine,
      source: NotifySource::Fanout(rx),
      checkpoint: Tso::ZERO,
      invalid: false,
    }
  }

  /// Builds one listener over the selected static feed body.
  ///
  /// The ordered pipeline is opened eagerly, so a construction failure is
  /// reported to the server instead of silently leaving the node without a
  /// notification stream.
  ///
  /// # Errors
  ///
  /// Returns the feed start timestamp or pipeline construction failure.
  pub async fn with_feed(engine: Rc<EngineCtx<B>>) -> ServerResult<Self> {
    let start = Tso::new(
      engine
        .store
        .tso
        .tso()
        .await
        .map_err(|_| AnydbPgServerError::State("notify feed timestamp failed"))?,
    );
    let cdc = S::open(&engine.backend, &engine.store.keyspace, notify_cfg(start))
      .map_err(|_| AnydbPgServerError::State("notify pipeline failed"))?;
    Ok(Self {
      engine,
      source: NotifySource::Feed(cdc),
      checkpoint: start,
      invalid: false,
    })
  }

  /// Reopens the dead notification stream from the last consumed checkpoint.
  async fn rebuild(&mut self) -> ServerResult<()> {
    if matches!(self.source, NotifySource::Fanout(_)) {
      return Ok(());
    }
    self.source = NotifySource::Feed(
      reopen_feed(
        "notify",
        &self.engine.backend,
        &self.engine.store.keyspace,
        notify_cfg(self.checkpoint),
      )
      .map_err(|_| AnydbPgServerError::State("notify pipeline failed"))?,
    );
    self.invalid = false;
    Ok(())
  }
  /// Applies one decoded CDC batch and returns whether any change row arrived.
  fn deliver_notify_batch(&mut self, batch: &CdcChangeBatch) -> bool {
    self.checkpoint = self.checkpoint.max(batch.resolved_ts);
    let mut saw_change = false;
    for change in &batch.change_li {
      saw_change = true;
      let OwnedMutation::Put(value) = &change.change else {
        continue;
      };
      let Some(parsed) = parse_notify_log_key(&change.key) else {
        continue;
      };
      let Ok((sender_pid, sender, notification)) = decode_notification_tag(value) else {
        continue;
      };
      // The publisher's own core fanned the notice out synchronously at
      // commit. Full node and core ids are compared so neither a sibling core
      // of the same node nor a node whose low pid bits collide can be mistaken
      // for the publisher.
      if sender.node_id == node_id_wire(self.engine.node_id)
        && u32::try_from(self.engine.cluster.core_id.get()).ok() == Some(sender.core_id)
      {
        continue;
      }
      self
        .engine
        .tier2
        .deliver_from(sender_pid, parsed.org, parsed.db, from_ref(&notification));
    }
    saw_change
  }

  /// Drains already-ready batches from the feed without blocking.
  async fn drain_ready_feed(&mut self) -> ServerResult<bool> {
    const MAX_READY_DRAIN: usize = 16;
    let mut saw_change = false;
    for _ in 0..MAX_READY_DRAIN {
      let NotifySource::Feed(cdc) = &mut self.source else {
        break;
      };
      let ready = {
        let mut fut = pin!(cdc.next());
        poll_fn(|cx| match fut.as_mut().poll(cx) {
          Poll::Ready(out) => Poll::Ready(Some(out)),
          Poll::Pending => Poll::Ready(None),
        })
        .await
      };
      let Some(res) = ready else {
        break;
      };
      let batch = match res {
        Ok(Some(batch)) => batch,
        Ok(None) => {
          self.invalid = true;
          return Err(AnydbPgServerError::State("notify feed ended"));
        }
        Err(err) => {
          self.invalid = true;
          return Err(err.into());
        }
      };
      saw_change |= self.deliver_notify_batch(&batch);
    }
    Ok(saw_change)
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> NotifyListenerSpi
  for EmbedNotifyListener<B, S>
{
  async fn poll(&mut self) -> ServerResult<()> {
    if self.invalid {
      self.rebuild().await?;
    }
    let first = match &mut self.source {
      NotifySource::Fanout(rx) => {
        let msg = rx
          .recv()
          .await
          .map_err(|_| AnydbPgServerError::State("notify fanout closed"))?;
        deliver_fanout_notify(&self.engine, msg);
        while let Ok(msg) = rx.try_recv() {
          deliver_fanout_notify(&self.engine, msg);
        }
        return Ok(());
      }
      NotifySource::Feed(cdc) => match cdc.next().await {
        Ok(Some(batch)) => batch,
        // A feed body that yields `None` has ended (a real feed only parks until
        // the next change or its own abort), so surface the state instead of
        // swallowing it: the driver sees a failed poll, backs off, and the next
        // poll rebuilds the stream from the last consumed checkpoint.
        Ok(None) => {
          self.invalid = true;
          return Err(AnydbPgServerError::State("notify feed ended"));
        }
        Err(err) => {
          // The stream is terminal: mark the listener invalid so the next poll
          // rebuilds it instead of waiting on a dead feed.
          self.invalid = true;
          return Err(err.into());
        }
      },
    };
    let mut saw_change = self.deliver_notify_batch(&first);
    saw_change |= self.drain_ready_feed().await?;
    if !saw_change {
      // Allow a background `BackgroundCdcFeed` poller one turn to advance past
      // any empty pre-buffered batches once the ready ring has been drained.
      yield_now().await;
      let _ = self.drain_ready_feed().await?;
    }
    Ok(())
  }
}

/// Builds the `SYS_NOTIFY_LOG` subscription of one cluster listener.
///
/// The listener only projects `SYS_NOTIFY_LOG` rows. Narrowing the range stops
/// every core from decoding user-row writes during a write burst.
fn notify_cfg(start: Tso) -> PipelineCfg {
  let mut cfg = PipelineCfg::new(EngineId::PG, start);
  cfg.old_value = false;
  cfg.filter_loop = false;
  cfg.with_key_range(
    table_boundary(SYS_NOTIFY_LOG),
    table_boundary(SYS_NOTIFY_LOG.saturating_add(1)),
  )
}
