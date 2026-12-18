use std::mem::take;

use anydb_net::PID_NODE_MASK;
use anydb_pg_server::cluster::WireCancel;
use anydb_runtime::runtime::reopen_feed;

use super::*;

/// Node prefix owner of one listener, derived from the wire node pid.
fn local_node_id<B: KvClient>(engine: &EngineCtx<B>) -> u64 {
  node_id_of_pid(engine.node_pid_u32())
}

/// Builds the cancel-signal subscription of one compute node.
///
/// The feed is narrowed to the local node's prefix, so a core never wakes for
/// a signal addressed to a peer. `SYS_CANCEL_SIGNAL` keys carry the target node
/// first, which makes the prefix bound exact.
fn cancel_cfg(start: Tso, local_node: u64) -> CdcResult<PipelineCfg> {
  let begin = cancel_signal_prefix(local_node);
  let end = strinc(&begin).ok_or(AnydbCdcError::Aborted)?;
  let mut cfg = PipelineCfg::new(EngineKind::Pg, start);
  cfg.old_value = false;
  cfg.filter_loop = false;
  Ok(cfg.with_key_range(begin, end))
}

/// One cross-node cancel-signal listener fed by `SYS_CANCEL_SIGNAL`.
pub struct EmbedCancelListener<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed> {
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
  /// Ordered change stream of the local node prefix.
  cdc: RuntimeCdcFeed<S>,
  /// Last commit timestamp fully consumed from the stream.
  checkpoint: Tso,
  /// Whether a terminal stream failure still has to be rebuilt.
  invalid: bool,
  /// Whether the startup catch-up scan already ran.
  started: bool,
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>> EmbedCancelListener<B, S> {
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
      cdc,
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
    let cfg = cancel_cfg(self.checkpoint, local_node_id(&self.engine))
      .map_err(|_| AnydbPgServerError::State("cancel signal range failed"))?;
    self.cdc = reopen_feed(
      "cancel signal",
      &self.engine.backend,
      &self.engine.store.keyspace,
      cfg,
    )
    .map_err(|_| AnydbPgServerError::State("cancel signal pipeline failed"))?;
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
    let end = strinc(&begin).ok_or(AnydbPgServerError::State(
      "cancel signal prefix is not incrementable",
    ))?;
    let pair_li = self
      .engine
      .catalog
      .kv
      .backend()
      .scan(ScanReq {
        begin,
        end,
        limit: u32::MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_catalog".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal scan failed"))?;
    let mut delete_li = Vec::new();
    for (key, raw) in pair_li {
      self.apply_signal(key, &raw, now_ms, &mut delete_li);
    }
    let deleted = !delete_li.is_empty();
    if deleted {
      self
        .engine
        .catalog
        .kv
        .delete_raw_li(&delete_li, TimeoutBudget::empty())
        .await
        .map_err(|_| AnydbPgServerError::State("cancel signal delete failed"))?;
    }
    Ok(deleted)
  }

  /// Applies one decoded or corrupt signal row, recording the rows to reclaim.
  fn apply_signal(&mut self, key: Vec<u8>, raw: &[u8], now_ms: u64, delete_li: &mut Vec<Vec<u8>>) {
    let Ok(signal) = CancelSignal::decode(raw) else {
      // A corrupt row can never become actionable, so it is reclaimed too.
      delete_li.push(key);
      return;
    };
    if !signal.is_live(now_ms) {
      delete_li.push(key);
      return;
    }
    let node_pid = self.engine.node_pid_u32();
    // A node-wide broadcast belongs to every listener; a session signal is
    // claimed only by the listener core that allocated its wire pid.
    if signal.pid != node_pid
      && let Some(core) = self.core_id
      && !self.engine.owns_wire_pid(core, signal.pid)
    {
      return;
    }
    if signal.pid == node_pid {
      // A broadcast has no session secret, so only a trusted in-process signal
      // may abort every backend; an unauthenticated wire broadcast is
      // malicious and reclaimed.
      if !signal.admits(signal.pid, None) {
        delete_li.push(key);
        return;
      }
      self
        .pid_li
        .extend(self.engine.cancel_node_backend_li(signal.reason));
      delete_li.push(key);
      return;
    }
    match signal.auth {
      CancelAuth::Trusted => {
        if self.engine.cancel_backend_with(signal.pid, signal.reason) {
          self.pid_li.push(signal.pid);
          // A trusted signal is spent only once it reached an active or parked
          // session. An unmatched pid may belong to a session that is still
          // registering, so the row is kept and retried until its TTL expires.
          delete_li.push(key);
        }
      }
      CancelAuth::WireSecret(wire) => {
        // A wire signal is verified by the protocol server, which owns the
        // active registry and the idle cancel table. It stays single-track
        // here and is consumed exactly once by the listener owning the pid, so
        // a forged secret never aborts a real session.
        self.wire_li.push(WireCancel {
          pid: signal.pid,
          secret: wire,
        });
        delete_li.push(key);
      }
    }
  }

  /// Blocks on the next ordered change batch of the local node prefix.
  async fn wait_batch(&mut self) -> ServerResult<()> {
    let Some(batch) = self.cdc.next().await? else {
      // The feed body ended: report the terminal state so the driver backs off
      // and the next poll rebuilds from the last consumed checkpoint instead
      // of treating the ended stream as a completed quiet poll.
      return Err(AnydbPgServerError::State("cancel signal feed ended"));
    };
    self.checkpoint = self.checkpoint.max(batch.resolved_ts);
    let ts = self
      .engine
      .store
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let now_ms = tso_physical_ms(ts);
    let prefix = cancel_signal_prefix(local_node_id(&self.engine));
    let mut delete_li = Vec::new();
    for change in &batch.change_li {
      if change.op != ChangeOp::Put {
        continue;
      }
      let Some(value) = change.value.as_deref() else {
        continue;
      };
      if !change.key.starts_with(&prefix) {
        continue;
      }
      self.apply_signal(change.key.clone(), value, now_ms, &mut delete_li);
    }
    if !delete_li.is_empty() {
      self
        .engine
        .catalog
        .kv
        .delete_raw_li(&delete_li, TimeoutBudget::empty())
        .await
        .map_err(|_| AnydbPgServerError::State("cancel signal delete failed"))?;
    }
    Ok(())
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>> CancelListenerSpi for EmbedCancelListener<B, S> {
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

impl<B: KvClient, S: CdcFeedSpi> EmbedClusterHook<B, S> {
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
  pub(crate) fn register<B: KvClient>(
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
  pub(crate) fn take_cancelled<B: KvClient>(&mut self, engine: &EngineCtx<B>, pid: u32) -> bool {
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
  pub(crate) fn rebind<B: KvClient>(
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
/// One node-level notification listener fed by the `SYS_NOTIFY_LOG` CDC stream.
pub struct EmbedNotifyListener<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed> {
  engine: Rc<EngineCtx<B>>,
  cdc: RuntimeCdcFeed<S>,
  /// Last commit timestamp fully consumed from the stream.
  checkpoint: Tso,
  /// Whether a terminal stream failure still has to be rebuilt.
  invalid: bool,
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>> EmbedNotifyListener<B, S> {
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
      cdc,
      checkpoint: start,
      invalid: false,
    })
  }

  /// Reopens the dead notification stream from the last consumed checkpoint.
  async fn rebuild(&mut self) -> ServerResult<()> {
    self.cdc = reopen_feed(
      "notify",
      &self.engine.backend,
      &self.engine.store.keyspace,
      notify_cfg(self.checkpoint),
    )
    .map_err(|_| AnydbPgServerError::State("notify pipeline failed"))?;
    self.invalid = false;
    Ok(())
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>> NotifyListenerSpi for EmbedNotifyListener<B, S> {
  async fn poll(&mut self) -> ServerResult<()> {
    if self.invalid {
      self.rebuild().await?;
    }
    let batch = match self.cdc.next().await {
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
    };
    self.checkpoint = self.checkpoint.max(batch.resolved_ts);
    for change in &batch.change_li {
      if change.op != ChangeOp::Put {
        continue;
      }
      let Some(value) = change.value.as_deref() else {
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
    Ok(())
  }
}

/// Builds the `SYS_NOTIFY_LOG` subscription of one cluster listener.
///
/// The listener only projects `SYS_NOTIFY_LOG` rows. Narrowing the range stops
/// every core from decoding user-row writes during a write burst.
fn notify_cfg(start: Tso) -> PipelineCfg {
  let mut cfg = PipelineCfg::new(EngineKind::Pg, start);
  cfg.old_value = false;
  cfg.filter_loop = false;
  cfg.with_key_range(
    table_boundary(SYS_NOTIFY_LOG),
    table_boundary(SYS_NOTIFY_LOG.saturating_add(1)),
  )
}
