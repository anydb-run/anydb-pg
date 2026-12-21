//! Inbound transaction lifecycle, staged HNSW/GIN writes, triggers and savepoints.

use anydb_base::{LeaseOwnerId, RawUsageDelta, TimeoutBudget, now_ms};
use anydb_catalog::{SubLease, sub_lease_key};
use anydb_kv::{KvClient, KvError};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::Error as StoreError;
use hio::sync::Mutex;
use log::warn;

use super::{
  CopyCommitTarget, EmbedInboundSink, EngineCtx, GinDocAllocator, GinOp, GinWriteCtx, Handle,
  PendingCommit, Rc, ReplError, ReplResult, SessionIdentity, SqlTxn, SqlTxnCfg, TiKvGinStore,
  Tier2State, copy_cursor_key, decode_copy_cursor, pending::PendingResolution, tso_physical_ms,
};
use crate::{
  engine::SubscriptionSyncState,
  sql::dml_host::{
    HnswRowStage, HnswUsageCtx, ReplTriggerRunner, flush_hnsw, replay_hnsw_intent_li,
  },
};

/// Savepoint name covering one replicated row's staged index mutations.
const ROW_SAVEPOINT: &str = "repl_row";
/// Key suffix of the durable side-effect record of an undetermined commit.
const PENDING_RECOVERY_SUFFIX: &[u8] = b"pusg";
/// Wire version of the durable pending side-effect record.
const PENDING_RECOVERY_WIRE_VER: u8 = 1;

/// Usage and HNSW flush context applied once an undetermined commit landed.
struct PendingRecovery {
  pending: PendingCommit,
  usage: RawUsageDelta,
  had_hnsw: bool,
}

fn pending_recovery_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(sync_key.len() + PENDING_RECOVERY_SUFFIX.len());
  key.extend_from_slice(sync_key);
  key.extend_from_slice(PENDING_RECOVERY_SUFFIX);
  key
}

impl PendingRecovery {
  fn encode(&self) -> Vec<u8> {
    let pending = self.pending.encode();
    let mut out = Vec::with_capacity(5 + pending.len() + 41);
    out.push(PENDING_RECOVERY_WIRE_VER);
    out.extend_from_slice(&(pending.len() as u32).to_be_bytes());
    out.extend_from_slice(&pending);
    out.extend_from_slice(&self.usage.read_row_cnt.to_be_bytes());
    out.extend_from_slice(&self.usage.write_row_cnt.to_be_bytes());
    out.extend_from_slice(&self.usage.storage_byte_delta.to_be_bytes());
    out.extend_from_slice(&self.usage.read_byte.to_be_bytes());
    out.extend_from_slice(&self.usage.write_byte.to_be_bytes());
    out.push(u8::from(self.had_hnsw));
    out
  }

  fn decode(raw: &[u8]) -> Result<Self, &'static str> {
    if raw.first().copied() != Some(PENDING_RECOVERY_WIRE_VER) {
      return Err("unsupported pending recovery version");
    }
    let len = raw
      .get(1..5)
      .and_then(|bytes| bytes.try_into().ok())
      .map(u32::from_be_bytes)
      .ok_or("truncated pending recovery length")? as usize;
    let pending_end = 5_usize
      .checked_add(len)
      .ok_or("pending recovery length overflow")?;
    let pending_raw = raw
      .get(5..pending_end)
      .ok_or("truncated pending recovery payload")?;
    let pending = PendingCommit::decode(pending_raw)?;
    let tail = raw
      .get(pending_end..)
      .ok_or("truncated pending recovery payload")?;
    if tail.len() != 41 {
      return Err("invalid pending recovery payload length");
    }
    let usage = RawUsageDelta {
      read_row_cnt: u64::from_be_bytes(tail[0..8].try_into().map_err(|_| "usage width")?),
      write_row_cnt: u64::from_be_bytes(tail[8..16].try_into().map_err(|_| "usage width")?),
      storage_byte_delta: i64::from_be_bytes(tail[16..24].try_into().map_err(|_| "usage width")?),
      read_byte: u64::from_be_bytes(tail[24..32].try_into().map_err(|_| "usage width")?),
      write_byte: u64::from_be_bytes(tail[32..40].try_into().map_err(|_| "usage width")?),
    };
    let had_hnsw = match tail[40] {
      0 => false,
      1 => true,
      _ => return Err("invalid pending recovery HNSW marker"),
    };
    Ok(Self {
      pending,
      usage,
      had_hnsw,
    })
  }
}

/// Whether a failed commit may still have landed and must be probed.
fn commit_outcome_unknown(err: &StoreError) -> bool {
  match err {
    StoreError::Kv(
      KvError::Timeout(_)
      | KvError::Undetermined
      | KvError::RegionError(_)
      | KvError::Grpc(_)
      | KvError::Flow(_)
      | KvError::Base(_),
    )
    | StoreError::Timeout(_)
    | StoreError::Base(_) => true,
    _ => false,
  }
}

/// Persistent trigger capability attached to one inbound sink.
pub(super) struct TriggerCfg<B: KvClient> {
  pub(super) engine: Rc<EngineCtx<B>>,
  pub(super) auth: SessionIdentity,
  pub(super) session_id: u64,
}

impl<B: KvClient> EmbedInboundSink<B> {
  /// HNSW registry consulted for staged row mutations.
  fn hnsw_tier2(&self) -> &Tier2State<B> {
    match &self.trigger_cfg {
      Some(cfg) => &cfg.engine.tier2,
      None => &self.tier2,
    }
  }

  /// Stages one row's HNSW mutations in the active inbound transaction buffer.
  pub(super) fn stage_hnsw(&self, stage: HnswRowStage<'_>) {
    let buffer = Rc::clone(&self.hnsw_pending);
    buffer.borrow_mut().stage_row(self.hnsw_tier2(), stage);
  }

  pub(super) async fn begin_txn(&self, txn_source: u64) -> ReplResult<SqlTxn<B>> {
    // The inbound transaction stays open for the whole source transaction, so
    // a statement-scale deadline would abort a healthy apply that simply
    // carried more work than the default allows. The subscriber apply loop owns
    // progress and cancellation; the storage transaction itself gets no
    // synthetic deadline.
    let cfg = SqlTxnCfg::new()
      .with_txn_source(txn_source)
      .with_budget(TimeoutBudget::empty());
    let mut txn = SqlTxn::begin(self.backend.clone(), cfg)
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    txn.attach_txid_allocator(Rc::clone(&self.txid_alloc));
    Ok(txn)
  }

  async fn start_trigger_runner(&mut self, txn: Rc<Mutex<SqlTxn<B>>>) -> ReplResult<()> {
    let Some(cfg) = self.trigger_cfg.as_ref() else {
      self.trigger = None;
      return Ok(());
    };
    let engine = Rc::clone(&cfg.engine);
    let auth = cfg.auth.clone();
    let session_id = cfg.session_id;
    let runner = ReplTriggerRunner::new(engine, auth, txn, self.repl_role, session_id)
      .await
      .map_err(ReplError::Hook)?;
    self.trigger = Some(runner);
    Ok(())
  }

  pub(super) async fn ensure_txn_rc(&mut self) -> ReplResult<Rc<Mutex<SqlTxn<B>>>> {
    if self.active_txn.is_none() {
      let txn = Rc::new(Mutex::new(self.begin_txn(self.txn_source).await?));
      self.active_txn = Some(Rc::clone(&txn));
      if let Err(err) = self.start_trigger_runner(Rc::clone(&txn)).await {
        self.active_txn = None;
        let _ = txn.lock().await.rollback().await;
        return Err(err);
      }
    }
    self
      .active_txn
      .as_ref()
      .map(Rc::clone)
      .ok_or_else(|| ReplError::Hook(String::from("missing inbound transaction")))
  }

  /// Applies one staged GIN mutation to the active inbound transaction.
  pub(super) async fn apply_gin_op(&mut self, op: Option<GinOp>) -> ReplResult<()> {
    let Some(op) = op else {
      return Ok(());
    };
    self.apply_gin_op_li(vec![op]).await
  }

  /// Applies a batch of staged GIN mutations to the active inbound transaction.
  pub(super) async fn apply_gin_op_li(&mut self, op_li: Vec<GinOp>) -> ReplResult<()> {
    if op_li.is_empty() {
      return Ok(());
    }
    let txn_rc = self.ensure_txn_rc().await?;
    let ts = self
      .backend
      .tso()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    let mut table_id_li = Vec::new();
    for op in &op_li {
      let table_id = match op {
        GinOp::Upsert { table_id, .. } | GinOp::Delete { table_id, .. } => *table_id,
      };
      if !table_id_li.contains(&table_id) {
        table_id_li.push(table_id);
      }
    }
    let mut txn = txn_rc.lock().await;
    if let Some(cfg) = &self.trigger_cfg {
      for table_id in table_id_li {
        cfg.engine.track_gin_sidecars(&mut txn, table_id);
      }
    }
    let Self {
      tier2,
      auto_id,
      org_id,
      db_id,
      ..
    } = self;
    let budget = txn.budget();
    let mut store = TiKvGinStore::new(&mut *txn);
    let alloc = GinDocAllocator::new(auto_id.as_ref());
    let ctx = GinWriteCtx {
      org_id: *org_id,
      db_id: *db_id,
      tso_ms: tso_physical_ms(ts),
      budget,
    };
    tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))
  }

  /// Allocates one synthetic physical row handle for a primary-key-less insert.
  pub(super) async fn alloc_row_id(&self) -> ReplResult<Handle> {
    let budget = TimeoutBudget::empty();
    let id = if let Some(alloc) = &self.row_id_alloc {
      alloc
        .next_row_id(self.org_id, self.db_id, now_ms(), budget)
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?
    } else if let Some(cfg) = &self.trigger_cfg {
      cfg
        .engine
        .alloc_row_id(self.org_id, self.db_id, budget)
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?
    } else {
      return Err(ReplError::Hook(String::from(
        "inbound sink has no synthetic row id allocator",
      )));
    };
    Ok(Handle::Int(id))
  }

  pub(super) async fn push_row_savepoint(
    &mut self,
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<bool> {
    self.hnsw_pending.borrow_mut().savepoint(ROW_SAVEPOINT);
    let Some(runner) = runner.as_mut() else {
      return Ok(false);
    };
    if let Err(err) = runner.push_row_savepoint().await {
      let mut pending = self.hnsw_pending.borrow_mut();
      pending.rollback_to(ROW_SAVEPOINT);
      pending.release(ROW_SAVEPOINT);
      return Err(ReplError::Hook(err));
    }
    Ok(true)
  }

  pub(super) async fn finish_row_savepoint(
    &mut self,
    runner: &mut Option<ReplTriggerRunner<B>>,
    saved: bool,
    outcome: ReplResult<()>,
  ) -> ReplResult<()> {
    {
      let mut pending = self.hnsw_pending.borrow_mut();
      match &outcome {
        Ok(()) => pending.release(ROW_SAVEPOINT),
        Err(_) => {
          pending.rollback_to(ROW_SAVEPOINT);
          pending.release(ROW_SAVEPOINT);
        }
      }
    }
    if let Some(runner) = runner.as_mut()
      && saved
    {
      match &outcome {
        Ok(()) => {
          runner
            .release_row_savepoint()
            .await
            .map_err(ReplError::Hook)?;
        }
        Err(_) => {
          let _ = runner.rollback_row_savepoint().await;
        }
      }
    }
    outcome
  }

  pub(super) async fn begin_inbound(&mut self, txn_source: u64) -> ReplResult<()> {
    self.ensure_pending_loaded().await?;
    if self.pending_commit.is_some() {
      match self.try_resolve_pending_commit().await? {
        PendingResolution::Undetermined => {
          return Err(ReplError::Protocol(
            "previous inbound commit is undetermined".into(),
          ));
        }
        PendingResolution::Committed => {
          self.settle_pending_commit_recovery().await?;
        }
        PendingResolution::RolledBack => {
          self.settle_pending_commit_recovery().await?;
        }
      }
    }
    if self.active_txn.is_some() {
      return Err(ReplError::Protocol(
        "inbound transaction started before the previous one committed".into(),
      ));
    }
    self.txn_source = txn_source;
    self.trigger = None;
    self.hnsw_pending.borrow_mut().clear();
    self.clear_copy_pending();
    let mut txn = self.begin_txn(txn_source).await?;
    if let Some(ctx) = self.sub_sync.as_ref() {
      // The subscription sync row is the fixed primary lock of every inbound
      // transaction, so an undetermined commit can always be probed through it.
      let key = ctx.key.clone();
      let encoded = ctx.committed.encode();
      txn
        .put(&key, &encoded)
        .map_err(|err| ReplError::Backend(err.to_string()))?;
    }
    let txn = Rc::new(Mutex::new(txn));
    self.active_txn = Some(Rc::clone(&txn));
    if let Err(err) = self.start_trigger_runner(Rc::clone(&txn)).await {
      self.active_txn = None;
      let _ = txn.lock().await.rollback().await;
      self.restore_sync_state();
      return Err(err);
    }
    Ok(())
  }

  /// Fences the commit on the distributed subscription owner lease snapshot.
  pub(crate) async fn fence_subscription_commit(
    &mut self,
    slot_id: u64,
    owner_id: LeaseOwnerId,
  ) -> ReplResult<()> {
    let Some(txn_rc) = self.active_txn.as_ref().map(Rc::clone) else {
      return Ok(());
    };
    let lease_key = sub_lease_key(self.org_id.get(), self.db_id.get(), slot_id);
    let res: ReplResult<()> = async {
      let mut txn = txn_rc.lock().await;
      let raw = txn
        .get(&lease_key)
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))?;
      let Some(raw) = raw else {
        let _ = txn.rollback().await;
        return Err(ReplError::Hook(String::from(
          "subscription owner lease is missing",
        )));
      };
      let lease = SubLease::decode(&raw).map_err(|err| ReplError::Hook(err.to_string()))?;
      if lease.slot_id != slot_id || lease.owner_id != owner_id {
        let _ = txn.rollback().await;
        return Err(ReplError::Hook(String::from(
          "subscription owner lease no longer belongs to this worker",
        )));
      }
      txn
        .lock_with_assertion(&lease_key, Assertion::Exist)
        .map_err(|err| ReplError::Backend(err.to_string()))?;
      Ok(())
    }
    .await;
    if res.is_err() {
      self.active_txn = None;
    }
    res
  }

  async fn apply_pending_side_effects(
    &mut self,
    start_ts: u64,
    usage_delta: RawUsageDelta,
    had_hnsw: bool,
  ) -> ReplResult<()> {
    if let Some(meter) = self.usage_meter.as_ref() {
      meter(
        self.org_id,
        self.db_id,
        tso_physical_ms(start_ts) / anydb_usage::HOUR_MS,
        usage_delta,
      );
    }
    let trigger = self.trigger_cfg.as_ref().map(|cfg| {
      if self.usage_meter.is_none() {
        cfg
          .engine
          .record_txn_usage(&usage_delta, &cfg.auth, start_ts);
      }
      (Rc::clone(&cfg.engine), cfg.auth.org_id, cfg.auth.db_id)
    });
    let Some((engine, org_id, db_id)) = trigger else {
      self.hnsw_pending.borrow_mut().clear();
      return Ok(());
    };
    if self.hnsw_pending.borrow().is_empty() {
      if had_hnsw {
        replay_hnsw_intent_li(engine.as_ref(), org_id, db_id, TimeoutBudget::empty())
          .await
          .map_err(|err| ReplError::Hook(err.message.to_string()))?;
      }
      return Ok(());
    }
    let usage = HnswUsageCtx { org_id, db_id };
    let flush_res = flush_hnsw(
      engine.as_ref(),
      &self.hnsw_pending,
      usage,
      Some(start_ts),
      TimeoutBudget::empty(),
    )
    .await;
    self.hnsw_pending.borrow_mut().clear();
    flush_res.map_err(|err| ReplError::Hook(err.message.to_string()))
  }

  async fn persist_pending_recovery(
    &self,
    usage_delta: RawUsageDelta,
    had_hnsw: bool,
  ) -> ReplResult<()> {
    let Some(sync_key) = self.sync_key() else {
      return Ok(());
    };
    let Some(pending) = self.pending_commit.as_ref() else {
      return Ok(());
    };
    let recovery = PendingRecovery {
      pending: pending.clone(),
      usage: usage_delta,
      had_hnsw,
    };
    let key = pending_recovery_key(&sync_key);
    let raw = recovery.encode();
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.put(&key, &raw) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    Ok(())
  }

  async fn clear_pending_recovery_row(&self, key: &[u8]) -> ReplResult<()> {
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.delete(key) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    Ok(())
  }

  async fn recovery_confirmed(
    &self,
    sync_key: &[u8],
    recovery: &PendingRecovery,
  ) -> ReplResult<bool> {
    if let Some(copy) = &recovery.pending.copy {
      let cursor_key = copy_cursor_key(sync_key, &copy.schema, &copy.table);
      let raw = self
        .leader_get_li(&[cursor_key])
        .await?
        .into_iter()
        .next()
        .flatten();
      let cursor = match raw.as_deref() {
        Some(bytes) => decode_copy_cursor(bytes).map_err(|msg| ReplError::Hook(msg.to_owned()))?,
        None => 0,
      };
      if cursor >= copy.next {
        return Ok(true);
      }
    }
    let sync_raw = self
      .leader_get_li(&[sync_key.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    recovery
      .pending
      .sync_confirmed(sync_raw.as_deref())
      .map_err(|msg| ReplError::Hook(msg.to_owned()))
  }

  pub(crate) async fn settle_pending_commit_recovery(&mut self) -> ReplResult<()> {
    let Some(sync_key) = self.sync_key() else {
      return Ok(());
    };
    let key = pending_recovery_key(&sync_key);
    let raw = self
      .leader_get_li(&[key.clone()])
      .await?
      .into_iter()
      .next()
      .flatten();
    let Some(raw) = raw else {
      return Ok(());
    };
    let recovery = PendingRecovery::decode(&raw)
      .map_err(|msg| ReplError::Hook(format!("corrupt pending recovery row: {msg}")))?;
    if self.recovery_confirmed(&sync_key, &recovery).await? {
      if let Err(err) = self
        .apply_pending_side_effects(recovery.pending.start_ts, recovery.usage, recovery.had_hnsw)
        .await
      {
        return Err(err);
      }
    } else {
      self.hnsw_pending.borrow_mut().clear();
    }
    self.clear_pending_recovery_row(&key).await?;
    Ok(())
  }

  pub(super) async fn commit_inbound(&mut self, end_lsn: u64) -> ReplResult<()> {
    if let Some(mut runner) = self.trigger.take() {
      runner.fire_deferred().await.map_err(ReplError::Hook)?;
      let gin_li = runner.take_gin_pending();
      if !gin_li.is_empty() {
        self.apply_gin_op_li(gin_li).await?;
      }
    }
    let txn_rc = match self.active_txn.take() {
      Some(txn_rc) => txn_rc,
      None => {
        self.hnsw_pending.borrow_mut().clear();
        return Err(ReplError::Protocol(
          "commit without an open inbound transaction".into(),
        ));
      }
    };
    {
      let mut txn = txn_rc.lock().await;
      let start_ts = txn.start_ts();
      let sync_before = self
        .sub_sync
        .as_ref()
        .map(|ctx| (ctx.committed.applied_lsn, ctx.committed.encode()));
      let put_res = if let Some(ctx) = self.sub_sync.as_mut() {
        ctx.state.applied_lsn = ctx.state.applied_lsn.max(end_lsn);
        let key = ctx.key.clone();
        let encoded = ctx.state.encode();
        txn.put(&key, &encoded)
      } else {
        Ok(())
      };
      let mut copy_commit = None;
      let mut copy_target = None;
      let copy_put_res = if let Some(ctx) = self.copy_ctx.as_ref()
        && ctx.pending > 0
      {
        let next = ctx.committed.saturating_add(ctx.pending);
        copy_commit = Some(next);
        copy_target = Some(CopyCommitTarget {
          schema: ctx.schema.clone(),
          table: ctx.table.clone(),
          next,
        });
        match self.sub_sync.as_ref() {
          Some(sub) => {
            let key = copy_cursor_key(&sub.key, &ctx.schema, &ctx.table);
            txn.put(&key, &next.to_be_bytes())
          }
          None => Ok(()),
        }
      } else {
        Ok(())
      };
      if let Err(err) = put_res.and(copy_put_res) {
        let _ = txn.rollback().await;
        drop(txn);
        self.hnsw_pending.borrow_mut().clear();
        self.restore_sync_state();
        self.clear_copy_pending();
        return Err(ReplError::Backend(err.to_string()));
      }
      let hnsw_stage = {
        let pending = self.hnsw_pending.borrow();
        if pending.is_empty() {
          Ok(())
        } else {
          pending.stage_intent_li(&mut txn, self.org_id, self.db_id, start_ts)
        }
      };
      if let Err(err) = hnsw_stage {
        let _ = txn.rollback().await;
        drop(txn);
        self.hnsw_pending.borrow_mut().clear();
        self.restore_sync_state();
        self.clear_copy_pending();
        return Err(ReplError::Backend(err.to_string()));
      }
      let had_hnsw = !self.hnsw_pending.borrow().is_empty();
      let commit_res = txn.commit().await;
      let outcome = match commit_res {
        Ok(outcome) => {
          drop(txn);
          if let Some(ctx) = self.sub_sync.as_mut() {
            ctx.committed = ctx.state.clone();
          }
          if let Some(next) = copy_commit
            && let Some(ctx) = self.copy_ctx.as_mut()
          {
            ctx.committed = next;
            ctx.pending = 0;
          }
          outcome
        }
        Err(err) => {
          let undetermined = commit_outcome_unknown(&err);
          if undetermined {
            let (before_lsn, before_raw) = match sync_before {
              Some((lsn, raw)) => (lsn, Some(raw)),
              None => (end_lsn, None),
            };
            let (expected_lsn, expected_raw) = match self.sub_sync.as_ref() {
              Some(ctx) => (ctx.state.applied_lsn, ctx.state.encode()),
              None => (end_lsn, SubscriptionSyncState::default().encode()),
            };
            let pending_usage = txn.usage_pending();
            drop(txn);
            self.restore_sync_state();
            self.clear_copy_pending();
            self.pending_commit = Some(PendingCommit {
              start_ts,
              before_lsn,
              expected_lsn,
              before_raw,
              expected_raw,
              copy: copy_target,
              persisted: false,
            });
            // Keep the transaction handle so the undetermined identity stays
            // pinned until the durable sync row proves its decision.
            self.active_txn = Some(Rc::clone(&txn_rc));
            drop(txn_rc);
            match self.try_resolve_pending_commit().await {
              Ok(PendingResolution::Committed) => {
                self
                  .apply_pending_side_effects(start_ts, pending_usage, had_hnsw)
                  .await?;
                return Ok(());
              }
              Ok(PendingResolution::RolledBack) => {
                self.hnsw_pending.borrow_mut().clear();
                return Err(ReplError::Backend(err.to_string()));
              }
              Ok(PendingResolution::Undetermined) => {
                match self.persist_pending_commit().await {
                  Ok(()) => {
                    if let Err(persist_err) =
                      self.persist_pending_recovery(pending_usage, had_hnsw).await
                    {
                      warn!("subscription pending recovery persist failed: {persist_err}");
                    }
                  }
                  Err(persist_err) => {
                    warn!("subscription pending commit persist failed: {persist_err}");
                  }
                }
                self.hnsw_pending.borrow_mut().clear();
                return Err(ReplError::Backend(err.to_string()));
              }
              Err(resolve_err) => {
                match self.persist_pending_commit().await {
                  Ok(()) => {
                    if let Err(persist_err) =
                      self.persist_pending_recovery(pending_usage, had_hnsw).await
                    {
                      warn!("subscription pending recovery persist failed: {persist_err}");
                    }
                  }
                  Err(persist_err) => {
                    warn!("subscription pending commit persist failed: {persist_err}");
                  }
                }
                self.hnsw_pending.borrow_mut().clear();
                return Err(ReplError::Backend(resolve_err.to_string()));
              }
            }
          }
          // A failed commit may already have staged pessimistic row locks;
          // roll back explicitly so a retry can acquire them again.
          let _ = txn.rollback().await;
          drop(txn);
          self.hnsw_pending.borrow_mut().clear();
          self.restore_sync_state();
          self.clear_copy_pending();
          return Err(ReplError::Backend(err.to_string()));
        }
      };
      if let Some(meter) = self.usage_meter.as_ref() {
        meter(
          self.org_id,
          self.db_id,
          tso_physical_ms(outcome.commit_ts) / anydb_usage::HOUR_MS,
          outcome.usage,
        );
      }
      if let Some(cfg) = &self.trigger_cfg {
        if self.usage_meter.is_none() {
          cfg
            .engine
            .record_txn_usage(&outcome.usage, &cfg.auth, outcome.commit_ts);
        }
        let usage = HnswUsageCtx {
          org_id: cfg.auth.org_id,
          db_id: cfg.auth.db_id,
        };
        let flush_res = flush_hnsw(
          cfg.engine.as_ref(),
          &self.hnsw_pending,
          usage,
          Some(start_ts),
          TimeoutBudget::empty(),
        )
        .await;
        self.hnsw_pending.borrow_mut().clear();
        flush_res.map_err(|err| ReplError::Hook(err.message.to_string()))?;
      } else {
        self.hnsw_pending.borrow_mut().clear();
      }
    }
    Ok(())
  }

  pub(super) async fn abort_inbound(&mut self) -> ReplResult<()> {
    self.trigger = None;
    self.hnsw_pending.borrow_mut().clear();
    if self.pending_commit.is_some() {
      // Never roll back an undetermined transaction: its primary may already
      // have committed and rolling back secondaries would tear it apart.
      self.restore_sync_state();
      self.clear_copy_pending();
      return Ok(());
    }
    let rollback_res = if let Some(txn_rc) = self.active_txn.as_ref() {
      txn_rc
        .lock()
        .await
        .rollback()
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))
    } else {
      Ok(())
    };
    if rollback_res.is_ok() {
      // Release the handle only after rollback is confirmed so a retry before
      // reconnect can drive rollback again on the same transaction.
      let _ = self.active_txn.take();
    }
    self.restore_sync_state();
    self.clear_copy_pending();
    rollback_res
  }
}
