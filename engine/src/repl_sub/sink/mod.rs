//! Inbound apply sink backed by one core TiKV client.

use anydb_base::{TableId, TimeoutBudget, UserId};
use anydb_kv::KvClient;
use anydb_trigger::{Action, Event, RowImage, Timing};
use hio::sync::Mutex;
use row::image_of_pairs;

use super::*;
use crate::{
  engine::{SubTablePhase, SubscriptionSyncState},
  sql::dml_host::{
    HnswBuffer, HnswRowStage, HnswUsageCtx, ReplTriggerRunner, clear_hnsw_intent_li, flush_hnsw,
  },
};

mod apply;
mod row;

/// Savepoint name covering one replicated row's staged index mutations.
const ROW_SAVEPOINT: &str = "repl_row";

/// Persistent trigger capability attached to one inbound sink.
struct TriggerCfg<B: KvClient> {
  engine: Rc<EngineCtx<B>>,
  auth: SessionIdentity,
  session_id: u64,
}

/// Storage binding of one inbound replication sink.
pub struct InboundSinkStorage<B: KvClient = TiKvClient> {
  /// Storage backend of the target database.
  pub backend: B,
}

/// Durable subscription cursor and table phases bound to one inbound sink.
struct SubSyncCtx {
  /// Raw key of the persisted subscription sync row.
  key: Vec<u8>,
  /// Pending state advanced by the open transaction.
  state: SubscriptionSyncState,
  /// State already committed to storage.
  committed: SubscriptionSyncState,
}

/// Applies replicated changes from a remote publisher straight into local
/// [`TableStore`] with `txn_source = REPL_INBOUND_SOURCE` for loop avoidance.
pub struct EmbedInboundSink<B: KvClient = TiKvClient> {
  backend: B,
  dir: Rc<RefCell<OrgCatalog>>,
  org_id: OrgId,
  db_id: DatabaseId,
  active_txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  txn_source: u64,
  oid_map: DynamicOidMap,
  rel_table: HashMap<u32, InboundRelation>,
  last_rel: Option<InboundRelation>,
  tier2: Tier2State<B>,
  auto_id: Rc<AutoIdCache<B>>,
  /// HNSW graph mutations staged until the inbound transaction commits.
  hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Replication-role filter applied to inbound trigger firing.
  repl_role: ReplRole,
  /// Trigger-capable engine binding, when row triggers must fire.
  trigger_cfg: Option<TriggerCfg<B>>,
  /// Trigger host of the active inbound transaction.
  trigger: Option<ReplTriggerRunner<B>>,
  /// Durable subscription sync state updated atomically with inbound commits.
  sub_sync: Option<SubSyncCtx>,
}

impl<B: KvClient> Drop for EmbedInboundSink<B> {
  fn drop(&mut self) {
    if let Some(cfg) = &self.trigger_cfg {
      cfg.engine.tier2.drop_session(cfg.session_id);
    }
  }
}

impl<B: KvClient> EmbedInboundSink<B> {
  /// Creates an inbound sink targeting one `(org_id, db_id)` database.
  #[must_use]
  pub fn new(
    storage: InboundSinkStorage<B>,
    dir: Rc<RefCell<OrgCatalog>>,
    org_id: OrgId,
    db_id: DatabaseId,
    auto_id: Rc<AutoIdCache<B>>,
  ) -> Self {
    Self {
      backend: storage.backend,
      dir,
      org_id,
      db_id,
      active_txn: None,
      txn_source: REPL_INBOUND_SOURCE,
      oid_map: DynamicOidMap::new(),
      rel_table: HashMap::default(),
      last_rel: None,
      tier2: Tier2State::new(),
      auto_id,
      hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
      repl_role: ReplRole::Origin,
      trigger_cfg: None,
      trigger: None,
      sub_sync: None,
    }
  }

  /// Enables `ENABLE REPLICA`/`ENABLE ALWAYS`/`ENABLE ORIGIN` row triggers through
  /// the shared engine trigger pipeline.
  #[must_use]
  pub fn with_trigger_host(mut self, engine: Rc<EngineCtx<B>>, auth: SessionIdentity) -> Self {
    let session_id = engine.tier2.new_session();
    self.trigger_cfg = Some(TriggerCfg {
      engine,
      auth,
      session_id,
    });
    self
  }

  /// Attaches shared `Tier2State` so inbound writes route partitions and update GIN indexes.
  #[must_use]
  pub fn with_tier2(mut self, tier2: Tier2State<B>) -> Self {
    self.tier2 = tier2;
    self
  }

  /// Replaces the dynamic extension OID lookup table (seeded from `pg_type`).
  pub fn set_oid_map(&mut self, oid_map: DynamicOidMap) {
    self.oid_map = oid_map;
  }

  /// Binds durable subscription synchronization state to this sink.
  ///
  /// Every subsequent inbound commit persists `state` in the same TiKV
  /// transaction as the replicated rows, so a committed apply can never lose
  /// its subscription cursor or table phase.
  #[must_use]
  pub fn with_subscription_sync(mut self, key: Vec<u8>, state: SubscriptionSyncState) -> Self {
    self.sub_sync = Some(SubSyncCtx {
      key,
      committed: state.clone(),
      state,
    });
    self
  }

  /// Current subscription sync state bound to this sink.
  #[must_use]
  pub fn subscription_sync(&self) -> Option<&SubscriptionSyncState> {
    self.sub_sync.as_ref().map(|ctx| &ctx.state)
  }

  /// Whether one table already completed its initial snapshot copy.
  #[must_use]
  pub fn is_table_copy_ready(&self, schema: &str, table: &str) -> bool {
    self
      .sub_sync
      .as_ref()
      .is_some_and(|ctx| ctx.state.is_table_ready(schema, table))
  }

  /// Marks one table as `DATA_COPY` before its snapshot copy starts.
  pub fn begin_table_copy(&mut self, schema: &str, table: &str) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx
        .state
        .set_table_phase(schema, table, SubTablePhase::DataCopy);
    }
  }

  /// Persists one table as `READY` after its snapshot copy completes.
  ///
  /// # Errors
  ///
  /// Returns the storage failure when the state row cannot be committed; the
  /// in-memory state then reverts to the last committed snapshot.
  pub async fn finish_table_copy(&mut self, schema: &str, table: &str) -> ReplResult<()> {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx
        .state
        .set_table_phase(schema, table, SubTablePhase::Ready);
    }
    self.persist_subscription_sync().await
  }

  /// Advances the applied publisher LSN, never moving it backwards.
  pub fn set_applied_lsn(&mut self, lsn: u64) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state.applied_lsn = ctx.state.applied_lsn.max(lsn);
    }
  }

  /// Clears table phases and the cursor before a new slot snapshot starts.
  pub fn reset_subscription_sync(&mut self) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state.applied_lsn = 0;
      ctx.state.reset_phases();
    }
  }

  /// Persists the current subscription sync state in its own transaction.
  ///
  /// # Errors
  ///
  /// Returns the storage failure when the state row cannot be committed.
  pub async fn persist_subscription_sync(&mut self) -> ReplResult<()> {
    let Some((key, encoded)) = self
      .sub_sync
      .as_ref()
      .map(|ctx| (ctx.key.clone(), ctx.state.encode()))
    else {
      return Ok(());
    };
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.put(&key, &encoded) {
      let _ = txn.rollback().await;
      self.restore_sync_state();
      return Err(ReplError::Backend(err.to_string()));
    }
    match txn.commit().await {
      Ok(_) => {
        if let Some(ctx) = self.sub_sync.as_mut() {
          ctx.committed = ctx.state.clone();
        }
        Ok(())
      }
      Err(err) => {
        self.restore_sync_state();
        Err(ReplError::Backend(err.to_string()))
      }
    }
  }

  /// Drops uncommitted sync advances back to the last committed snapshot.
  fn restore_sync_state(&mut self) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state = ctx.committed.clone();
    }
  }

  /// Advances the persisted subscription cursor without an open transaction.
  async fn persist_applied_lsn(&mut self, lsn: u64) -> ReplResult<()> {
    let changed = if let Some(ctx) = self.sub_sync.as_mut() {
      let next = ctx.state.applied_lsn.max(lsn);
      if next == ctx.state.applied_lsn {
        false
      } else {
        ctx.state.applied_lsn = next;
        true
      }
    } else {
      false
    };
    if changed {
      self.persist_subscription_sync().await?;
    }
    Ok(())
  }

  pub(crate) fn has_local_table(&self, name: &str) -> bool {
    self
      .dir
      .borrow()
      .table(self.org_id, self.db_id, name)
      .is_some()
  }

  /// HNSW registry consulted for staged row mutations.
  fn hnsw_tier2(&self) -> &Tier2State<B> {
    match &self.trigger_cfg {
      Some(cfg) => &cfg.engine.tier2,
      None => &self.tier2,
    }
  }

  /// Session holder charged for inbound HNSW sidecar rows.
  fn hnsw_owner(&self) -> Option<u64> {
    self
      .trigger_cfg
      .as_ref()
      .and_then(|cfg| cfg.auth.user_id.map(UserId::get))
  }

  /// Stages one row's HNSW mutations in the active inbound transaction buffer.
  pub(super) fn stage_hnsw(&self, stage: HnswRowStage<'_>) {
    let buffer = Rc::clone(&self.hnsw_pending);
    buffer.borrow_mut().stage_row(self.hnsw_tier2(), stage);
  }

  async fn begin_txn(&self, txn_source: u64) -> ReplResult<SqlTxn<B>> {
    // The inbound transaction stays open for the whole source transaction, so
    // a statement-scale deadline would abort a healthy apply that simply
    // carried more work than the default allows. The subscriber apply loop owns
    // progress and cancellation; the storage transaction itself gets no
    // synthetic deadline.
    let cfg = SqlTxnCfg::new()
      .with_txn_source(txn_source)
      .with_budget(TimeoutBudget::empty());
    SqlTxn::begin(self.backend.clone(), cfg)
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))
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

  async fn ensure_txn_rc(&mut self) -> ReplResult<Rc<Mutex<SqlTxn<B>>>> {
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
  async fn apply_gin_op(&mut self, op: Option<GinOp>) -> ReplResult<()> {
    let Some(op) = op else {
      return Ok(());
    };
    self.apply_gin_op_li(vec![op]).await
  }

  /// Applies a batch of staged GIN mutations to the active inbound transaction.
  async fn apply_gin_op_li(&mut self, op_li: Vec<GinOp>) -> ReplResult<()> {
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
      .map_err(ReplError::Hook)
  }

  async fn stored_image(
    &mut self,
    parent: &TableMeta,
    store: &TableStore,
    handle: &Handle,
  ) -> ReplResult<Option<RowImage>> {
    let txn_rc = self.ensure_txn_rc().await?;
    let mut txn = txn_rc.lock().await;
    let stored = store
      .get(&mut *txn, handle, &store.full_projection())
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok(stored.map(|pairs| image_of_pairs(parent, &pairs)))
  }

  async fn push_row_savepoint(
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

  async fn finish_row_savepoint(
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
}

impl<B: KvClient> InboundSink for EmbedInboundSink<B> {
  async fn begin(&mut self, txn_source: u64) -> ReplResult<()> {
    if self.active_txn.is_some() {
      return Err(ReplError::Protocol(
        "inbound transaction started before the previous one committed".into(),
      ));
    }
    self.txn_source = txn_source;
    self.trigger = None;
    self.hnsw_pending.borrow_mut().clear();
    let txn = Rc::new(Mutex::new(self.begin_txn(txn_source).await?));
    self.active_txn = Some(Rc::clone(&txn));
    if let Err(err) = self.start_trigger_runner(Rc::clone(&txn)).await {
      self.active_txn = None;
      let _ = txn.lock().await.rollback().await;
      self.restore_sync_state();
      return Err(err);
    }
    Ok(())
  }

  async fn commit(&mut self, end_lsn: u64) -> ReplResult<()> {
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
      let put_res = if let Some(ctx) = self.sub_sync.as_mut() {
        ctx.state.applied_lsn = ctx.state.applied_lsn.max(end_lsn);
        let key = ctx.key.clone();
        let encoded = ctx.state.encode();
        txn.put(&key, &encoded)
      } else {
        Ok(())
      };
      if let Err(err) = put_res {
        let _ = txn.rollback().await;
        drop(txn);
        self.hnsw_pending.borrow_mut().clear();
        self.restore_sync_state();
        return Err(ReplError::Backend(err.to_string()));
      }
      let hnsw_stage = {
        let pending = self.hnsw_pending.borrow();
        if pending.is_empty() {
          Ok(Vec::new())
        } else {
          pending.stage_intent_li(&mut txn, self.org_id, self.db_id, start_ts)
        }
      };
      let hnsw_key_li = match hnsw_stage {
        Ok(key_li) => key_li,
        Err(err) => {
          let _ = txn.rollback().await;
          drop(txn);
          self.hnsw_pending.borrow_mut().clear();
          self.restore_sync_state();
          return Err(ReplError::Backend(err.to_string()));
        }
      };
      let commit_res = txn.commit().await;
      drop(txn);
      let outcome = match commit_res {
        Ok(outcome) => {
          if let Some(ctx) = self.sub_sync.as_mut() {
            ctx.committed = ctx.state.clone();
          }
          outcome
        }
        Err(err) => {
          self.hnsw_pending.borrow_mut().clear();
          self.restore_sync_state();
          return Err(ReplError::Backend(err.to_string()));
        }
      };
      if let Some(cfg) = &self.trigger_cfg {
        cfg
          .engine
          .record_txn_usage(&outcome.usage, &cfg.auth, outcome.commit_ts);
        let usage = HnswUsageCtx {
          org_id: cfg.auth.org_id,
          db_id: cfg.auth.db_id,
          owner: cfg.auth.user_id.map(UserId::get),
          commit_ts: outcome.commit_ts,
        };
        let flush_res = flush_hnsw(
          cfg.engine.as_ref(),
          &self.hnsw_pending,
          usage,
          TimeoutBudget::empty(),
        )
        .await;
        if flush_res.is_ok()
          && !hnsw_key_li.is_empty()
          && let Err(err) =
            clear_hnsw_intent_li(cfg.engine.as_ref(), &hnsw_key_li, TimeoutBudget::empty()).await
        {
          warn!(
            "hnsw intent cleanup failed, recovery will replay it: {}",
            err.message
          );
        }
        self.hnsw_pending.borrow_mut().clear();
        flush_res.map_err(|err| ReplError::Hook(err.message.to_string()))?;
      } else {
        self.hnsw_pending.borrow_mut().clear();
      }
    }
    Ok(())
  }

  async fn abort(&mut self) -> ReplResult<()> {
    self.trigger = None;
    self.hnsw_pending.borrow_mut().clear();
    let rollback_res = if let Some(txn_rc) = self.active_txn.take() {
      txn_rc
        .lock()
        .await
        .rollback()
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))
    } else {
      Ok(())
    };
    self.restore_sync_state();
    rollback_res
  }

  async fn commit_prepared(&mut self, _xid: u32, _gid: &str, end_lsn: u64) -> ReplResult<()> {
    if self.active_txn.is_some() {
      self.commit(end_lsn).await
    } else {
      self.persist_applied_lsn(end_lsn).await
    }
  }

  async fn rollback_prepared(&mut self, _xid: u32, _gid: &str, end_lsn: u64) -> ReplResult<()> {
    self.abort().await?;
    self.persist_applied_lsn(end_lsn).await
  }

  async fn relation(&mut self, relation: &InboundRelation) -> ReplResult<()> {
    self.last_rel = Some(relation.clone());
    self.rel_table.insert(relation.rel_id, relation.clone());
    Ok(())
  }

  async fn insert(&mut self, relation: &InboundRelation, row: &InboundRow) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.insert_inner(relation, row, &mut runner).await;
    self.trigger = runner;
    res
  }

  async fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.update_inner(relation, old, row, &mut runner).await;
    self.trigger = runner;
    res
  }

  async fn delete(&mut self, relation: &InboundRelation, key: &InboundRow) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.delete_inner(relation, key, &mut runner).await;
    self.trigger = runner;
    res
  }

  async fn truncate(&mut self, rel_id_li: &[u32], _option: u8) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.truncate_inner(rel_id_li, &mut runner).await;
    self.trigger = runner;
    res
  }

  async fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    let (meta, store) = self.target_table(relation)?;
    if self
      .tier2
      .is_partitioned(self.org_id, self.db_id, meta.table_id)
    {
      let leaf_li = self.leaf_table_li(meta.table_id)?;
      let handle_li: Vec<Handle> = leaf_li
        .iter()
        .map(|(leaf_meta, _)| self.extract_handle_from_row(relation, key, leaf_meta))
        .collect::<ReplResult<_>>()?;
      let txn_rc = self.ensure_txn_rc().await?;
      let mut txn = txn_rc.lock().await;
      for ((leaf_meta, leaf_store), leaf_handle) in leaf_li.iter().zip(handle_li) {
        let proj = leaf_store.full_projection();
        if let Some(stored) = leaf_store
          .get(&mut *txn, &leaf_handle, &proj)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          return Ok(Some(Self::encode_inbound_row(
            relation, leaf_meta, &stored,
          )?));
        }
      }
      return Ok(None);
    }
    let handle = self.extract_handle_from_row(relation, key, &meta)?;
    let proj = store.full_projection();
    let txn_rc = self.ensure_txn_rc().await?;
    let mut txn = txn_rc.lock().await;
    let Some(stored) = store
      .get(&mut *txn, &handle, &proj)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?
    else {
      return Ok(None);
    };
    Ok(Some(Self::encode_inbound_row(relation, &meta, &stored)?))
  }

  async fn copy_row(&mut self, raw: &[u8]) -> ReplResult<()> {
    let rel = self.last_rel.clone().ok_or_else(|| {
      ReplError::Protocol(String::from("COPY row arrived before relation metadata"))
    })?;
    if raw.is_empty() {
      return Ok(());
    }
    let trimmed = raw.strip_suffix(b"\n").unwrap_or(raw);
    for raw_line in trimmed.split(|byte| *byte == b'\n') {
      let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
      if line == b"\\." || (line.is_empty() && rel.col_li.len() != 1) {
        continue;
      }
      let inbound_row = parse_text_copy_line(line, rel.col_li.len())?;
      self.insert(&rel, &inbound_row).await?;
    }
    Ok(())
  }

  async fn set_session_replication_role(&mut self, replica: bool) -> ReplResult<()> {
    let role = if replica {
      ReplRole::Replica
    } else {
      ReplRole::Origin
    };
    self.repl_role = role;
    if let Some(runner) = self.trigger.as_mut() {
      runner.set_role(role);
    }
    Ok(())
  }
}
