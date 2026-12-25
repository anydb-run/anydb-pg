use anydb_base::DatabaseId;
use anydb_catalog::TableKey;

use super::*;
use crate::engine::OrgId;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Persists one transaction and, once durable, registers its staged routines.
  pub(in crate::sql) async fn commit_txn(
    &mut self,
    txn_rc: Rc<Mutex<SqlTxn<B>>>,
    budget: TimeoutBudget,
  ) -> PgResult<TxnOutcome> {
    let outcome = self.commit_txn_durable(txn_rc, budget).await?;
    if !self.txn.pending_routine_li.is_empty() {
      pinned(|| self.flush_pending_routine_li(budget)).await?;
    }
    Ok(outcome)
  }

  /// Commits one transaction together with every derived index mutation.
  ///
  /// GIN rows join the user transaction, so a posting list and the base row it
  /// indexes become durable at the same commit timestamp. HNSW graph rows
  /// cannot join a SQL transaction, so a replayable intent row of every graph
  /// mutation is written in the same transaction before the commit; the graph
  /// is then updated after the durability point and the intents are cleared.
  pub(super) async fn commit_txn_durable(
    &mut self,
    txn_rc: Rc<Mutex<SqlTxn<B>>>,
    budget: TimeoutBudget,
  ) -> PgResult<TxnOutcome> {
    let mut txn = txn_rc.lock().await;
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    let start_ts = txn.start_ts();
    for (seq, notification) in self.txn.notify_buf.pending_li().enumerate() {
      let key = notify_log_key(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        start_ts,
        u64::try_from(seq).unwrap_or(0),
      );
      let sender = NotifySender {
        node_id: self.engine.node_id_wire(),
        core_id: u32::try_from(self.engine.cluster.core_id.get()).unwrap_or(u32::MAX),
        pid,
      };
      if let Err(err) = txn.put(&key, &encode_notification_tagged(sender, notification)) {
        if let Err(rollback_err) = txn.rollback().await {
          log::warn!("notification staging rollback failed: {rollback_err}");
        }
        self.gin_discard();
        return Err(store_error_diag(err));
      }
    }
    let gin_op_li = self.txn.gin_pending.borrow_mut().take();
    let gin_applied = !gin_op_li.is_empty();
    if !gin_op_li.is_empty()
      && let Err(err) = pinned(|| self.apply_gin_ops_in_txn(&mut txn, gin_op_li, budget)).await
    {
      if let Err(rollback_err) = txn.rollback().await {
        log::warn!("gin staging rollback failed: {rollback_err}");
      }
      self.gin_discard();
      return Err(err);
    }
    let hnsw_early = self.txn.hnsw_pending.borrow().has_early();
    let hnsw_stage = {
      let pending = self.txn.hnsw_pending.borrow();
      if pending.is_empty() {
        Ok(())
      } else {
        pending.stage_intent_li(
          &mut txn,
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          start_ts,
        )
      }
    };
    if let Err(err) = hnsw_stage {
      if let Err(rollback_err) = txn.rollback().await {
        log::warn!("hnsw marker staging rollback failed: {rollback_err}");
      }
      self.gin_discard();
      return Err(store_error_diag(err));
    }
    if hnsw_early {
      self.txn.hnsw_pending.borrow_mut().clear_pending();
    }
    if let Err(err) = self.guard_commit_table_locks(&mut txn, budget).await {
      let _ = txn.rollback().await;
      self.gin_discard();
      return Err(err);
    }
    if let Err(err) = diag::check_deadline(budget) {
      let _ = txn.rollback().await;
      self.gin_discard();
      return Err(err);
    }
    // Any table modified by an in-transaction `CREATE INDEX` wrote its bumped
    // descriptor into this `SqlTxn`; validate the fence against the earliest
    // committed `TableMeta` captured before the transaction touched it.
    {
      let undo_li = self.txn.index_undo_li.borrow();
      if !undo_li.is_empty() {
        let mut seen_ids = Vec::new();
        for item in undo_li.iter() {
          for prev in &item.prev_tables {
            if !seen_ids.contains(&prev.meta.table_id) {
              seen_ids.push(prev.meta.table_id);
              txn.clear_schema_fence(prev.meta.table_id);
              txn.set_schema_fence(SchemaFence::from_meta(&prev.meta));
            }
          }
        }
      }
    }
    let commit_res = txn.commit().await;
    drop(txn);
    self.txn.fk_ref_cache.borrow_mut().clear();
    let outcome = match commit_res {
      Ok(outcome) => outcome,
      Err(err) => {
        if is_schema_fence_err(&err) {
          self.txn.stale_schema_hit = true;
        }
        self.gin_discard();
        return Err(store_error_diag(err));
      }
    };
    // The durable commit is the only point that transfers object ownership.
    self
      .engine
      .record_txn_usage(&outcome.usage, &self.identity.login_auth, outcome.commit_ts);
    self.flush_usage();
    // HNSW nodes are written outside `SqlTxn`. The intent rows are already
    // durable with the base rows, so a failed graph write is replayed from
    // them after a restart instead of leaving a silent divergence.
    if gin_applied {
      self.engine.tier2.gin_note_applied(outcome.commit_ts);
    }
    let hnsw_usage = HnswUsageCtx {
      org_id: OrgId::new(self.identity.login_auth.tenant_id.get()),
      db_id: DatabaseId::new(self.identity.login_auth.db_id.get()),
    };
    Box::pin(HnswBuffer::flush_commit(
      self.engine.as_ref(),
      &self.txn.hnsw_pending,
      (start_ts, hnsw_early),
      hnsw_usage,
      budget,
    ))
    .await?;
    Ok(outcome)
  }

  /// Opens the transaction that owns a staged routine definition.
  pub(in crate::sql) async fn begin_routine_stage(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
    }
    Ok(())
  }

  /// Persists and registers every routine staged by the committing transaction.
  pub(in crate::sql) async fn flush_pending_routine_li(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    // Detach the whole batch before awaiting so no routine can survive an
    // error and remain stranded after the transaction returns to `Idle`.
    let item_li = take(&mut self.txn.pending_routine_li);
    self.txn.routine_savepoint_li.clear();
    if item_li.is_empty() {
      return Ok(());
    }
    let mut registered = false;
    let mut result = Ok(());
    for item in item_li {
      // A function persisted by another node keeps its catalog identity so
      // `OR REPLACE` updates that row instead of allocating a duplicate.
      if let Some(object_id) = item.live_object_id {
        self.engine.tier2.record_routine_meta(
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          &item.sig_text,
          item.schema_id,
          object_id,
        );
      }
      // The creator captured when the definition was staged is authoritative:
      // a `SET ROLE` before the commit must not transfer ownership.
      if let Err(err) = ddl::persist_routine_obj(
        &self.engine,
        &self.identity.auth,
        &item.sig_text,
        &item.text,
        item.owner_role_id,
        budget,
      )
      .await
      {
        result = Err(err);
        break;
      }
      // The catalog row is durable now, so the epoch must advance even if a
      // later routine in this batch fails to register.
      registered = true;
      if let Err(err) = self.engine.tier2.register_function_sig_in(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        &item.text,
        &item.schema_name,
        true,
      ) {
        result = Err(pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err));
        break;
      }
    }
    if registered {
      self.engine.bump_catalog_epoch(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        None,
      );
      self.plan.cached_catalog = None;
    }
    result
  }

  /// Drops routine definitions staged by a rolled-back transaction.
  pub(in crate::sql) fn clear_pending_routine(&mut self) {
    self.txn.pending_routine_li.clear();
    self.txn.routine_savepoint_li.clear();
  }

  /// Applies staged GIN mutations inside the user transaction.
  ///
  /// The caller owns the transaction and commits it afterwards, so the posting
  /// lists share the base-table commit timestamp and a conflict aborts both.
  async fn apply_gin_ops_in_txn(
    &self,
    txn: &mut SqlTxn<B>,
    op_li: Vec<GinOp>,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let mut table_id_li = Vec::new();
    for op in &op_li {
      let table_id = match op {
        GinOp::Upsert { table_id, .. } | GinOp::Delete { table_id, .. } => *table_id,
      };
      if !table_id_li.contains(&table_id) {
        table_id_li.push(table_id);
      }
    }
    for table_id in table_id_li {
      self.engine.track_gin_sidecars(txn, table_id);
    }
    let ts = self
      .engine
      .store
      .tso
      .tso()
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let ctx = GinWriteCtx {
      org_id: OrgId::new(self.identity.auth.tenant_id.get()),
      db_id: DatabaseId::new(self.identity.auth.db_id.get()),
      tso_ms: anydb_base::tso_physical_ms(ts),
      budget,
    };
    let mut store = KvGinStore::new(txn);
    let alloc = GinDocAllocator::new(&self.engine.catalog.auto_id);
    self
      .engine
      .tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
  }

  /// Drops every staged index mutation after a rollback or statement failure.
  ///
  /// GIN and HNSW both keep transaction-scoped buffers, so one helper keeps
  /// them from leaking into the next transaction.
  pub(in crate::sql) fn gin_discard(&self) {
    self.txn.gin_pending.borrow_mut().clear();
    self.txn.hnsw_pending.borrow_mut().clear();
    self.txn.fk_ref_cache.borrow_mut().clear();
  }

  /// Discards in-transaction index-DDL undo entries after commit succeeds.
  pub(in crate::sql) fn clear_index_undo(&mut self) {
    self.txn.index_undo_li.borrow_mut().clear();
    self.txn.index_savepoint_li.clear();
  }

  /// Reverts all in-transaction index-DDL catalog and Tier-2 updates back to `mark`.
  pub(in crate::sql) fn rollback_index_undo_to(&mut self, mark: usize) {
    let mut undo_li = self.txn.index_undo_li.borrow_mut();
    if undo_li.len() <= mark {
      return;
    }
    let mut reverted = false;
    while undo_li.len() > mark {
      let Some(item) = undo_li.pop() else {
        break;
      };
      reverted = true;
      if let Some((table_id, index_name)) = item.gin_drop {
        let _ = self
          .engine
          .tier2
          .drop_gin_by_name(&index_name, |tid| tid == table_id);
      }
      for prev in item.prev_tables {
        let key = TableKey::new(
          item.org_id,
          item.db_id,
          prev.meta.schema_id,
          prev.meta.table_id,
        );
        self.engine.catalog.kv.cache().remove(key);
        self.engine.evict_table_store(&prev.meta);
        self.engine.catalog.dir.borrow_mut().insert_table(
          item.org_id,
          item.db_id,
          prev.meta.name.to_string(),
          prev,
        );
      }
      self
        .engine
        .bump_catalog_epoch(item.org_id, item.db_id, None);
    }
    drop(undo_li);
    if reverted {
      self.plan.cached_catalog = None;
      self.engine.clear_plan_cache();
    }
  }

  /// Reverts every in-transaction index-DDL catalog and Tier-2 update.
  pub(in crate::sql) fn rollback_index_undo(&mut self) {
    self.rollback_index_undo_to(0);
    self.txn.index_savepoint_li.clear();
  }
}
