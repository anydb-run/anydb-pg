//! Transaction and savepoint control for the live routine host.

use core::mem::take;
use std::rc::Rc;

use anydb_base::{TimeoutBudget, UserId, tso_physical_ms};
use anydb_fts::TiKvGinStore;
use anydb_kv::KvClient;
use anydb_pg_plpgsql::{Error as PlError, Result as PlResult};
use anydb_pg_proto::PgResult;
use anydb_pg_server::notify::{
  Notification, NotifySender, encode_notification_tagged, notify_log_key,
};
use anydb_store::{SqlTxn, SqlTxnCfg};

use super::host::{EmbedRoutineHost, sp_mark::SpMark};
use crate::{
  sql::{
    dml_host::{HnswUsageCtx, clear_hnsw_intent_li, flush_hnsw},
    exec_bridge::store_diag,
  },
  tier2::{AfterTriggerState, DeferredFireReq, GinDocAllocator, GinOp, GinWriteCtx},
};

impl<B: KvClient> EmbedRoutineHost<B> {
  /// Opens a real transaction savepoint plus its staging counterparts.
  pub(crate) async fn push_live_sp(&mut self) -> PlResult<()> {
    let next_id = self.next_sp_id.get();
    let name = format!("pl_sp_{next_id}");
    self.next_sp_id.set(next_id.saturating_add(1));
    {
      let mut guard = self.txn.lock().await;
      guard.savepoint(&name).map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().savepoint(&name);
    self.hnsw_pending.borrow_mut().savepoint(&name);
    self.fk_ref_cache.borrow_mut().savepoint(&name);
    self.after_trigger.borrow_mut().savepoint(&name);
    let notice_len = self.notice_li.borrow().len();
    let mark = SpMark {
      name,
      notice_len,
      notify_len: self.effect.borrow().notify_li.len(),
      guc_update_len: self.guc_update_li.borrow().len(),
      guc: self.guc.borrow().clone(),
    };
    self.savepoint_li.borrow_mut().push(mark);
    Ok(())
  }

  /// Releases the innermost savepoint, keeping its effects.
  pub(crate) async fn release_live_sp(&mut self) -> PlResult<()> {
    let Some(mark) = self.savepoint_li.borrow_mut().pop() else {
      return Ok(());
    };
    {
      let mut guard = self.txn.lock().await;
      guard.release_savepoint(&mark.name).map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().release(&mark.name);
    self.hnsw_pending.borrow_mut().release(&mark.name);
    self.fk_ref_cache.borrow_mut().release(&mark.name);
    self
      .after_trigger
      .borrow_mut()
      .release_savepoint(&mark.name);
    Ok(())
  }

  /// Rolls the innermost savepoint back, discarding every staged effect.
  pub(crate) async fn rollback_live_sp(&mut self) -> PlResult<()> {
    let Some(mark) = self.savepoint_li.borrow_mut().pop() else {
      return Ok(());
    };
    {
      let mut guard = self.txn.lock().await;
      guard
        .rollback_to_savepoint(&mark.name)
        .await
        .map_err(store_pl)?;
      guard.release_savepoint(&mark.name).map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().rollback_to(&mark.name);
    self.gin_pending.borrow_mut().release(&mark.name);
    self.hnsw_pending.borrow_mut().rollback_to(&mark.name);
    self.hnsw_pending.borrow_mut().release(&mark.name);
    self.fk_ref_cache.borrow_mut().rollback_to(&mark.name);
    self.fk_ref_cache.borrow_mut().release(&mark.name);
    AfterTriggerState::rollback_to(&self.after_trigger, &mark.name)
      .await
      .map_err(|err| PlError::raise(err.sqlstate_code(), err.to_string()))?;
    self
      .after_trigger
      .borrow_mut()
      .release_savepoint(&mark.name);
    self.notice_li.borrow_mut().truncate(mark.notice_len);
    self.effect.borrow_mut().notify_li.truncate(mark.notify_len);
    self
      .guc_update_li
      .borrow_mut()
      .truncate(mark.guc_update_len);
    *self.guc.borrow_mut() = mark.guc;
    Ok(())
  }

  /// Commits the live transaction and opens a fresh one for later statements.
  pub(crate) async fn commit_live_txn(&mut self) -> PlResult<()> {
    if self.after_trigger.borrow().has_pending_deferred() {
      let after_trigger = Rc::clone(&self.after_trigger);
      let engine = Rc::clone(&self.engine);
      let budget = self.budget;
      let abort = self.abort.clone();
      let mut host_clone = self.clone();
      engine
        .tier2
        .fire_deferred_triggers(
          &engine,
          DeferredFireReq {
            after_trigger: &after_trigger,
            filter_key_li: None,
            host: &mut host_clone,
            budget,
            abort: &abort,
          },
        )
        .await
        .map_err(|err| PlError::raise(err.sqlstate_code(), err.to_string()))?;
    }
    let notify_li = {
      let mut effect = self.effect.borrow_mut();
      take(&mut effect.notify_li)
    };
    let mut staged_li = Vec::with_capacity(notify_li.len());
    for (channel, payload) in notify_li {
      staged_li.push(
        Notification::new(&channel, &payload)
          .map_err(|err| PlError::raise("42602", err.to_string()))?,
      );
    }
    let pid = u32::try_from(self.backend_pid).unwrap_or(0);
    let (org_id, db_id) = {
      let auth = self.auth.borrow();
      (auth.org_id, auth.db_id)
    };
    let outcome = {
      let mut guard = self.txn.lock().await;
      let start_ts = guard.start_ts();
      for (seq, notification) in staged_li.iter().enumerate() {
        let key = notify_log_key(org_id, db_id, start_ts, u64::try_from(seq).unwrap_or(0));
        let sender = NotifySender {
          node_id: self.engine.node_id_wire(),
          core_id: u32::try_from(self.engine.cluster.core_id.get()).unwrap_or(u32::MAX),
          pid,
        };
        if let Err(err) = guard.put(&key, &encode_notification_tagged(sender, notification)) {
          let _ = guard.rollback().await;
          return Err(store_pl(err));
        }
      }
      let gin_op_li = self.gin_pending.borrow_mut().take();
      let gin_applied = !gin_op_li.is_empty();
      if !gin_op_li.is_empty()
        && let Err(err) = self
          .apply_live_gin_in(&mut guard, org_id, db_id, gin_op_li)
          .await
      {
        let _ = guard.rollback().await;
        self.gin_pending.borrow_mut().clear();
        self.hnsw_pending.borrow_mut().clear();
        self.fk_ref_cache.borrow_mut().clear();
        return Err(PlError::raise("XX000", err));
      }
      let hnsw_stage = {
        let pending = self.hnsw_pending.borrow();
        if pending.is_empty() {
          Ok(Vec::new())
        } else {
          pending.stage_intent_li(&mut guard, org_id, db_id, start_ts)
        }
      };
      let hnsw_intent_key_li = match hnsw_stage {
        Ok(key_li) => key_li,
        Err(err) => {
          let _ = guard.rollback().await;
          self.gin_pending.borrow_mut().clear();
          self.hnsw_pending.borrow_mut().clear();
          return Err(store_pl(err));
        }
      };
      match guard.commit().await {
        Ok(outcome) => (outcome, hnsw_intent_key_li, gin_applied),
        Err(err) => {
          self.gin_pending.borrow_mut().clear();
          self.hnsw_pending.borrow_mut().clear();
          return Err(store_pl(err));
        }
      }
    };
    let (outcome, hnsw_intent_key_li, gin_applied) = outcome;
    {
      let auth = self.auth.borrow();
      self
        .engine
        .record_txn_usage(&outcome.usage, &auth, outcome.commit_ts);
    }
    if gin_applied {
      self.engine.tier2.gin_note_applied(outcome.commit_ts);
    }
    // Graph nodes live outside the transaction, so they reach the index only
    // after the durable commit. A flush failure must not skip the session
    // close-out below: advisory locks and notifications belong to the
    // committed transaction and are released first, then the error surfaces.
    let hnsw_usage = {
      let auth = self.auth.borrow();
      HnswUsageCtx {
        org_id: auth.org_id,
        db_id: auth.db_id,
        owner: auth.user_id.map(UserId::get),
        commit_ts: outcome.commit_ts,
      }
    };
    let flush_res = flush_hnsw(
      self.engine.as_ref(),
      &self.hnsw_pending,
      hnsw_usage,
      self.budget,
    )
    .await;
    if flush_res.is_ok()
      && !hnsw_intent_key_li.is_empty()
      && let Err(err) =
        clear_hnsw_intent_li(self.engine.as_ref(), &hnsw_intent_key_li, self.budget).await
    {
      log::warn!(
        "hnsw intent cleanup failed, recovery will replay it: {}",
        err.message
      );
    }
    self.release_live_advisory(org_id, db_id).await;
    if !staged_li.is_empty() {
      self
        .engine
        .tier2
        .deliver_from(pid, org_id, db_id, &staged_li);
    }
    self.guc_update_li.borrow_mut().retain(|w| !w.is_local);
    self.savepoint_li.borrow_mut().clear();
    self.fk_ref_cache.borrow_mut().clear();
    AfterTriggerState::clear_all(&self.after_trigger).await;
    self.txn_ended.set(true);
    self.reopen_txn().await?;
    flush_res.map_err(|err| PlError::raise("XX000", err.message.to_string()))
  }

  /// Rolls the live transaction back and opens a fresh one.
  pub(crate) async fn rollback_live_txn(&mut self) -> PlResult<()> {
    {
      let mut guard = self.txn.lock().await;
      guard.rollback().await.map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().clear();
    self.hnsw_pending.borrow_mut().clear();
    self.fk_ref_cache.borrow_mut().clear();
    {
      let mut effect = self.effect.borrow_mut();
      effect.notify_li.clear();
      effect.sleep_sec = 0.0;
    }
    self.guc_update_li.borrow_mut().retain(|w| !w.is_local);
    let (org_id, db_id) = {
      let auth = self.auth.borrow();
      (auth.org_id, auth.db_id)
    };
    self.release_live_advisory(org_id, db_id).await;
    self.savepoint_li.borrow_mut().clear();
    self.fk_ref_cache.borrow_mut().clear();
    AfterTriggerState::clear_all(&self.after_trigger).await;
    self.txn_ended.set(true);
    self.reopen_txn().await
  }

  /// Replaces the live transaction with a fresh one after `COMMIT`/`ROLLBACK`.
  pub(crate) async fn reopen_txn(&mut self) -> PlResult<()> {
    let fresh = self
      .begin_txn()
      .await
      .map_err(|err| PlError::raise("XX000", err.message.clone()))?;
    let mut guard = self.txn.lock().await;
    *guard = fresh;
    Ok(())
  }

  async fn begin_txn(&self) -> PgResult<SqlTxn<B>> {
    let cfg = SqlTxnCfg::new()
      .with_budget(self.budget)
      .with_lock_wait_ms(self.lock_timeout_ms)
      .with_isolation(self.isolation)
      .with_rc_check_ts(self.engine.runtime.enable_rc_check_ts);
    let mut txn = SqlTxn::begin(self.engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    self.engine.attach_schema_validator(&mut txn);
    Ok(txn)
  }

  async fn apply_live_gin_in(
    &self,
    txn: &mut SqlTxn<B>,
    org_id: anydb_base::OrgId,
    db_id: anydb_base::DatabaseId,
    op_li: Vec<GinOp>,
  ) -> Result<(), String> {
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
      .map_err(|err| err.to_string())?;
    let ctx = GinWriteCtx {
      org_id,
      db_id,
      tso_ms: tso_physical_ms(ts),
      budget: self.budget,
    };
    let mut store = TiKvGinStore::new(txn);
    let alloc = GinDocAllocator::new(&self.engine.catalog.auto_id);
    self
      .engine
      .tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
      .await
  }

  async fn release_live_advisory(&self, org_id: anydb_base::OrgId, db_id: anydb_base::DatabaseId) {
    let _ = self
      .engine
      .cluster
      .advisory
      .release_transaction(
        org_id.get(),
        db_id.get(),
        u64::try_from(self.backend_pid.max(0)).unwrap_or(0),
        TimeoutBudget::empty(),
      )
      .await;
    self.engine.cluster.lock_wake.signal();
  }
}

fn store_pl(err: anydb_store::Error) -> PlError {
  PlError::raise(err.sqlstate(), err.to_string())
}
