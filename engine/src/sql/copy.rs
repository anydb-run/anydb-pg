//! Session-level `COPY` execution.
//!
//! `COPY FROM STDIN` rows are decoded incrementally and handed to a persistent
//! batch insert worker over one transaction, so a large stream stays bounded
//! while statement-level triggers fire once for the whole stream. `COPY TO
//! STDOUT` keeps its scan cursor in the session and pulls one record per
//! request; the autocommit transaction opened by the statement ends only once
//! the cursor is drained.

use core::cell::Cell;

use anydb_base::DatabaseId;
use anydb_exec::DataRow;
use anydb_spi_kv::KvStore;
use hio::try_spawn_local;
use hio_sync::AbortSource;

use super::{prelude::*, *};
use crate::{
  engine::OrgId,
  pl_host::RoutineTrampoline,
  sql::{
    copy_stream::{CopyInDecoder, CopyInMailbox, CopyInStream},
    dml_host::run_copy_from,
  },
};

/// One decoded batch handed to the `COPY FROM` worker.
struct CopyInBatch {
  row_li: Vec<DataRow>,
  intermediate: bool,
}

/// Transaction state captured when a `COPY FROM` worker starts.
struct CopyInStart<B: KvStore + Clone + 'static> {
  txn: Rc<Mutex<SqlTxn<B>>>,
  catalog: Rc<EmbedCatalog>,
  overlay_empty: bool,
  txn_start_ts: u64,
}

/// Reports the backend pid as an unsigned wire identifier.
fn backend_pid_u32(pid: i32) -> u32 {
  let Ok(value) = u32::try_from(pid) else {
    return 0;
  };
  value
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Live decoder statistics of the active `COPY FROM STDIN` stream.
  ///
  /// Returns `(batch count, max batch bytes, max batch rows, max staged bytes)`
  /// while a stream is open, and zeros once it finished. Tests use the values
  /// to assert the stream stays within its batch budget.
  pub fn copy_in_batch_report(&self) -> (u64, usize, usize, usize) {
    self
      .output
      .copy_in_state
      .as_ref()
      .map_or((0, 0, 0, 0), |state| state.decoder.batch_report())
  }

  /// Raw scanner and buffer-compaction bytes of the active COPY decoder.
  ///
  /// Tests use the pair to bound the work done on a record split across many
  /// `CopyData` frames.
  pub fn copy_in_decode_cost(&self) -> (usize, usize) {
    self
      .output
      .copy_in_state
      .as_ref()
      .map_or((0, 0), |state| state.decoder.decode_cost())
  }

  /// Feeds one `CopyData` payload through the bounded decoder.
  ///
  /// Every full batch is inserted immediately through the persistent worker,
  /// so the resident row set never exceeds one batch budget.
  pub(super) async fn copy_in_feed(
    &mut self,
    payload: &CopyInPayload,
    decoder: &mut CopyInDecoder,
    data: &[u8],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let mut offset = 0_usize;
    while offset < data.len() {
      let Some(rest) = data.get(offset..) else {
        break;
      };
      let consumed = decoder.push_data(rest)?;
      offset = offset.saturating_add(consumed);
      let sent = self
        .copy_in_drain_batch(payload, decoder, timeout, abort)
        .await?;
      if consumed == 0 && !sent {
        return Err(internal("COPY FROM decoder made no progress"));
      }
    }
    decoder.decode_more()?;
    self
      .copy_in_drain_batch(payload, decoder, timeout, abort)
      .await?;
    Ok(())
  }

  /// Sends every ready batch of the decoder to the insert worker.
  async fn copy_in_drain_batch(
    &mut self,
    payload: &CopyInPayload,
    decoder: &mut CopyInDecoder,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    let mut sent = false;
    loop {
      let Some(batch) = decoder.take_batch() else {
        return Ok(sent);
      };
      self
        .copy_in_push_batch(
          payload,
          decoder,
          CopyInBatch {
            row_li: batch,
            intermediate: true,
          },
          timeout,
          abort,
        )
        .await?;
      sent = true;
      decoder.decode_more()?;
    }
  }

  /// Pushes one decoded batch to the worker, starting it on the first batch.
  async fn copy_in_push_batch(
    &mut self,
    payload: &CopyInPayload,
    decoder: &mut CopyInDecoder,
    batch: CopyInBatch,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let CopyInBatch {
      row_li,
      intermediate,
    } = batch;
    if row_li.is_empty() {
      return Ok(());
    }
    if !decoder.has_stream() {
      self
        .copy_in_start_stream(payload, decoder, timeout, abort)
        .await?;
    }
    let Some(stream) = decoder.stream_mut() else {
      return Err(internal("COPY FROM stream was not started"));
    };
    stream
      .send_batch(row_li, intermediate, timeout, abort)
      .await
  }

  /// Opens the stream transaction and worker on the first decoded row.
  async fn copy_in_start_stream(
    &mut self,
    payload: &CopyInPayload,
    decoder: &mut CopyInDecoder,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
    }
    let catalog = pinned(|| self.catalog_snapshot(timeout)).await?;
    let owns_txn = decoder.owns_txn();
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(timeout, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
    }
    let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) else {
      return Err(internal("COPY transaction was not started"));
    };
    // The statement snapshot was pinned when the `COPY` statement started and
    // is kept until the stream ends, so use it instead of refreshing here.
    let (overlay_empty, txn_start_ts) = {
      let guard = txn_rc.lock().await;
      (
        guard.overlay().is_none_or(|overlay| overlay.is_empty()),
        guard.stmt_read_ts(),
      )
    };
    let stream = match self.build_copy_in_stream(
      payload.clone(),
      CopyInStart {
        txn: txn_rc,
        catalog,
        overlay_empty,
        txn_start_ts,
      },
      timeout,
    ) {
      Ok(stream) => stream,
      Err(diag) => {
        if owns_txn {
          self.copy_in_discard_stream(true).await;
        }
        return Err(diag);
      }
    };
    decoder.set_stream(stream);
    Ok(())
  }

  /// Builds the self-contained worker future over owned session clones.
  fn build_copy_in_stream(
    &self,
    payload: CopyInPayload,
    start: CopyInStart<B>,
    timeout: TimeoutBudget,
  ) -> PgResult<CopyInStream> {
    let CopyInStart {
      txn: txn_rc,
      catalog,
      overlay_empty,
      txn_start_ts,
    } = start;
    let mailbox = Rc::new(CopyInMailbox::new());
    let worker_mailbox = Rc::clone(&mailbox);
    let engine = Rc::clone(&self.engine);
    let auth = self.identity.auth.clone();
    let login_role_name = self.identity.login_auth.principal_name.to_string();
    let bypass_rls = self.identity.bypass_rls;
    let explicit_txn = self.txn.explicit;
    let stmt_now_micro = self.env.stmt_now_micro;
    let gin_pending = Rc::clone(&self.txn.gin_pending);
    let hnsw_pending = Rc::clone(&self.txn.hnsw_pending);
    let fk_ref_cache = Rc::clone(&self.txn.fk_ref_cache);
    let index_undo_li = Rc::clone(&self.txn.index_undo_li);
    let after_trigger = Rc::clone(&self.txn.after_trigger);
    let sequence = Rc::clone(&self.sequence);
    let guc_map = self.guc.map.clone();
    let guc_update_li = Rc::new(RefCell::new(Vec::new()));
    let lock_timeout_ms = self.effective_timeout().lock_ms;
    let abort_source = AbortSource::new();
    let abort_token = abort_source.token();
    let backend_pid = self.backend_pid();
    let listening_channel_li = self.engine.tier2.listening_channel_li(
      self.env.tier2_id,
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
    );
    let tier2_id = self.env.tier2_id;
    let time_zone = self.effective_time_zone();
    let effect = Rc::new(RefCell::new(EvalEffect::default()));
    effect.borrow_mut().set_time_zone_name(&time_zone);
    let worker = try_spawn_local(async move {
      let bridge = BridgeCtx {
        engine: engine.as_ref(),
        engine_rc: Rc::clone(&engine),
        auth: &auth,
        auth_clone: auth.clone(),
        login_role_name: &login_role_name,
        bypass_rls,
        txn: Rc::clone(&txn_rc),
        static_rel_txn: None,
        overlay_empty,
        explicit_txn,
        txn_start_ts,
        stmt_now_micro,
        gin_pending: Rc::clone(&gin_pending),
        hnsw_pending: Rc::clone(&hnsw_pending),
        fk_ref_cache: Rc::clone(&fk_ref_cache),
        index_undo_li: Rc::clone(&index_undo_li),
        sequence: Rc::clone(&sequence),
        gin_pushdown_ok: false,
        catalog: Some(catalog),
        transition_table_map: None,
        after_trigger: Rc::clone(&after_trigger),
        guc: &guc_map,
        guc_update_li: Rc::clone(&guc_update_li),
        budget: timeout,
        lock_timeout_ms,
        abort: &abort_token,
        backend_pid,
        usage_snapshot: OnceCell::new(),
        effect: Rc::clone(&effect),
        stale_schema: Cell::new(false),
        listening_channel_li,
        tier2_id,
        trampoline: RoutineTrampoline::default(),
      };
      run_copy_from(&bridge, &payload, worker_mailbox).await
    })
    .map_err(|err| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!("COPY FROM worker spawn failed: {err}"),
      )
    })?;
    Ok(CopyInStream::new(mailbox, worker, abort_source))
  }

  /// Completes an active `COPY FROM STDIN` stream and its transaction.
  pub(super) async fn copy_in_finish_stream(
    &mut self,
    payload: &CopyInPayload,
    decoder: &mut CopyInDecoder,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<u64> {
    let outcome = self
      .copy_in_finish_inner(payload, decoder, timeout, abort)
      .await;
    if outcome.is_err() {
      drop(decoder.take_stream());
      let owns_txn = decoder.owns_txn();
      self.copy_in_discard_stream(owns_txn).await;
    }
    self.copy_in_end_snapshot().await;
    outcome
  }

  async fn copy_in_finish_inner(
    &mut self,
    payload: &CopyInPayload,
    decoder: &mut CopyInDecoder,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<u64> {
    let pending = decoder.take_pending()?;
    let final_row_li = decoder.take_final_row_li()?;
    if !pending.is_empty() {
      self
        .copy_in_push_batch(
          payload,
          decoder,
          CopyInBatch {
            row_li: pending,
            // A trailing record still follows, so the pending batch is not the
            // last chance to probe a collision remotely.
            intermediate: !final_row_li.is_empty(),
          },
          timeout,
          abort,
        )
        .await?;
    }
    if !final_row_li.is_empty() {
      self
        .copy_in_push_batch(
          payload,
          decoder,
          CopyInBatch {
            row_li: final_row_li,
            intermediate: false,
          },
          timeout,
          abort,
        )
        .await?;
    }
    if !decoder.has_stream() {
      self
        .copy_in_start_stream(payload, decoder, timeout, abort)
        .await?;
    }
    let Some(stream) = decoder.take_stream() else {
      return Err(internal("COPY FROM stream was not started"));
    };
    let owns_txn = decoder.owns_txn();
    let done = stream.finish(timeout, abort).await?;
    self
      .apply_copy_in_side_effect(
        done.notify_li,
        done.sleep_sec,
        done.guc_write_li,
        timeout,
        abort,
      )
      .await?;
    if owns_txn {
      self
        .copy_in_commit_owned(timeout, abort, done.gin_flushed, payload.fence)
        .await?;
    }
    Ok(done.row_cnt)
  }

  /// Applies notifications, sleep and GUC writes collected by the worker.
  async fn apply_copy_in_side_effect(
    &mut self,
    notify_li: Vec<(String, String)>,
    sleep_sec: f64,
    mut guc_write_li: Vec<GucWrite>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    for (channel, payload) in notify_li {
      let notification = Notification::new(&channel, &payload)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
      self
        .txn
        .notify_buf
        .notify_one(notification)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    if sleep_sec > 0.0 {
      super::plan_run::delay_abortable(sleep_sec, abort, timeout).await?;
    }
    if !self.txn.explicit {
      guc_write_li.retain(|write| !write.is_local);
    }
    self.apply_guc_write_li(guc_write_li, timeout).await?;
    Ok(())
  }

  /// Drops the worker of an interrupted stream and rolls back an owned txn.
  pub(super) async fn copy_in_discard(&mut self, decoder: &mut CopyInDecoder) {
    drop(decoder.take_stream());
    let owns_txn = decoder.owns_txn();
    self.copy_in_discard_stream(owns_txn).await;
    self.copy_in_end_snapshot().await;
  }

  /// Ends the statement snapshot pinned for an active COPY stream.
  async fn copy_in_end_snapshot(&self) {
    if let Some(txn_rc) = self.txn.shared.as_ref() {
      txn_rc.lock().await.end_stmt_snapshot();
    }
  }

  /// Discards an autocommit `COPY` transaction after a stream failure.
  async fn copy_in_discard_stream(&mut self, owns_txn: bool) {
    if !owns_txn {
      self.copy_in_end_snapshot().await;
      return;
    }
    if let Some(txn_rc) = self.txn.shared.take()
      && let Err(err) = txn_rc.lock().await.rollback().await
    {
      log::warn!("COPY transaction rollback failed: {err}");
    }
    self.gin_discard();
    self.txn.notify_buf.rollback();
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    self.release_xact_advisory().await;
    self.txn.state = TransactionStatus::Idle;
    self.txn.start = None;
  }

  /// Commits the autocommit transaction owned by a completed COPY stream.
  async fn copy_in_commit_owned(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    gin_flushed: bool,
    fence: SchemaFence,
  ) -> PgResult<()> {
    if self.txn.shared.is_some()
      && self.txn.after_trigger.borrow().has_pending_deferred()
      && let Err(err) = pinned(|| self.flush_deferred_triggers(timeout, abort)).await
    {
      if let Some(txn_rc) = self.txn.shared.take() {
        let _ = txn_rc.lock().await.rollback().await;
      }
      self.gin_discard();
      self.txn.notify_buf.rollback();
      AfterTriggerState::clear_all(&self.txn.after_trigger).await;
      self.release_xact_advisory().await;
      return Err(err);
    }
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) else {
      return Ok(());
    };
    let dirty = !self.txn.notify_buf.is_empty()
      || !self.txn.gin_pending.borrow().is_empty()
      || !self.txn.hnsw_pending.borrow().is_empty();
    let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
    let mut commit_ts = None;
    if !pristine {
      match pinned(|| self.commit_txn(txn_rc, timeout)).await {
        Ok(outcome) => {
          commit_ts = Some(outcome.commit_ts);
          if fence.table_id.get() > anydb_spi_type::TableId::STATIC_MAX {
            self
              .engine
              .record_schema_fence_verified(&fence, Instant::now());
          }
        }
        Err(err) => {
          self.txn.shared = None;
          self.gin_discard();
          self.txn.notify_buf.rollback();
          self.release_xact_advisory().await;
          return Err(err);
        }
      }
    }
    if gin_flushed && let Some(commit_ts) = commit_ts {
      self.engine.tier2.gin_note_applied(commit_ts);
    }
    self.txn.shared = None;
    self.release_xact_advisory().await;
    if !self.txn.notify_buf.is_empty() {
      let committed = self.txn.notify_buf.commit();
      self.engine.tier2.deliver_from(
        backend_pid_u32(self.backend_pid()),
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        &committed,
      );
    }
    self.txn.state = TransactionStatus::Idle;
    Ok(())
  }

  /// Completes the active `COPY TO STDOUT` cursor and commits its transaction.
  pub(super) async fn finish_copy_out(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    let Some(stream) = self.output.copy_out_stream.take() else {
      return Ok(());
    };
    let owns_txn = stream.owns_txn;
    drop(stream);
    if !owns_txn {
      return Ok(());
    }
    if let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) {
      let dirty = !self.txn.notify_buf.is_empty()
        || !self.txn.gin_pending.borrow().is_empty()
        || !self.txn.hnsw_pending.borrow().is_empty();
      let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
      if !pristine && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await {
        self.txn.shared = None;
        self.gin_discard();
        self.txn.notify_buf.rollback();
        return Err(err);
      }
      self.txn.shared = None;
    }
    self.release_xact_advisory().await;
    if !self.txn.notify_buf.is_empty() {
      let committed = self.txn.notify_buf.commit();
      self.engine.tier2.deliver_from(
        backend_pid_u32(self.backend_pid()),
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        &committed,
      );
    }
    Ok(())
  }

  /// Discards an abandoned `COPY TO STDOUT` cursor before a new statement.
  ///
  /// A client may stop pulling the stream and issue another command; the open
  /// scan cursor and the autocommit transaction it owns must not outlive it.
  pub(super) async fn reap_copy_out(&mut self, budget: TimeoutBudget) {
    if self.output.copy_out_stream.is_some() {
      self.discard_copy_out(budget).await;
    }
  }

  /// Drops an interrupted `COPY TO STDOUT` cursor and rolls its transaction back.
  pub(super) async fn discard_copy_out(&mut self, budget: TimeoutBudget) {
    let owns_txn = self
      .output
      .copy_out_stream
      .take()
      .is_some_and(|stream| stream.owns_txn);
    if !owns_txn {
      return;
    }
    if let Some(txn_rc) = self.txn.shared.take()
      && let Err(err) = txn_rc.lock().await.rollback().await
    {
      log::warn!("COPY transaction rollback failed: {err}");
    }
    self.gin_discard();
    self.txn.notify_buf.rollback();
    if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
      log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
    }
    self.release_xact_advisory().await;
  }
}
