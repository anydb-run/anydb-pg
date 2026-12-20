//! `SqlSessionSpi` implementation for the embedded session.

use core::cell::Cell;

use anydb_kv::KvClient;
use anydb_pg_proto::{SimpleStreamChunk, SimpleStreamStart};
use anydb_pg_server::WireCpuSpi;
use hio_sync::AbortSource;

use super::{prelude::*, tier2::PlSelectDesc, *};

mod pl_select;
mod prepare;
mod simple_stream;

impl<B: KvClient> SqlSessionSpi for EmbedSqlSession<B> {
  fn txn_status(&self) -> TransactionStatus {
    self.txn.state
  }

  fn can_dehydrate(&self) -> bool {
    self.txn.state == TransactionStatus::Idle
      && self.output.copy_in_state.is_none()
      && self.output.copy_out_stream.is_none()
      && self.plan.portal.is_empty()
      && !self.engine.tier2.is_listening(self.env.tier2_id)
      && self.plan.cursor.is_empty()
      && !self.plan.has_temp_table
      && !self.plan.prepared.values().any(|prepared| prepared.from_sql)
      && !self.sequence.borrow().has_session_value()
      && !self.engine.cluster.advisory.session_holds(
        self.identity.auth.org_id.get(),
        self.identity.auth.db_id.get(),
        self.advisory_session(),
      )
  }

  fn admitted_at(&self) -> Tso {
    self.env.admitted
  }

  fn restore_admission(&mut self, admitted: Tso) {
    self.env.admitted = admitted;
  }

  fn is_terminated(&self) -> bool {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.session_terminated(pid)
  }

  async fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      self.env.stmt_now_micro = now_us();
      self.drop_copy_meter();
      let metric = Rc::clone(&self.env.metric);
      let _active = metric.enter_active();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      let mut meter = self.cpu_meter().await?;
      let prep = meter
        .track(async {
          // A new statement supersedes any `COPY TO STDOUT` cursor the client
          // left unread, whose scan and autocommit transaction must end first.
          self.reap_copy_out(timeout).await;
          self
            .begin_execution(session_pid, sql, Self::needs_cluster_view(sql), timeout)
            .await
        })
        .await;
      let prep = match prep {
        Ok(inner) => inner,
        Err(err) => Err(diag::cpu_diag(err)),
      };
      if let Err(diag) = prep {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return self.finish_cpu(&meter, 0, Ok(Err(diag)));
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return self.finish_cpu(
          &meter,
          0,
          Ok(Err(pg_error(
            SQLSTATE_QUERY_CANCELED,
            "canceling statement",
          ))),
        );
      }
      let result = Box::pin(self.execute_simple_inner(sql, timeout, abort, meter)).await;
      Self::finish_execution(&engine, session_pid, timeout).await;
      result
    })
    .await
  }

  async fn execute_simple_stream<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamStart<'s>> {
    self.execute_simple_stream_inner(sql, timeout, abort).await
  }

  async fn next_simple_chunk<'s>(
    &'s mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamChunk<'s>> {
    self.next_simple_chunk_inner(timeout, abort).await
  }

  async fn abort_simple_stream(&mut self) {
    self.reap_simple_stream().await;
  }

  async fn begin_simple_batch(
    &mut self,
    timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    self.txn.simple_batch_budget = timeout;
    self.txn.explicit = false;
    self.txn.state = TransactionStatus::InTransaction;
    Ok(())
  }

  async fn sync(&mut self, commit: bool) -> PgResult<()> {
    // A client-owned transaction outlives `Sync`: the command only closes the
    // current extended-query pipeline, so its state and portals stay alive.
    if self.txn.explicit {
      self.plan.active_portal.replace(None);
      return Ok(());
    }
    // An implicit pipeline owns the transaction opened by its first statement.
    // Portals of that pipeline end with it, and a failed pipeline rolls back.
    self.plan.portal.clear();
    self.plan.active_portal.replace(None);
    let commit = commit && self.txn.state != TransactionStatus::FailedTransaction;
    self.end_simple_batch(commit).await
  }

  async fn end_simple_batch(&mut self, commit: bool) -> PgResult<()> {
    if commit {
      if self.txn.shared.is_some() && self.txn.after_trigger.borrow().has_pending_deferred() {
        let abort_source = AbortSource::new();
        let abort = abort_source.token();
        if let Err(err) =
          pinned(|| self.flush_deferred_triggers(self.txn.simple_batch_budget, &abort)).await
        {
          if let Some(txn_rc) = self.txn.shared.take() {
            let _ = pinned(|| async { txn_rc.lock().await.rollback().await }).await;
          }
          if self.engine.cluster.advisory.held_cnt() > 0 {
            pinned(|| self.release_xact_advisory()).await;
          }
          self.gin_discard();
          self.clear_pending_routine();
          self.txn.notify_buf.rollback();
          pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
          self.restore_local_guc();
          if let Err(rollback_err) =
            pinned(|| self.rollback_plugin_txn(self.txn.simple_batch_budget)).await
          {
            log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
          }
          self.txn.read_only = false;
          self.txn.explicit = false;
          self.plan.cursor.clear();
          self.txn.start = None;
          self.txn.state = TransactionStatus::Idle;
          return Err(err);
        }
      }
      pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
      if let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) {
        let dirty = !self.txn.notify_buf.is_empty()
          || !self.txn.gin_pending.borrow().is_empty()
          || !self.txn.hnsw_pending.borrow().is_empty()
          || !self.txn.pending_routine_li.is_empty();
        let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
        if !pristine
          && let Err(err) = pinned(|| self.commit_txn(txn_rc, self.txn.simple_batch_budget)).await
        {
          // Detach only after the failed commit settled; a cancelled commit
          // keeps the handle so the session Drop can still roll it back.
          self.txn.shared = None;
          if self.engine.cluster.advisory.held_cnt() > 0 {
            pinned(|| self.release_xact_advisory()).await;
          }
          self.gin_discard();
          self.clear_pending_routine();
          self.txn.notify_buf.rollback();
          self.restore_local_guc();
          if let Err(rollback_err) =
            pinned(|| self.rollback_plugin_txn(self.txn.simple_batch_budget)).await
          {
            log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
          }
          self.txn.read_only = false;
          self.txn.explicit = false;
          self.plan.cursor.clear();
          self.txn.start = None;
          self.txn.state = TransactionStatus::Idle;
          return Err(err);
        }
        self.txn.shared = None;
        if pristine {
          if let Err(rollback_err) =
            pinned(|| self.rollback_plugin_txn(self.txn.simple_batch_budget)).await
          {
            log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
          }
        } else {
          self.commit_plugin_txn();
        }
        if !self.txn.notify_buf.is_empty() {
          let committed = self.txn.notify_buf.commit();
          self.engine.tier2.deliver_from(
            u32::try_from(self.backend_pid()).unwrap_or(0),
            self.identity.auth.org_id,
            self.identity.auth.db_id,
            &committed,
          );
        }
      }
    } else {
      if let Some(txn_rc) = self.txn.shared.take() {
        let _ = pinned(|| async { txn_rc.lock().await.rollback().await }).await;
      }
      self.gin_discard();
      self.clear_pending_routine();
      self.txn.notify_buf.rollback();
      pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
      if let Err(rollback_err) =
        pinned(|| self.rollback_plugin_txn(self.txn.simple_batch_budget)).await
      {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
    }
    if self.engine.cluster.advisory.held_cnt() > 0 {
      pinned(|| self.release_xact_advisory()).await;
    }
    self.restore_local_guc();
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.plan.cursor.clear();
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
    Ok(())
  }

  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let mut meter = self.cpu_meter().await?;
    let result = meter
      .track(pinned(|| {
        self.parse_inner(name, sql, param_oid_li, timeout, abort)
      }))
      .await;
    self.finish_cpu(&meter, 0, result)
  }

  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let mut meter = self.cpu_meter().await?;
    let result = meter.track(self.bind_inner(req)).await;
    self.finish_cpu(&meter, 0, result)
  }

  async fn describe_stmt<'s>(&'s self, stmt: &str) -> PgResult<StmtDescription<'s>> {
    let prepared = self
      .plan
      .prepared
      .get(stmt)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
    let col_li = prepared
      .col_name_li
      .iter()
      .zip(prepared.col_ty_li.iter())
      .zip(prepared.col_tymod_li.iter())
      .map(|((name, ty), type_mod)| {
        FieldDescription::new(name, *ty, FormatCode::Text).with_type_mod(*type_mod)
      })
      .collect();
    Ok(StmtDescription {
      param_oid_li: prepared
        .param_oid_li
        .iter()
        .copied()
        .map(Oid::new)
        .collect(),
      field_li: col_li,
    })
  }

  async fn describe_portal<'s>(&'s self, portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    let bound = self
      .plan
      .portal
      .get(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    let prepared = self
      .plan
      .prepared
      .get(&bound.stmt)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
    Ok(
      prepared
        .col_name_li
        .iter()
        .zip(prepared.col_ty_li.iter())
        .zip(prepared.col_tymod_li.iter())
        .enumerate()
        .map(|(i, ((name, ty), type_mod))| {
          let fmt = bound
            .result_format_li
            .get(i)
            .copied()
            .unwrap_or(FormatCode::Text);
          FieldDescription::new(name, *ty, fmt).with_type_mod(*type_mod)
        })
        .collect(),
    )
  }

  async fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    self
      .execute_portal_metered(portal, max_row, timeout, abort)
      .await
  }

  async fn wait_notification(&mut self, abort: &AbortToken) {
    let wake = Rc::clone(&self.env.notify_wake);
    let _ = select(wake.notified(), abort.aborted()).await;
  }

  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    self
      .engine
      .tier2
      .take_pending(self.env.tier2_id)
      .into_iter()
      .map(|(pid, channel, payload)| NotificationItem {
        process_id: i32::try_from(pid).unwrap_or(i32::MAX),
        channel,
        payload,
      })
      .collect()
  }

  fn has_listen(&self) -> bool {
    self.engine.tier2.is_listening(self.env.tier2_id)
  }

  fn set_backend_pid(&mut self, pid: u32) {
    let old_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.env.backend_pid = pid;
    let new_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    let Some(cancel) = self.env.cancel.as_mut() else {
      return;
    };
    let activity = SessionActivity {
      admitted: self.env.admitted,
      org_id: self.identity.auth.org_id,
      db_id: self.identity.auth.db_id,
      datid: u32::try_from(self.identity.auth.db_id.get()).unwrap_or(u32::MAX),
      datname: self.identity.auth.db_name.to_string(),
      usename: self.identity.auth.role_name.to_string(),
      usesysid: u32::try_from(self.identity.auth.role_id.get()).unwrap_or(u32::MAX),
      user_id: self.identity.auth.user_id,
      application_name: String::new(),
      backend_start: now_us() / 1_000_000,
      query: String::new(),
      state: String::from("idle"),
    };
    cancel.rebind(&self.engine, old_pid, new_pid, activity);
  }

  async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
    self.plan.prepared.remove(stmt);
    let mut drop_budget = None;
    let portal_key_li: Vec<String> = self
      .plan
      .portal
      .iter()
      .filter(|(_, portal)| portal.stmt == stmt)
      .map(|(name, _)| name.clone())
      .collect();
    for key in portal_key_li {
      if let Some(mut removed) = self.plan.portal.remove(&key)
        && let Some(stream) = removed.stream.take()
      {
        if !stream.explicit {
          drop_budget = Some(stream.budget);
        }
        drop(stream);
      }
    }
    if let Some(budget) = drop_budget
      && !self.txn.explicit
      && self.txn.state == TransactionStatus::Idle
    {
      pinned(|| self.discard_idle_txn(budget)).await;
    }
    Ok(())
  }

  async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
    if let Some(mut removed) = self.plan.portal.remove(portal)
      && let Some(stream) = removed.stream.take()
    {
      let explicit = stream.explicit;
      let budget = stream.budget;
      drop(stream);
      if !explicit && !self.txn.explicit && self.txn.state == TransactionStatus::Idle {
        pinned(|| self.discard_idle_txn(budget)).await;
      }
    }
    Ok(())
  }

  async fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()> {
    self.apply_guc(key, val, false)
  }

  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
    let key = key.to_ascii_lowercase();
    if let Some(val) = self.guc.map.get(&key) {
      return Some(Cow::Borrowed(val.as_str()));
    }
    if let Some(val) = self.engine.plugin.reg.borrow().get_guc(&key) {
      return Some(Cow::Owned(val.to_owned()));
    }
    Some(Cow::Owned(self.default_guc(&key)))
  }

  fn timeout_cfg(&self) -> TimeoutCfg {
    self.env.session_timeout
  }

  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    self.plan.portal.clear();
    self.plan.active_portal.replace(None);
    self.reset_output();
    if let Some(txn_rc) = self.txn.shared.take() {
      let _ = txn_rc.lock().await.rollback().await;
    }
    self
      .engine
      .release_active_txn(u32::try_from(self.advisory_session()).unwrap_or(0));
    self.release_xact_advisory().await;
    // Rolled-back writes must never reach a later statement's GIN commit.
    self.gin_discard();
    self.clear_pending_routine();
    self.txn.notify_buf.rollback();
    self.restore_local_guc();
    if let Err(rollback_err) = self.rollback_plugin_txn(TimeoutBudget::empty()).await {
      log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
    }
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.plan.cursor.clear();
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
    Ok(())
  }

  async fn mark_failed(&mut self) -> PgResult<()> {
    self.plan.portal.clear();
    self.reset_output();
    self.abort_statement().await
  }

  fn guc_delta(&self) -> GucDelta {
    GucDelta {
      setting_li: self
        .guc
        .map
        .iter()
        .filter(|(key, val)| self.guc.baseline.get(*key) != Some(*val))
        .map(|(key, val)| GucSetting {
          key: LocalHipStr::from(key.clone()),
          val: LocalHipStr::from(val.clone()),
        })
        .collect(),
    }
  }

  async fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
    self.apply_restored_guc_delta(delta).await
  }

  async fn copy_in_data(
    &mut self,
    data: &[u8],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let mut meter = match self.take_copy_meter() {
      Some(meter) => meter,
      None => self.cpu_meter().await?,
    };
    let before = meter.used_ns();
    let worker_meter = meter.child();
    let worker_used = Cell::new(0_u64);
    let tracked = meter
      .track(async {
        if abort.is_aborted() {
          if let Some(mut state) = self.output.copy_in_state.take() {
            let used = self.copy_in_discard(&mut state.decoder).await;
            worker_used.set(worker_used.get().saturating_add(used));
          }
          return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
        }
        let Some(mut state) = self.output.copy_in_state.take() else {
          return Err(pg_error(
            SQLSTATE_PROTOCOL_VIOLATION,
            "COPY data outside COPY FROM STDIN",
          ));
        };
        state.decoder.prime_worker_meter(worker_meter);
        let outcome = self
          .copy_in_feed(&state.payload, &mut state.decoder, data, timeout, abort)
          .await;
        match outcome {
          Ok(()) => match cpu::checkpoint().map_err(diag::cpu_diag) {
            Ok(()) => {
              self.output.copy_in_state = Some(state);
              Ok(())
            }
            Err(diag) => {
              let used = self.copy_in_discard(&mut state.decoder).await;
              worker_used.set(worker_used.get().saturating_add(used));
              Err(diag)
            }
          },
          Err(diag) => {
            let used = self.copy_in_discard(&mut state.decoder).await;
            worker_used.set(worker_used.get().saturating_add(used));
            Err(diag)
          }
        }
      })
      .await;
    let mut worker_delta = worker_used.get();
    if let Some(state) = self.output.copy_in_state.as_mut() {
      worker_delta = worker_delta.saturating_add(state.decoder.take_worker_cpu_ns());
    }
    meter.absorb(worker_delta);
    let result = self.finish_cpu(&meter, before, tracked);
    if result.is_err() {
      if let Some(mut state) = self.output.copy_in_state.take() {
        self.copy_in_discard(&mut state.decoder).await;
      }
      if self.txn.state == TransactionStatus::InTransaction {
        self.mark_failed().await?;
      }
    } else if self.output.copy_in_state.is_some() {
      self.store_copy_meter(meter);
    }
    result
  }

  async fn next_copy_out(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<CopyOutStep> {
    let mut meter = match self.take_copy_meter() {
      Some(meter) => meter,
      None => self.cpu_meter().await?,
    };
    let before = meter.used_ns();
    let tracked = meter
      .track(async {
        if abort.is_aborted() {
          self.discard_copy_out(timeout).await;
          return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
        }
        let stepped = {
          let Some(stream) = self.output.copy_out_stream.as_mut() else {
            return Ok(CopyOutStep::Done(String::from("COPY 0")));
          };
          let now_micro = self.env.stmt_now_micro;
          match stream.next(timeout, abort, now_micro).await {
            Ok(Some(chunk)) => Ok(CopyOutStep::Chunk(chunk)),
            Ok(None) => Ok(CopyOutStep::Done(command_tag("COPY", stream.row_cnt()))),
            Err(diag) => Err(diag),
          }
        };
        match stepped {
          Ok(step) => {
            cpu::checkpoint().map_err(diag::cpu_diag)?;
            if matches!(step, CopyOutStep::Done(_)) {
              self.finish_copy_out(timeout).await?;
            }
            Ok(step)
          }
          Err(diag) => {
            self.discard_copy_out(timeout).await;
            Err(diag)
          }
        }
      })
      .await;
    let result = self.finish_cpu(&meter, before, tracked);
    let done = matches!(&result, Ok(CopyOutStep::Done(_)));
    if result.is_ok() {
      if !done {
        self.store_copy_meter(meter);
      }
    } else if self.output.copy_out_stream.is_some() {
      self.discard_copy_out(timeout).await;
    }
    result
  }

  async fn copy_in_finish(&mut self, timeout: TimeoutBudget, abort: &AbortToken) -> PgResult<u64> {
    Box::pin(async move {
      let mut meter = match self.take_copy_meter() {
        Some(meter) => meter,
        None => self.cpu_meter().await?,
      };
      let before = meter.used_ns();
      let worker_meter = meter.child();
      let worker_used = Cell::new(0_u64);
      let tracked = meter
        .track(async {
          let Some(mut state) = self.output.copy_in_state.take() else {
            return Err(pg_error(
              SQLSTATE_PROTOCOL_VIOLATION,
              "COPY FROM STDIN is not active",
            ));
          };
          state.decoder.prime_worker_meter(worker_meter);
          let outcome = self
            .copy_in_finish_stream(&state.payload, &mut state.decoder, timeout, abort)
            .await;
          let used = state.decoder.take_worker_cpu_ns();
          worker_used.set(worker_used.get().saturating_add(used));
          // A failed `COPY` inside an explicit transaction must leave it in the
          // failed state instead of silently accepting the next statement.
          if outcome.is_err() && self.txn.state == TransactionStatus::InTransaction {
            self.mark_failed().await?;
          }
          outcome
        })
        .await;
      meter.absorb(worker_used.get());
      let result = self.finish_cpu(&meter, before, tracked);
      if result.is_err() {
        if let Some(mut state) = self.output.copy_in_state.take() {
          self.copy_in_discard(&mut state.decoder).await;
        }
        if self.txn.state == TransactionStatus::InTransaction {
          self.mark_failed().await?;
        }
      }
      result
    })
    .await
  }

  async fn copy_in_abort(&mut self) -> PgResult<()> {
    let mut worker_cpu = 0;
    if let Some(mut state) = self.output.copy_in_state.take() {
      worker_cpu = self.copy_in_discard(&mut state.decoder).await;
    }
    match self.take_copy_meter() {
      Some(mut meter) => {
        let before = meter.used_ns();
        meter.absorb(worker_cpu);
        self.finish_cpu(&meter, before, Ok(Ok(())))?;
      }
      None => self.drop_copy_meter(),
    }
    if self.txn.state == TransactionStatus::InTransaction {
      self.mark_failed().await?;
    } else {
      self.exec_rollback().await?;
    }
    Ok(())
  }
}

impl<B: KvClient> WireCpuSpi for EmbedSqlSession<B> {
  async fn begin_wire_meter(&mut self) -> PgResult<CpuMeter> {
    self.open_wire_meter().await
  }

  fn finish_wire_meter(&mut self, meter: CpuMeter) -> bool {
    self.close_wire_meter(meter)
  }
}
