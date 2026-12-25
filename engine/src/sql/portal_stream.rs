//! Incremental streaming portal lifecycle built atop `PhysExec::pull_portal`.

use core::cell::Cell;

use anydb_base::DatabaseId;
use anydb_exec::Error;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::RelTxn;
use anydb_spi_type::TableId;

use super::{
  exec_bridge::{exec_diag, plan_uses_ext},
  plan_run::delay_abortable,
  prelude::*,
  *,
};
use crate::{engine::OrgId, pl_host::RoutineTrampoline};

/// Options controlling one incremental [`EmbedSqlSession::pull_portal_stream`] batch.
pub(super) struct PortalPullReq<'a> {
  pub(super) max_row: u32,
  pub(super) result_fmt_li: &'a [FormatCode],
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  pub(super) resume: bool,
}

/// Shared read-only streamability predicate used by both simple and extended portals.
pub(super) fn is_readonly_select_plan(plan: &PlanIr) -> bool {
  plan.stmt_kind() == StmtKind::Select
    && plan.dml_cte_li.is_empty()
    && plan.sequence_li.is_empty()
    && !matches!(
      plan.node(plan.root()),
      Some(
        PlanNode::Ddl(_)
          | PlanNode::Explain(_)
          | PlanNode::Insert(_)
          | PlanNode::Update(_)
          | PlanNode::Delete(_)
          | PlanNode::Merge(_)
          | PlanNode::Copy(_)
      )
    )
    && !plan_uses_ext(&PlanIr::as_ref(plan))
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Returns whether a planned fast-exec statement should stream through `pull_portal`.
  pub(super) fn is_streamable_select(
    &self,
    plan: &PlanIr,
    point_fast: Option<&PointSelectFastPlan>,
    max_row: u32,
  ) -> bool {
    if !is_readonly_select_plan(plan) || self.txn.after_trigger.borrow().has_pending_deferred() {
      return false;
    }
    // Keep zero-txn single-row autocommit PK reads on their dedicated fast
    // path when no portal row limit forces incremental suspension.
    let zero_txn_fast = !self.txn.explicit
      && self.txn.shared.is_none()
      && max_row == 0
      && self.default_isolation_level().is_read_committed()
      && matches!(plan.node(plan.root()), Some(PlanNode::Project { .. }))
      && point_fast.is_some();
    !zero_txn_fast
  }

  /// Opens a streaming query portal without eagerly pulling any chunks.
  pub(super) async fn open_portal_stream(
    &mut self,
    req: PlanRunReq<'_>,
  ) -> PgResult<PortalStream<B>> {
    let PlanRunReq {
      plan,
      col_name_li,
      col_ty_li,
      col_tymod_li,
      budget,
      abort,
      max_row,
      param_li,
      catalog,
      ..
    } = req;
    self.txn.stale_schema_hit = false;
    let output_li = plan.output_li();
    let name_li = col_name_li.unwrap_or_else(|| {
      Rc::new(
        output_li
          .iter()
          .map(|out| {
            plan
              .name_li()
              .get(out.name_id as usize)
              .map_or_else(String::new, |name| name.as_str().to_owned())
          })
          .collect(),
      )
    });
    let ty_li =
      col_ty_li.unwrap_or_else(|| Rc::new(output_li.iter().map(|out| out.sql_type).collect()));
    let mod_li =
      col_tymod_li.unwrap_or_else(|| Rc::new(output_li.iter().map(|out| out.type_mod).collect()));
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    let fence_li = plan_schema_fence_li(&plan, catalog.as_ref());
    let schema_fence = fence_li.first().copied();
    let fence_armed = if explicit {
      !fence_li.is_empty()
    } else {
      fence_li
        .iter()
        .any(|fence| !self.engine.is_schema_fence_fresh(fence, Instant::now()))
    };
    check_plan_table_priv(
      &self.engine,
      &self.identity.auth,
      Some(catalog.as_ref()),
      &plan,
    )?;
    let fresh_txn = self.txn.shared.is_none();
    if fresh_txn {
      self.txn.shared = Some(Rc::new(Mutex::new(
        self
          .begin_txn_with(budget, self.default_isolation_level())
          .await?,
      )));
    }
    let Some(txn_rc) = self.txn.shared.clone() else {
      return Err(internal("transaction was not started"));
    };
    let snap_res = {
      let mut guard = txn_rc.lock().await;
      guard.set_budget(budget);
      guard.set_lock_wait_ms(self.effective_timeout().lock_ms);
      if fence_armed {
        for fence in &fence_li {
          if fence.table_id.get() > TableId::STATIC_MAX {
            guard.set_schema_fence(*fence);
          }
        }
      }
      let snap = if explicit && !fresh_txn {
        guard.begin_stmt_snapshot().await
      } else {
        guard.pin_autocommit_snapshot()
      };
      snap.map(|()| {
        (
          guard.overlay().is_none_or(|overlay| overlay.is_empty()),
          guard.stmt_read_ts(),
        )
      })
    };
    let (overlay_empty, stmt_read_ts) = match snap_res {
      Ok(pair) => pair,
      Err(err) => {
        if explicit {
          self.txn.state = TransactionStatus::FailedTransaction;
        } else {
          pinned(|| self.discard_idle_txn(budget)).await;
        }
        return Err(store_error_diag(err));
      }
    };
    let gin_pushdown_ok = !explicit && self.engine.tier2.gin_snapshot_ready(stmt_read_ts);
    let backend_pid = self.backend_pid();
    let eval_effect = Rc::new(RefCell::new(EvalEffect::default()));
    eval_effect
      .borrow_mut()
      .set_time_zone_name(self.effective_time_zone_str());
    let guc_update_li = Rc::new(RefCell::new(Vec::new()));
    let stream_res = {
      let bridge = BridgeCtx {
        engine: self.engine.as_ref(),
        engine_rc: Rc::clone(&self.engine),
        auth: &self.identity.auth,
        auth_clone: self.identity.auth.clone(),
        login_role_name: self.identity.login_auth.principal_name.as_ref(),
        bypass_rls: self.identity.bypass_rls,
        txn: txn_rc,
        static_rel_txn: Some(Rc::clone(&self.txn.static_rel_txn)),
        overlay_empty,
        explicit_txn: explicit,
        txn_start_ts: stmt_read_ts,
        stmt_now_micro: self.env.stmt_now_micro,
        gin_pending: Rc::clone(&self.txn.gin_pending),
        hnsw_pending: Rc::clone(&self.txn.hnsw_pending),
        fk_ref_cache: Rc::clone(&self.txn.fk_ref_cache),
        sequence: Rc::clone(&self.sequence),
        gin_pushdown_ok,
        catalog: Some(Rc::clone(&catalog)),
        transition_table_map: None,
        after_trigger: Rc::clone(&self.txn.after_trigger),
        guc: &self.guc.map,
        guc_update_li: Rc::clone(&guc_update_li),
        budget,
        lock_timeout_ms: self.effective_timeout().lock_ms,
        abort,
        backend_pid,
        usage_snapshot: OnceCell::new(),
        effect: Rc::clone(&eval_effect),
        stale_schema: Cell::new(false),
        listening_channel_li: self.engine.tier2.listening_channel_li(
          self.env.tier2_id,
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
        ),
        tier2_id: self.env.tier2_id,
        trampoline: RoutineTrampoline::default(),
      };
      let res = prepare_query_stream_rc(
        &bridge,
        plan,
        param_li,
        StreamInit {
          explicit,
          max_row,
          schema_fence,
          fence_armed,
          col_name_li: name_li,
          col_ty_li: ty_li,
          col_tymod_li: mod_li,
        },
      )
      .await;
      (res, bridge.stale_schema.get())
    };
    match stream_res {
      (Ok(stream), _) => Ok(stream),
      (Err(diag), stale) => {
        if stale {
          self.txn.stale_schema_hit = true;
        }
        if explicit {
          self.txn.state = TransactionStatus::FailedTransaction;
        } else {
          pinned(|| self.discard_idle_txn(budget)).await;
        }
        Err(diag)
      }
    }
  }

  /// Returns whether an autocommit transaction has non-storage mutations to commit.
  pub(super) fn autocommit_txn_dirty(&self) -> bool {
    !self.txn.notify_buf.is_empty()
      || !self.txn.gin_pending.borrow().is_empty()
      || !self.txn.hnsw_pending.borrow().is_empty()
      || !self.txn.pending_routine_li.is_empty()
  }

  /// Options controlling one incremental portal pull.
  pub(super) fn pull_req<'a>(
    max_row: u32,
    result_fmt_li: &'a [FormatCode],
    budget: TimeoutBudget,
    abort: &'a AbortToken,
    resume: bool,
  ) -> PortalPullReq<'a> {
    PortalPullReq {
      max_row,
      result_fmt_li,
      budget,
      abort,
      resume,
    }
  }

  /// Pulls at most one extended-protocol batch directly into flat session output.
  pub(super) async fn pull_portal_stream(
    &mut self,
    stream: &mut PortalStream<B>,
    req: PortalPullReq<'_>,
  ) -> PgResult<bool> {
    let PortalPullReq {
      max_row,
      result_fmt_li,
      budget,
      abort,
      resume,
    } = req;
    let limit = (max_row > 0).then_some(max_row as usize);
    stream.budget = budget;
    stream.abort = abort.clone();
    stream.exec_ctx.budget = budget;
    stream.exec_ctx.abort = Some(abort.clone());
    if resume {
      stream.exec_ctx.resume(limit);
    }
    self.reset_output();
    let has_cols = !stream.col_ty_li.is_empty();
    let col_ty_li = Rc::clone(&stream.col_ty_li);
    let (col_fmt_li, time_zone) = if has_cols {
      self.begin_flat_encode(
        Rc::clone(&stream.col_name_li),
        Rc::clone(&col_ty_li),
        Rc::clone(&stream.col_tymod_li),
        result_fmt_li,
      )
    } else {
      (Vec::new(), None)
    };
    let mut mem_guard = stream.exec_ctx.reserve_mem(0).map_err(exec_diag)?;
    let cancel_tok = self.cancel_token();
    let mut row_cnt = 0_usize;
    loop {
      let chunk_res = match &cancel_tok {
        Some(token) => {
          match select(
            pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx),
            token.aborted(),
          )
          .await
          {
            Either::Left(res) => res,
            Either::Right(()) => {
              drop(mem_guard);
              self.reset_output();
              let _ = pinned(|| self.abort_statement()).await;
              return Err(self.remote_cancel_diag());
            }
          }
        }
        None => pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx).await,
      };
      match chunk_res {
        Ok(Some(chunk)) => {
          if let Err(err) = diag::check_deadline(budget) {
            drop(mem_guard);
            self.reset_output();
            return Err(err);
          }
          row_cnt = row_cnt.saturating_add(chunk.row_len());
          if has_cols {
            let added =
              match self.append_flat_chunk(&chunk, &col_ty_li, &col_fmt_li, time_zone.as_ref()) {
                Ok(added) => added,
                Err(err) => {
                  drop(mem_guard);
                  self.reset_output();
                  return Err(err);
                }
              };
            drop(chunk);
            if mem_guard.grow(added).is_err() {
              drop(mem_guard);
              self.reset_output();
              return Err(exec_diag(Error::WorkMemExceeded));
            }
          }
        }
        Ok(None) => break,
        Err(err) => {
          drop(mem_guard);
          self.reset_output();
          if let Error::Store(ref store_err) = err
            && is_schema_fence_err(store_err)
          {
            self.txn.stale_schema_hit = true;
          }
          return Err(exec_diag(err));
        }
      }
    }
    drop(mem_guard);
    if let Err(err) = diag::check_deadline(budget) {
      self.reset_output();
      return Err(err);
    }
    stream.row_cnt = stream.row_cnt.saturating_add(row_cnt);
    Ok(stream.exec_ctx.suspended)
  }

  /// Finalizes transaction, host state, GUCs and notifications once a stream exhausts.
  pub(super) async fn finish_portal_stream(&mut self, stream: PortalStream<B>) -> PgResult<String> {
    let PortalStream {
      exec,
      exec_ctx,
      guc_update_li,
      eval_effect,
      explicit,
      budget,
      abort,
      schema_fence,
      fence_armed,
      row_cnt,
      ..
    } = stream;
    drop(exec);
    drop(exec_ctx);
    if let Some(txn_rc_end) = self.txn.shared.as_ref() {
      txn_rc_end.lock().await.end_stmt_snapshot();
    }
    let (staged, sleep_sec) = {
      let effect = eval_effect.borrow();
      (self.stage_eval_notify(&effect), effect.sleep_sec)
    };
    let pre_commit_res = match staged {
      Ok(()) if sleep_sec.is_finite() && sleep_sec > 0.0 => {
        pinned(|| delay_abortable(sleep_sec, &abort, budget)).await
      }
      Ok(()) => Ok(()),
      Err(err) => Err(err),
    };
    if let Err(err) = pre_commit_res {
      if explicit {
        self.txn.state = TransactionStatus::FailedTransaction;
      } else {
        pinned(|| self.discard_idle_txn(budget)).await;
      }
      return Err(err);
    }
    let mut guc_write_li = guc_update_li.borrow_mut().drain(..).collect::<Vec<_>>();
    if !explicit {
      guc_write_li.retain(|write| !write.is_local);
      if !guc_write_li.is_empty()
        && let Err(err) = pinned(|| self.apply_guc_write_li(guc_write_li, budget)).await
      {
        pinned(|| self.discard_idle_txn(budget)).await;
        return Err(err);
      }
      if self.txn.shared.is_some()
        && self.txn.after_trigger.borrow().has_pending_deferred()
        && let Err(err) = pinned(|| self.flush_deferred_triggers(budget, &abort)).await
      {
        pinned(|| self.discard_idle_txn(budget)).await;
        return Err(err);
      }
      AfterTriggerState::clear_all(&self.txn.after_trigger).await;
      if let Some(txn_rc) = self.txn.shared.take() {
        let dirty = self.autocommit_txn_dirty();
        let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
        if !pristine && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await {
          pinned(|| self.discard_idle_txn(budget)).await;
          return Err(err);
        }
        if fence_armed
          && !pristine
          && let Some(fence) = schema_fence
        {
          self
            .engine
            .record_schema_fence_verified(&fence, Instant::now());
        }
      }
      if self.engine.cluster.advisory.held_cnt() > 0 {
        pinned(|| self.release_xact_advisory()).await;
      }
      if !self.txn.notify_buf.is_empty() {
        let committed = self.txn.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          &committed,
        );
      }
      self.txn.start = None;
      self.txn.state = TransactionStatus::Idle;
    } else if !guc_write_li.is_empty()
      && let Err(err) = pinned(|| self.apply_guc_write_li(guc_write_li, budget)).await
    {
      self.txn.state = TransactionStatus::FailedTransaction;
      return Err(err);
    }
    self.env.metric.record_request();
    Ok(command_tag("SELECT", row_cnt))
  }

  /// Drops an idle autocommit transaction after stream error or early portal close.
  pub(super) async fn discard_idle_txn(&mut self, budget: TimeoutBudget) {
    if let Some(txn_rc) = self.txn.shared.take() {
      let _ = txn_rc.lock().await.rollback().await;
    }
    if let Some(rel_txn) = self.txn.static_rel_txn.lock().await.take() {
      let _ = rel_txn.rollback().await;
    }
    self.release_xact_advisory().await;
    self.gin_discard();
    self.clear_pending_routine();
    self.txn.notify_buf.rollback();
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    self.restore_local_guc();
    if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
      log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
    }
    self.txn.read_only = false;
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
  }
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  pub(super) async fn bind_inner(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let BindReq {
      portal,
      stmt,
      param_format_li,
      param_val_li,
      result_format_li,
    } = req;
    self.sync_plugin_scope();
    if !self.plan.prepared.contains_key(stmt) {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "unknown statement",
      ));
    }
    let needs_rebind = self
      .plan
      .prepared
      .get(stmt)
      .is_some_and(|p| p.can_fast_exec && self.cached_plan_entry(p).is_none());
    if needs_rebind {
      pinned(|| self.refresh_prepared_on_bind(stmt)).await?;
    }
    let already_active = self.plan.portal.get(portal).is_some_and(|p| p.active);
    if !already_active && self.plan.portal.values().filter(|p| p.active).count() >= PORTAL_CAP {
      return Err(pg_error("54000", "too many open portals in this session"));
    }
    let col_cnt = self
      .plan
      .prepared
      .get(stmt)
      .map_or(0, |p| p.col_ty_li.len());
    // Rebinding the unnamed portal is the extended-protocol hot path, so the
    // existing entry keeps its string and vector capacity.
    if !self.plan.portal.contains_key(portal) {
      self
        .plan
        .portal
        .insert(portal.to_owned(), Portal::default());
    }
    let bound = self
      .plan
      .portal
      .get_mut(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    bound.active = true;
    bound.stmt.clear();
    bound.stmt.push_str(stmt);
    expand_format_code_li_into(
      param_format_li,
      param_val_li.len(),
      &mut bound.param_format_li,
    )?;
    expand_format_code_li_into(result_format_li, col_cnt, &mut bound.result_format_li)?;
    bound.param_buf.clear();
    let total_byte: usize = param_val_li
      .iter()
      .map(|val| val.map_or(0, <[u8]>::len))
      .sum();
    bound.param_buf.reserve(total_byte);
    bound.param_span_li.clear();
    bound.param_span_li.reserve(param_val_li.len());
    for value in param_val_li {
      match value {
        Some(raw) => {
          let start = u32::try_from(bound.param_buf.len()).map_err(|_| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "bind parameters exceed 4 GiB",
            )
          })?;
          bound.param_buf.extend_from_slice(raw);
          let end = u32::try_from(bound.param_buf.len()).map_err(|_| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "bind parameters exceed 4 GiB",
            )
          })?;
          bound.param_span_li.push(Some((start, end)));
        }
        None => bound.param_span_li.push(None),
      }
    }
    bound.row_off = 0;
    let prev_stream = bound.stream.take();
    let prev_cache = bound.cache.take();
    if let Some(cache) = prev_cache {
      self.recycle_output_cache(cache);
    }
    if let Some(stream) = prev_stream {
      let explicit = stream.explicit;
      let budget = stream.budget;
      drop(stream);
      if !explicit && !self.txn.explicit && self.txn.state == TransactionStatus::Idle {
        pinned(|| self.discard_idle_txn(budget)).await;
      }
    }
    Ok(())
  }

  /// Rebinds a prepared statement whose cached table versions became stale before `Bind`.
  #[cold]
  async fn refresh_prepared_on_bind(&mut self, stmt: &str) -> PgResult<()> {
    let Some((trimmed_sql, param_type_li)) = self
      .plan
      .prepared
      .get(stmt)
      .map(|p| (Rc::clone(&p.trimmed_sql), p.cache_param_type_li.clone()))
    else {
      return Ok(());
    };
    let catalog = self.catalog_snapshot(TimeoutBudget::empty()).await?;
    let bound = self.bind_cached_typed(&catalog, &trimmed_sql, &param_type_li);
    let entry = self.abort_if_in_txn(bound).await?;
    let cached_plan = self.make_cached_plan(Rc::clone(&entry));
    if let Some(prepared) = self.plan.prepared.get_mut(stmt) {
      prepared.cached_plan = Some(cached_plan);
      prepared.can_fast_exec = entry.can_fast_exec;
      prepared.col_name_li = Rc::clone(&entry.col_name_li);
      prepared.col_ty_li = Rc::clone(&entry.col_ty_li);
      prepared.col_tymod_li = Rc::clone(&entry.col_tymod_li);
    }
    Ok(())
  }
}
