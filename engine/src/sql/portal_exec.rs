//! Extended-query portal execution.

use anydb_base::DatabaseId;
use anydb_kv::KvClient;

use super::{
  portal_stream::StreamPull,
  prelude::*,
  retry::{StaleRebindOut, StaleRebindReq},
  *,
};

struct StreamOutMeta<'a> {
  name_li: Rc<Vec<String>>,
  ty_li: Rc<Vec<SqlType>>,
  tymod_li: Rc<Vec<i32>>,
  fmt_li: &'a [FormatCode],
  tag: String,
}

/// Statement CPU meter and usage baseline carried through one portal execution.
struct PortalRunMeter {
  meter: CpuMeter,
  before: u64,
}

/// Prepared metadata shared by fast and slow portal execution arms.
struct PortalExecCtx<'a> {
  portal: &'a str,
  catalog: &'a Rc<EmbedCatalog>,
  trimmed_sql: &'a Rc<str>,
  param_oid_li: &'a Rc<Vec<u32>>,
  result_fmt_li: &'a [FormatCode],
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Mutable output column metadata updated on a prepared-plan cache miss.
struct PortalColMeta<'a> {
  name_li: &'a mut Rc<Vec<String>>,
  ty_li: &'a mut Rc<Vec<SqlType>>,
  tymod_li: &'a mut Rc<Vec<i32>>,
}

/// Run outcome returned by the single metered portal execution future.
enum PortalRunErr {
  Prep(Box<PgDiag>),
  Run(Box<PgDiag>),
}

/// CPU-metered outcome of [`EmbedSqlSession::run_portal`].
type PortalRunOut = anydb_base::Result<PgResult<(usize, usize, bool)>>;

/// Failed portal preparation facts passed to the cold cleanup helper.
struct PortalPrepFail<'a, B: KvClient> {
  engine: &'a Rc<EngineCtx<B>>,
  portal: &'a str,
  session_pid: u32,
  timeout: TimeoutBudget,
  meter: CpuMeter,
  before: u64,
  resumed: bool,
  diag: Box<PgDiag>,
}

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn abort_if_in_txn<T>(&mut self, res: PgResult<T>) -> PgResult<T> {
    if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
      let _ = pinned(|| self.abort_statement()).await;
    }
    res
  }

  /// Acquires the implicit table locks of a planned statement given its SQL.
  ///
  /// Portal and `EXECUTE` fast paths bypass `dispatch`, so they parse the
  /// inner statement here to reuse the same lock collection and autocommit
  /// prewrite guard as simple statements.
  pub(in crate::sql) async fn acquire_sql_table_locks(
    &mut self,
    sql: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Ok(parsed) = parse(sql) else {
      return Ok(());
    };
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    if let Err(diag) = pinned(|| self.acquire_statement_table_locks(&parsed, stmt_id, budget)).await
    {
      if self.txn.state == TransactionStatus::InTransaction {
        let _ = pinned(|| self.abort_statement()).await;
      }
      return Err(diag);
    }
    if self.txn.state == TransactionStatus::Idle
      && ast_writes(&parsed, stmt_id)
      && !matches!(parsed.stmt(stmt_id), Stmt::Copy(_))
      && let Err(diag) = pinned(|| self.guard_statement_table_locks(budget)).await
    {
      return Err(diag);
    }
    Ok(())
  }

  /// Releases autocommit table locks after one portal or `EXECUTE` run.
  async fn finish_autocommit_locks(
    &mut self,
    budget: TimeoutBudget,
    outcome: PgResult<()>,
  ) -> PgResult<()> {
    if self.txn.state == TransactionStatus::Idle {
      if outcome.is_err() && self.txn.shared.is_some() {
        let txn_rc = self.txn.shared.take();
        if let Some(txn_rc) = txn_rc {
          let _ = pinned(|| async { txn_rc.lock().await.rollback().await }).await;
        }
      }
      let release_budget = if outcome.is_ok() {
        budget
      } else {
        TimeoutBudget::empty()
      };
      let release = pinned(|| self.release_table_locks_durable(release_budget)).await;
      if outcome.is_ok() {
        release?;
      }
    }
    outcome
  }

  /// Reuses the session's cached catalog for a live-lease autocommit point select
  /// when the database epoch, residency, and org ACL state are unchanged.
  fn try_reuse_point_catalog(&self, is_ro_point: bool) -> Option<Rc<EmbedCatalog>> {
    if !is_ro_point || !self.engine.is_node_lease_live() {
      return None;
    }
    let cached = self.plan.cached_catalog.as_ref()?;
    let org_id = self.identity.auth.org_id;
    let db_id = self.identity.auth.db_id;
    if !self.engine.db_loaded(org_id, db_id)
      || self.engine.db_epoch(org_id, db_id) != self.plan.cached_epoch
      || !self.engine.catalog.dir.borrow().org_dbs_loaded(org_id)
    {
      return None;
    }
    let org_key = (org_id, DatabaseId::new(0));
    if self.engine.inval.db_state.borrow().contains_key(&org_key)
      && !self.engine.db_loaded(org_id, DatabaseId::new(0))
    {
      return None;
    }
    Some(Rc::clone(cached))
  }

  /// Decodes a portal's flat-buffered parameters without cloning raw byte buffers.
  pub(super) fn decode_bound_param_li(
    &self,
    portal: &str,
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
  ) -> PgResult<Vec<OwnedDatum>> {
    self.decode_portal_param_li_inner(portal, catalog, plan, param_oid_li, Some(param_fmt_li))
  }

  /// Decodes a portal's flat-buffered parameters borrowing its stored format codes.
  fn decode_portal_param_li_borrowed(
    &self,
    portal: &str,
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
  ) -> PgResult<Vec<OwnedDatum>> {
    self.decode_portal_param_li_inner(portal, catalog, plan, param_oid_li, None)
  }

  fn decode_portal_param_li_inner(
    &self,
    portal: &str,
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
    param_fmt_override: Option<&[FormatCode]>,
  ) -> PgResult<Vec<OwnedDatum>> {
    let bound = self
      .plan
      .portal
      .get(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    if bound.param_span_li.is_empty() {
      return Ok(Vec::new());
    }
    let fmt_li = param_fmt_override.unwrap_or(&bound.param_format_li);
    match plan {
      Some(plan) => Self::decode_param_li(
        catalog,
        plan,
        param_oid_li,
        fmt_li,
        &bound.param_buf,
        &bound.param_span_li,
      ),
      None => Self::decode_param_li_oid(
        catalog,
        param_oid_li,
        fmt_li,
        &bound.param_buf,
        &bound.param_span_li,
      ),
    }
  }

  /// Moves the session's materialized output buffers into a [`PortalCache`].
  fn take_output_cache(&mut self) -> PortalCache {
    PortalCache {
      col_name_li: take(&mut self.output.col_name_li),
      col_ty_li: take(&mut self.output.col_ty_li),
      col_tymod_li: take(&mut self.output.col_tymod_li),
      col_fmt_li: take(&mut self.output.col_fmt_li),
      row_li: take(&mut self.output.out_row_li),
      flat_buf: take(&mut self.output.out_flat_buf),
      flat_span_li: take(&mut self.output.out_flat_span_li),
      flat_row_cnt: take(&mut self.output.out_flat_row_cnt),
      flat_col_cnt: take(&mut self.output.out_flat_col_cnt),
      tag: take(&mut self.output.out_tag),
      copy_out: take(&mut self.output.out_copy),
      copy_in: take(&mut self.output.out_copy_in),
    }
  }

  /// Rebinds one prepared statement after a stale-schema fence hit.
  async fn rebind_stale_portal(
    &mut self,
    portal: &str,
    trimmed_sql: &str,
    param_oid_li: &[u32],
    budget: TimeoutBudget,
  ) -> PgResult<StaleRebindOut> {
    let (stmt_name, param_fmt_li) = self
      .plan
      .portal
      .get(portal)
      .map(|b| (b.stmt.clone(), b.param_format_li.clone()))
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    self
      .rebind_stale_prepared(StaleRebindReq {
        stmt_name: &stmt_name,
        sql: trimmed_sql,
        portal,
        param_oid_li,
        param_fmt_li: &param_fmt_li,
        budget,
      })
      .await
  }

  /// Stores one pulled streaming batch into `self`'s flat output buffers and `PortalCache`.
  fn build_stream_cache(
    &mut self,
    pull: &mut StreamPull,
    meta: StreamOutMeta<'_>,
  ) -> PgResult<PortalCache> {
    if !meta.ty_li.is_empty() {
      self.encode_flat_chunk_li(
        &mut pull.chunk_li,
        meta.name_li,
        meta.ty_li,
        meta.tymod_li,
        meta.fmt_li,
      )?;
    } else {
      self.output.out_row_li.clear();
      self.output.col_tymod_li = None;
      self.output.col_fmt_li.clear();
    }
    let mut cache = self.take_output_cache();
    cache.tag = meta.tag;
    cache.copy_out = None;
    cache.copy_in = None;
    Ok(cache)
  }

  /// Finishes one metered portal run after [`Self::run_portal`] completes.
  async fn finish_portal_run<'s>(
    &'s mut self,
    portal: &str,
    run: PortalRunMeter,
    result: PortalRunOut,
  ) -> PgResult<ExecOutput<'s>> {
    let PortalRunMeter { meter, before } = run;
    let result = self.finish_cpu(&meter, before, result);
    if let Err(err) = meter.check() && !matches!(result, Ok((_, _, false))) {
      self.plan.active_portal.replace(None);
      pinned(|| self.close_portal(portal)).await?;
      if self.txn.state == TransactionStatus::InTransaction {
        self.txn.state = TransactionStatus::FailedTransaction;
      }
      return result.and(Err(diag::cpu_diag(err)));
    }
    let (offset, end, suspended) = match result {
      Ok(range) => range,
      Err(diag) => { self.plan.active_portal.replace(None); return Err(diag); }
    };
    let copy_pending = self.plan.portal.get(portal).and_then(|p| p.cache.as_ref())
      .is_some_and(|cache| cache.copy_out.is_some() || cache.copy_in.is_some());
    if copy_pending {
      self.store_copy_meter(meter);
    } else if suspended && let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.cpu = Some(meter);
    }
    let cache = self.plan.portal.get(portal).and_then(|p| p.cache.as_ref())
      .ok_or_else(|| internal("portal cache is missing"))?;
    self.plan.active_portal.replace(None);
    Ok(cache.to_output(offset, end, suspended))
  }

  #[cold]
  async fn run_portal_existing_stream(
    &mut self,
    portal: &str,
    mut stream: PortalStream<B>,
    max_row: u32,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    let mut pull = match self.pull_portal_stream(&mut stream, max_row, budget, abort, true).await {
      Ok(pull) => pull,
      Err(diag) => {
        let explicit = stream.explicit;
        drop(stream);
        if explicit { self.txn.state = TransactionStatus::FailedTransaction; }
        else { self.discard_idle_txn(budget).await; }
        if explicit {
          return Err(diag);
        }
        return self.finish_autocommit_locks(TimeoutBudget::empty(), Err(diag)).await.map(|()| false);
      }
    };
    let (col_name_li, col_ty_li, col_tymod_li) = (
      Rc::clone(&stream.col_name_li), Rc::clone(&stream.col_ty_li), Rc::clone(&stream.col_tymod_li),
    );
    let result_fmt_li = self.plan.portal.get(portal)
      .map_or_else(Vec::new, |bound| bound.result_format_li.clone());
    self.reset_output();
    let suspended = pull.suspended;
    let (tag, kept_stream) = if pull.suspended {
      (String::new(), Some(stream))
    } else {
      let tag = match self.finish_portal_stream(stream).await {
        Ok(tag) => tag,
        Err(diag) => {
          return self.finish_autocommit_locks(TimeoutBudget::empty(), Err(diag)).await.map(|()| false);
        }
      };
      self.finish_autocommit_locks(budget, Ok(())).await?;
      (tag, None)
    };
    let cache_res = self.build_stream_cache(
      &mut pull,
      StreamOutMeta { name_li: col_name_li, ty_li: col_ty_li, tymod_li: col_tymod_li, fmt_li: &result_fmt_li, tag },
    );
    let built = self.abort_if_in_txn(cache_res).await?;
    cpu::checkpoint().map_err(diag::cpu_diag)?;
    if let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.row_off = 0; bound.stream = kept_stream; bound.cache = Some(built);
    }
    Ok(suspended)
  }

  #[cold]
  async fn bind_portal_miss(
    &mut self,
    portal: &str,
    catalog: &Rc<EmbedCatalog>,
    trimmed_sql: &Rc<str>,
  ) -> PgResult<(Rc<CachedPlanEntry>, Rc<Vec<String>>, Rc<Vec<SqlType>>, Rc<Vec<i32>>)> {
    let (stmt_name, cache_param_type_li) = {
      let bound = self.plan.portal.get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
      let prepared = self.plan.prepared.get(&bound.stmt)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
      (bound.stmt.clone(), prepared.cache_param_type_li.clone())
    };
    let entry = {
      let bound = self.bind_cached_typed(catalog, trimmed_sql, &cache_param_type_li);
      self.abort_if_in_txn(bound).await?
    };
    let cached_plan = self.make_cached_plan(Rc::clone(&entry));
    let (col_name_li, col_ty_li, col_tymod_li) = (
      Rc::clone(&entry.col_name_li), Rc::clone(&entry.col_ty_li), Rc::clone(&entry.col_tymod_li),
    );
    if let Some(prepared) = self.plan.prepared.get_mut(&stmt_name) {
      prepared.cached_plan = Some(cached_plan);
      prepared.can_fast_exec = entry.can_fast_exec;
      prepared.col_name_li = Rc::clone(&col_name_li);
      prepared.col_ty_li = Rc::clone(&col_ty_li);
      prepared.col_tymod_li = Rc::clone(&col_tymod_li);
    }
    Ok((entry, col_name_li, col_ty_li, col_tymod_li))
  }

  #[cold]
  async fn run_portal_streamed(
    &mut self,
    portal: &str,
    req: PlanRunReq<'_>,
    max_row: u32,
    param_oid_li: &Rc<Vec<u32>>,
  ) -> PgResult<bool> {
    let (trimmed_sql, budget, abort, result_fmt_li) = (req.sql, req.budget, req.abort, req.result_fmt_li);
    let stream_res = async {
      let mut stream = self.open_portal_stream(PlanRunReq {
        sql: trimmed_sql, plan: Rc::clone(&req.plan), point_fast: req.point_fast,
        point_update: req.point_update, col_name_li: req.col_name_li, col_ty_li: req.col_ty_li,
        col_tymod_li: req.col_tymod_li, budget, abort, max_row: (max_row > 0).then_some(max_row as usize),
        param_li: req.param_li, result_fmt_li, catalog: req.catalog,
      }).await?;
      match self.pull_portal_stream(&mut stream, max_row, budget, abort, false).await {
        Ok(pull) => Ok((stream, pull)),
        Err(diag) => {
          let explicit = stream.explicit;
          drop(stream);
          if explicit { self.txn.state = TransactionStatus::FailedTransaction; }
          else { self.discard_idle_txn(budget).await; }
          Err(diag)
        }
      }
    }.await;
    let (stream, mut pull) = match stream_res {
      Ok(ok) => ok,
      Err(diag) => {
        if !self.take_stale_schema_retry() { return Err(diag); }
        let StaleRebindOut { entry, param_li, catalog } =
          self.rebind_stale_portal(portal, trimmed_sql, param_oid_li, budget).await?;
        let mut retry_stream = self.open_portal_stream(PlanRunReq {
          sql: trimmed_sql, plan: Rc::clone(&entry.plan), point_fast: entry.point_fast.clone(),
          point_update: entry.point_update.clone(), col_name_li: Some(Rc::clone(&entry.col_name_li)),
          col_ty_li: Some(Rc::clone(&entry.col_ty_li)), col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
          budget, abort, max_row: (max_row > 0).then_some(max_row as usize), param_li, result_fmt_li, catalog,
        }).await?;
        let pull = match self.pull_portal_stream(&mut retry_stream, max_row, budget, abort, false).await {
          Ok(pull) => pull,
          Err(err) => { drop(retry_stream); self.discard_idle_txn(budget).await; return Err(err); }
        };
        (retry_stream, pull)
      }
    };
    let (out_name_li, out_ty_li, out_mod_li) = (
      Rc::clone(&stream.col_name_li), Rc::clone(&stream.col_ty_li), Rc::clone(&stream.col_tymod_li),
    );
    let suspended = pull.suspended;
    let (tag, kept_stream) = if pull.suspended {
      (String::new(), Some(stream))
    } else {
      (self.finish_portal_stream(stream).await?, None)
    };
    let cache_res = self.build_stream_cache(
      &mut pull,
      StreamOutMeta { name_li: out_name_li, ty_li: out_ty_li, tymod_li: out_mod_li, fmt_li: result_fmt_li, tag },
    );
    let built = self.abort_if_in_txn(cache_res).await?;
    cpu::checkpoint().map_err(diag::cpu_diag)?;
    if let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.row_off = 0; bound.stream = kept_stream; bound.cache = Some(built);
    }
    Ok(suspended)
  }

  #[cold]
  async fn rebind_and_run_plan(&mut self, ctx: &PortalExecCtx<'_>) -> PgResult<()> {
    let StaleRebindOut { entry, param_li, catalog } =
      self.rebind_stale_portal(ctx.portal, ctx.trimmed_sql, ctx.param_oid_li, ctx.budget).await?;
    self.run_plan_cancellable(PlanRunReq {
      sql: ctx.trimmed_sql, plan: Rc::clone(&entry.plan), point_fast: entry.point_fast.clone(),
      point_update: entry.point_update.clone(), col_name_li: Some(Rc::clone(&entry.col_name_li)),
      col_ty_li: Some(Rc::clone(&entry.col_ty_li)), col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
      budget: ctx.budget, abort: ctx.abort, max_row: None, param_li, result_fmt_li: ctx.result_fmt_li, catalog,
    }).await
  }

  #[cold]
  async fn run_portal_slow_dispatch(
    &mut self,
    ctx: &PortalExecCtx<'_>,
    cached_entry: Option<&Rc<CachedPlanEntry>>,
  ) -> PgResult<()> {
    let bound_entry = cached_entry.map(|hit| Rc::clone(&hit.plan)).or_else(|| {
      let cache_param_type_li = self.plan.portal.get(ctx.portal)
        .and_then(|bound| self.plan.prepared.get(&bound.stmt))
        .map(|prepared| prepared.cache_param_type_li.clone())?;
      self.bind_cached_typed(ctx.catalog, ctx.trimmed_sql, &cache_param_type_li).ok().map(|entry| Rc::clone(&entry.plan))
    });
    let decoded = self.decode_portal_param_li_borrowed(ctx.portal, ctx.catalog, bound_entry.as_deref(), ctx.param_oid_li);
    let param_li = self.abort_if_in_txn(decoded).await?;
    let result = match self.cancel_token() {
      Some(token) => match select(
        Box::pin(self.dispatch(DispatchReq {
          sql: ctx.trimmed_sql, budget: ctx.budget, abort: ctx.abort, max_row: None, param_li, result_fmt_li: ctx.result_fmt_li,
        })),
        token.aborted(),
      ).await {
        Either::Left(result) => result,
        Either::Right(()) => {
          let _ = pinned(|| self.abort_statement()).await;
          return Err(self.remote_cancel_diag());
        }
      },
      None => Box::pin(self.dispatch(DispatchReq {
        sql: ctx.trimmed_sql, budget: ctx.budget, abort: ctx.abort, max_row: None, param_li, result_fmt_li: ctx.result_fmt_li,
      })).await,
    };
    self.abort_if_in_txn(result).await?;
    let built = self.take_output_cache();
    if let Some(bound) = self.plan.portal.get_mut(ctx.portal) { bound.row_off = 0; bound.cache = Some(built); }
    Ok(())
  }

  async fn run_portal(
    &mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    is_ro_point: bool,
  ) -> PgResult<(usize, usize, bool)> {
    self.plan.active_portal.replace(Some(portal.to_owned()));
    let budget = self.statement_budget(timeout);
    if self.txn.state == TransactionStatus::FailedTransaction && !self.portal_is_txn_control(portal) {
      return Err(failed_txn_diag());
    }
    if abort.is_aborted() {
      let _ = pinned(|| self.abort_statement()).await;
      return Err(self.remote_cancel_diag());
    }
    self.sync_plugin_scope();

    let mut streamed_this_call = false;
    let mut stream_suspended = false;
    let mut need_checkpoint = false;
    let existing_stream = self.plan.portal.get_mut(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
      .stream.take();

    if let Some(stream) = existing_stream {
      stream_suspended = pinned(|| self.run_portal_existing_stream(portal, stream, max_row, budget, abort)).await?;
      streamed_this_call = true;
    } else if self.plan.portal.get(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
      .cache.is_none()
    {
      let catalog = match self.try_reuse_point_catalog(is_ro_point) {
        Some(cached) => cached,
        None => {
          let snap = pinned(|| self.catalog_snapshot(budget)).await;
          self.abort_if_in_txn(snap).await?
        }
      };
      let (trimmed_sql, can_fast_exec, cached_entry, param_oid_li, mut col_name_li, mut col_ty_li, mut col_tymod_li) = {
        let bound = self.plan.portal.get(portal)
          .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
        let prepared = self.plan.prepared.get(&bound.stmt)
          .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
        let hit = self.cached_plan_entry(prepared);
        (
          Rc::clone(&prepared.trimmed_sql), prepared.can_fast_exec, hit,
          Rc::clone(&prepared.param_oid_li), Rc::clone(&prepared.col_name_li),
          Rc::clone(&prepared.col_ty_li), Rc::clone(&prepared.col_tymod_li),
        )
      };
      let result_fmt_li = self.plan.portal.get_mut(portal)
        .map_or_else(Vec::new, |bound| take(&mut bound.result_format_li));
      let ctx = PortalExecCtx {
        portal, catalog: &catalog, trimmed_sql: &trimmed_sql, param_oid_li: &param_oid_li,
        result_fmt_li: &result_fmt_li, budget, abort,
      };
      let exec_res = if can_fast_exec {
        let cols = PortalColMeta { name_li: &mut col_name_li, ty_li: &mut col_ty_li, tymod_li: &mut col_tymod_li };
        self.run_portal_fast(&ctx, cached_entry, cols, max_row).await
      } else {
        pinned(|| self.run_portal_slow_dispatch(&ctx, cached_entry.as_ref())).await.map(|()| None)
      };
      if let Some(bound) = self.plan.portal.get_mut(portal) { bound.result_format_li = result_fmt_li; }
      if let Some(suspended) = exec_res? {
        stream_suspended = suspended;
        streamed_this_call = true;
      }
    } else {
      need_checkpoint = true;
    }

    let (offset, total, end, suspended) = {
      let bound = self.plan.portal.get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
      let Some(cache) = bound.cache.as_ref() else { return Err(internal("portal cache is missing")); };
      let total = cache.row_cnt();
      if streamed_this_call { (0, total, total, stream_suspended) } else {
        let offset = bound.row_off;
        let limit = if max_row == 0 { total } else { max_row as usize };
        let end = offset.saturating_add(limit).min(total);
        (offset, total, end, end < total)
      }
    };
    if let Some(bound) = self.plan.portal.get_mut(portal) { bound.row_off = end; }
    if need_checkpoint { cpu::checkpoint().map_err(diag::cpu_diag)?; }
    Ok((offset.min(total), end, suspended))
  }

  async fn run_portal_fast(
    &mut self,
    ctx: &PortalExecCtx<'_>,
    cached_entry: Option<Rc<CachedPlanEntry>>,
    cols: PortalColMeta<'_>,
    max_row: u32,
  ) -> PgResult<Option<bool>> {
    if self.txn.state == TransactionStatus::FailedTransaction { return Err(failed_txn_diag()); }
    self.reset_output();
    let entry = match cached_entry {
      Some(hit) => hit,
      None => {
        let (entry, name_li, ty_li, mod_li) = pinned(|| self.bind_portal_miss(ctx.portal, ctx.catalog, ctx.trimmed_sql)).await?;
        *cols.name_li = name_li; *cols.ty_li = ty_li; *cols.tymod_li = mod_li;
        entry
      }
    };
    let checked = self.check_read_only_plan(&entry.plan);
    self.abort_if_in_txn(checked).await?;
    let plan = Rc::clone(&entry.plan);
    let point_fast = entry.point_fast.clone();
    let point_update = entry.point_update.clone();
    let decoded = self.decode_portal_param_li_borrowed(ctx.portal, ctx.catalog, Some(&plan), ctx.param_oid_li);
    let param_li = self.abort_if_in_txn(decoded).await?;
    if let Err(diag) = pinned(|| self.acquire_sql_table_locks(ctx.trimmed_sql, ctx.budget)).await {
      return self
        .finish_autocommit_locks(TimeoutBudget::empty(), Err(diag))
        .await
        .map(|()| None);
    }
    let req = PlanRunReq {
      sql: ctx.trimmed_sql, plan, point_fast, point_update,
      col_name_li: Some(Rc::clone(cols.name_li)), col_ty_li: Some(Rc::clone(cols.ty_li)),
      col_tymod_li: Some(Rc::clone(cols.tymod_li)), budget: ctx.budget, abort: ctx.abort, max_row: None,
      param_li, result_fmt_li: ctx.result_fmt_li, catalog: Rc::clone(ctx.catalog),
    };
    if self.is_streamable_select(&req.plan, req.point_fast.as_deref(), max_row) {
      let streamed = pinned(|| self.run_portal_streamed(ctx.portal, req, max_row, ctx.param_oid_li)).await;
      return match streamed {
        Ok(true) => Ok(Some(true)),
        Ok(false) => {
          self.finish_autocommit_locks(ctx.budget, Ok(())).await?;
          Ok(Some(false))
        }
        Err(diag) => self
          .finish_autocommit_locks(TimeoutBudget::empty(), Err(diag))
          .await
          .map(|()| Some(false)),
      };
    }
    let outcome = self.run_plan_cancellable(req).await;
    let outcome = if outcome.is_err() && self.take_stale_schema_retry() {
      pinned(|| self.rebind_and_run_plan(ctx)).await
    } else { outcome };
    if outcome.is_err() && self.txn.state == TransactionStatus::InTransaction {
      let _ = pinned(|| self.abort_statement()).await;
    }
    self.finish_autocommit_locks(ctx.budget, outcome).await?;
    let built = self.take_output_cache();
    if let Some(bound) = self.plan.portal.get_mut(ctx.portal) { bound.row_off = 0; bound.cache = Some(built); }
    Ok(None)
  }

  /// Whether the portal runs a command that must still work in a failed block.
  ///
  /// `COMMIT`, `ROLLBACK` and `ROLLBACK TO SAVEPOINT` are the only statements
  /// PostgreSQL accepts after an error aborted the current transaction.
  fn portal_is_txn_control(&self, portal: &str) -> bool {
    let Some(sql) = self.plan.portal.get(portal)
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
      .map(|prepared| prepared.trimmed_sql.as_ref())
    else { return false; };
    is_txn_control_sql(strip_comment(sql).trim().trim_end_matches(';').trim())
  }
}

impl<B: KvClient> EmbedSqlSession<B> {
  #[cold]
  async fn fail_portal_prep<'s>(&'s mut self, fail: PortalPrepFail<'_, B>) -> PgResult<ExecOutput<'s>> {
    let PortalPrepFail { engine, portal, session_pid, timeout, meter, before, resumed, diag } = fail;
    let _ = pinned(|| self.abort_statement()).await;
    Self::finish_execution(engine, session_pid, timeout).await;
    let outcome = self.finish_cpu(&meter, before, Ok(Err(diag)));
    if meter.check().is_err() {
      if let Err(err) = pinned(|| self.close_portal(portal)).await {
        log::debug!("portal close after CPU limit failed: {err:?}");
      }
    } else if resumed && let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.cpu = Some(meter);
    }
    outcome
  }

  /// Runs one extended-protocol portal under the statement CPU budget.
  pub(super) async fn execute_portal_metered<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    self.env.stmt_now_micro = now_us();
    self.drop_copy_meter();
    let saved_meter = self.plan.portal.get_mut(portal).and_then(|p| p.cpu.take());
    let resumed = saved_meter.is_some();
    let mut meter = match saved_meter {
      Some(meter) => meter,
      None => self.cpu_meter().await?,
    };
    let before = meter.used_ns();
    let metric = Rc::clone(&self.env.metric);
    let _active = metric.enter_active();
    let engine = Rc::clone(&self.engine);
    let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    // Single meter.track covers both prep and run_portal, avoiding a second
    // MeasureFut layer and two extra clock_gettime calls per portal execute.
    let mut prep_done = false;
    let tracked = meter
      .track(async {
        if self.output.copy_out_stream.is_some() {
          pinned(|| self.reap_copy_out(timeout)).await;
        }
        let (sql_text, needs_cluster_view, ro_point) = self.portal_exec_meta(portal, max_row);
        let sql = sql_text.as_deref().unwrap_or("");
        let prep = match self.try_begin_execution_fast(session_pid, sql, needs_cluster_view, timeout, ro_point) {
          Some(res) => res,
          None => {
            pinned(|| self.begin_execution_inner(session_pid, sql, needs_cluster_view, timeout, ro_point)).await
          }
        };
        drop(sql_text);
        if let Err(diag) = prep {
          return Err(PortalRunErr::Prep(diag));
        }
        if abort.is_aborted() {
          return Err(PortalRunErr::Prep(self.remote_cancel_diag()));
        }
        prep_done = true;
        self
          .run_portal(portal, max_row, timeout, abort, ro_point)
          .await
          .map_err(PortalRunErr::Run)
      })
      .await;
    let run_result = match tracked {
      Ok(Ok(range)) => Ok(Ok(range)),
      Ok(Err(PortalRunErr::Run(diag))) => Ok(Err(diag)),
      Ok(Err(PortalRunErr::Prep(diag))) => {
        return pinned(|| self.fail_portal_prep(PortalPrepFail {
          engine: &engine, portal, session_pid, timeout, meter, before, resumed, diag,
        })).await;
      }
      Err(err) if !prep_done => {
        return pinned(|| self.fail_portal_prep(PortalPrepFail {
          engine: &engine, portal, session_pid, timeout, meter, before, resumed, diag: diag::cpu_diag(err),
        })).await;
      }
      Err(err) => Err(err),
    };
    let result = self
      .finish_portal_run(portal, PortalRunMeter { meter, before }, run_result)
      .await;
    Self::finish_execution(&engine, session_pid, timeout).await;
    result
  }
}
