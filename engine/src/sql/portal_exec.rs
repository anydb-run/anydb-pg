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
  is_ro_point: bool,
}

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn abort_if_in_txn<T>(&mut self, res: PgResult<T>) -> PgResult<T> {
    if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
      let _ = self.abort_statement().await;
    }
    res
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
      self.output.col_tymod_li.clear();
      self.output.col_fmt_li.clear();
    }
    let mut cache = self.take_output_cache();
    cache.tag = meta.tag;
    cache.copy_out = None;
    cache.copy_in = None;
    Ok(cache)
  }

  /// Runs or resumes one portal after [`Self::begin_execution`] marked it active.
  async fn execute_portal_inner<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    run: PortalRunMeter,
  ) -> PgResult<ExecOutput<'s>> {
    let PortalRunMeter { mut meter, before, is_ro_point } = run;
    let result = meter
      .track(self.run_portal(portal, max_row, timeout, abort, is_ro_point))
      .await;
    let result = self.finish_cpu(&meter, before, result);
    // Encoding a partial batch may itself exhaust the budget. Release the stream
    // now, even when the client never sends another Execute.
    if let Err(err) = meter.check()
      && !matches!(result, Ok((_, _, false)))
    {
      self.plan.active_portal.replace(None);
      self.close_portal(portal).await?;
      if self.txn.state == TransactionStatus::InTransaction {
        self.txn.state = TransactionStatus::FailedTransaction;
      }
      return result.and(Err(diag::cpu_diag(err)));
    }
    let (offset, end, suspended) = match result {
      Ok(range) => range,
      Err(diag) => {
        self.plan.active_portal.replace(None);
        return Err(diag);
      }
    };
    let copy_pending = self
      .plan
      .portal
      .get(portal)
      .and_then(|p| p.cache.as_ref())
      .is_some_and(|cache| cache.copy_out.is_some() || cache.copy_in.is_some());
    if copy_pending {
      // COPY continues through later CopyData/CopyOut frames under the same
      // statement budget instead of starting a fresh cursor budget.
      self.store_copy_meter(meter);
    } else if suspended && let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.cpu = Some(meter);
    }
    let cache = self
      .plan
      .portal
      .get(portal)
      .and_then(|p| p.cache.as_ref())
      .ok_or_else(|| internal("portal cache is missing"))?;
    self.plan.active_portal.replace(None);
    Ok(cache.to_output(offset, end, suspended))
  }

  async fn run_portal(
    &mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    is_ro_point: bool,
  ) -> PgResult<(usize, usize, bool)> {
    Box::pin(async move {
      // Publish the executing portal so a `COMMIT`/`ROLLBACK` issued through
      // it never closes its own result set.
      self.plan.active_portal.replace(Some(portal.to_owned()));
      let budget = self.statement_budget(timeout);
      if self.txn.state == TransactionStatus::FailedTransaction
        && !self.portal_is_txn_control(portal)
      {
        return Err(failed_txn_diag());
      }
      // A cancel that arrived before the portal runs must win over both a
      // fresh execution and a suspended-portal fetch.
      if abort.is_aborted() {
        let _ = self.abort_statement().await;
        return Err(self.remote_cancel_diag());
      }
      self.sync_plugin_scope();

      let mut streamed_this_call = false;
      let mut stream_suspended = false;
      let existing_stream = self
        .plan
        .portal
        .get_mut(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
        .stream
        .take();

      if let Some(mut stream) = existing_stream {
        let mut pull = match self
          .pull_portal_stream(&mut stream, max_row, budget, abort, true)
          .await
        {
          Ok(pull) => pull,
          Err(diag) => {
            let explicit = stream.explicit;
            drop(stream);
            if explicit {
              self.txn.state = TransactionStatus::FailedTransaction;
            } else {
              self.discard_idle_txn(budget).await;
            }
            return Err(diag);
          }
        };
        let col_name_li = Rc::clone(&stream.col_name_li);
        let col_ty_li = Rc::clone(&stream.col_ty_li);
        let col_tymod_li = Rc::clone(&stream.col_tymod_li);
        let result_fmt_li = self
          .plan
          .portal
          .get(portal)
          .map_or_else(Vec::new, |bound| bound.result_format_li.clone());
        self.reset_output();
        stream_suspended = pull.suspended;
        let (tag, kept_stream) = if pull.suspended {
          (String::new(), Some(stream))
        } else {
          (self.finish_portal_stream(stream).await?, None)
        };
        let cache_res = self.build_stream_cache(
          &mut pull,
          StreamOutMeta {
            name_li: col_name_li,
            ty_li: col_ty_li,
            tymod_li: col_tymod_li,
            fmt_li: &result_fmt_li,
            tag,
          },
        );
        let built = self.abort_if_in_txn(cache_res).await?;
        cpu::checkpoint().map_err(diag::cpu_diag)?;
        if let Some(bound) = self.plan.portal.get_mut(portal) {
          bound.row_off = 0;
          bound.stream = kept_stream;
          bound.cache = Some(built);
        }
        streamed_this_call = true;
      } else if self
        .plan
        .portal
        .get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
        .cache
        .is_none()
      {
        let catalog = match self.try_reuse_point_catalog(is_ro_point) {
          Some(cached) => cached,
          None => {
            let snap = self.catalog_snapshot(budget).await;
            self.abort_if_in_txn(snap).await?
          }
        };
        let (
          trimmed_sql,
          can_fast_exec,
          cached_entry,
          param_oid_li,
          mut col_name_li,
          mut col_ty_li,
          mut col_tymod_li,
          result_fmt_li,
        ) = {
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
          let hit = self.cached_plan_entry(prepared);
          (
            Rc::clone(&prepared.trimmed_sql),
            prepared.can_fast_exec,
            hit,
            Rc::clone(&prepared.param_oid_li),
            Rc::clone(&prepared.col_name_li),
            Rc::clone(&prepared.col_ty_li),
            Rc::clone(&prepared.col_tymod_li),
            bound.result_format_li.clone(),
          )
        };

        if can_fast_exec {
          if self.txn.state == TransactionStatus::FailedTransaction {
            return Err(failed_txn_diag());
          }
          self.reset_output();
          let entry = match cached_entry {
            Some(hit) => hit,
            None => {
              let (stmt_name, cache_param_type_li) = {
                let bound = self
                  .plan
                  .portal
                  .get(portal)
                  .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
                let prepared = self.plan.prepared.get(&bound.stmt).ok_or_else(|| {
                  PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement")
                })?;
                (bound.stmt.clone(), prepared.cache_param_type_li.clone())
              };
              let entry = {
                let bound = self.bind_cached_typed(&catalog, &trimmed_sql, &cache_param_type_li);
                self.abort_if_in_txn(bound).await?
              };
              let cached_plan = self.make_cached_plan(Rc::clone(&entry));
              col_name_li = Rc::clone(&entry.col_name_li);
              col_ty_li = Rc::clone(&entry.col_ty_li);
              col_tymod_li = Rc::clone(&entry.col_tymod_li);
              if let Some(prepared) = self.plan.prepared.get_mut(&stmt_name) {
                prepared.cached_plan = Some(cached_plan);
                prepared.can_fast_exec = entry.can_fast_exec;
                prepared.col_name_li = Rc::clone(&col_name_li);
                prepared.col_ty_li = Rc::clone(&col_ty_li);
                prepared.col_tymod_li = Rc::clone(&col_tymod_li);
              }
              entry
            }
          };
          let checked = self.check_read_only_plan(&entry.plan);
          self.abort_if_in_txn(checked).await?;
          let plan = Rc::clone(&entry.plan);
          let point_fast = entry.point_fast.clone();
          let point_update = entry.point_update.clone();
          let param_li = {
            let decoded =
              self.decode_portal_param_li_borrowed(portal, &catalog, Some(&plan), &param_oid_li);
            self.abort_if_in_txn(decoded).await?
          };

          if self.is_streamable_select(&plan, point_fast.as_deref(), max_row) {
            let stream_res = async {
              let mut stream = self
                .open_portal_stream(PlanRunReq {
                  sql: &trimmed_sql,
                  plan: Rc::clone(&plan),
                  point_fast: point_fast.clone(),
                  point_update: point_update.clone(),
                  col_name_li: Some(Rc::clone(&col_name_li)),
                  col_ty_li: Some(Rc::clone(&col_ty_li)),
                  col_tymod_li: Some(Rc::clone(&col_tymod_li)),
                  budget,
                  abort,
                  max_row: (max_row > 0).then_some(max_row as usize),
                  param_li,
                  result_fmt_li: &result_fmt_li,
                  catalog,
                })
                .await?;
              match self
                .pull_portal_stream(&mut stream, max_row, budget, abort, false)
                .await
              {
                Ok(pull) => Ok((stream, pull)),
                Err(diag) => {
                  let explicit = stream.explicit;
                  drop(stream);
                  if explicit {
                    self.txn.state = TransactionStatus::FailedTransaction;
                  } else {
                    self.discard_idle_txn(budget).await;
                  }
                  Err(diag)
                }
              }
            }
            .await;

            let (stream, mut pull) = match stream_res {
              Ok(ok) => ok,
              Err(diag) => {
                if self.take_stale_schema_retry() {
                  let StaleRebindOut {
                    entry,
                    param_li,
                    catalog,
                  } = self
                    .rebind_stale_portal(portal, &trimmed_sql, &param_oid_li, budget)
                    .await?;
                  let mut retry_stream = self
                    .open_portal_stream(PlanRunReq {
                      sql: &trimmed_sql,
                      plan: Rc::clone(&entry.plan),
                      point_fast: entry.point_fast.clone(),
                      point_update: entry.point_update.clone(),
                      col_name_li: Some(Rc::clone(&entry.col_name_li)),
                      col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
                      col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
                      budget,
                      abort,
                      max_row: (max_row > 0).then_some(max_row as usize),
                      param_li,
                      result_fmt_li: &result_fmt_li,
                      catalog,
                    })
                    .await?;
                  let pull = match self
                    .pull_portal_stream(&mut retry_stream, max_row, budget, abort, false)
                    .await
                  {
                    Ok(pull) => pull,
                    Err(err) => {
                      drop(retry_stream);
                      self.discard_idle_txn(budget).await;
                      return Err(err);
                    }
                  };
                  (retry_stream, pull)
                } else {
                  return Err(diag);
                }
              }
            };

            let out_name_li = Rc::clone(&stream.col_name_li);
            let out_ty_li = Rc::clone(&stream.col_ty_li);
            let out_mod_li = Rc::clone(&stream.col_tymod_li);
            stream_suspended = pull.suspended;
            let (tag, kept_stream) = if pull.suspended {
              (String::new(), Some(stream))
            } else {
              (self.finish_portal_stream(stream).await?, None)
            };
            let cache_res = self.build_stream_cache(
              &mut pull,
              StreamOutMeta {
                name_li: out_name_li,
                ty_li: out_ty_li,
                tymod_li: out_mod_li,
                fmt_li: &result_fmt_li,
                tag,
              },
            );
            let built = self.abort_if_in_txn(cache_res).await?;
            cpu::checkpoint().map_err(diag::cpu_diag)?;
            if let Some(bound) = self.plan.portal.get_mut(portal) {
              bound.row_off = 0;
              bound.stream = kept_stream;
              bound.cache = Some(built);
            }
            streamed_this_call = true;
          } else {
            let outcome = self
              .run_plan_cancellable(PlanRunReq {
                sql: &trimmed_sql,
                plan,
                point_fast,
                point_update,
                col_name_li: Some(col_name_li),
                col_ty_li: Some(col_ty_li),
                col_tymod_li: Some(col_tymod_li),
                budget,
                abort,
                max_row: None,
                param_li,
                result_fmt_li: &result_fmt_li,
                catalog,
              })
              .await;
            let outcome = if outcome.is_err() && self.take_stale_schema_retry() {
              let StaleRebindOut {
                entry,
                param_li,
                catalog,
              } = self
                .rebind_stale_portal(portal, &trimmed_sql, &param_oid_li, budget)
                .await?;
              self
                .run_plan_cancellable(PlanRunReq {
                  sql: &trimmed_sql,
                  plan: Rc::clone(&entry.plan),
                  point_fast: entry.point_fast.clone(),
                  point_update: entry.point_update.clone(),
                  col_name_li: Some(Rc::clone(&entry.col_name_li)),
                  col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
                  col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
                  budget,
                  abort,
                  max_row: None,
                  param_li,
                  result_fmt_li: &result_fmt_li,
                  catalog,
                })
                .await
            } else {
              outcome
            };
            if outcome.is_err() && self.txn.state == TransactionStatus::InTransaction {
              let _ = self.abort_statement().await;
            }
            outcome?;
            let built = self.take_output_cache();
            if let Some(bound) = self.plan.portal.get_mut(portal) {
              bound.row_off = 0;
              bound.cache = Some(built);
            }
          }
        } else {
          let bound_entry = cached_entry
            .as_ref()
            .map(|hit| Rc::clone(&hit.plan))
            .or_else(|| {
              let cache_param_type_li = self
                .plan
                .portal
                .get(portal)
                .and_then(|bound| self.plan.prepared.get(&bound.stmt))
                .map(|prepared| prepared.cache_param_type_li.clone())?;
              self
                .bind_cached_typed(&catalog, &trimmed_sql, &cache_param_type_li)
                .ok()
                .map(|entry| Rc::clone(&entry.plan))
            });
          let param_li = {
            let decoded = self.decode_portal_param_li_borrowed(
              portal,
              &catalog,
              bound_entry.as_deref(),
              &param_oid_li,
            );
            self.abort_if_in_txn(decoded).await?
          };
          let result = match self.cancel_token() {
            Some(token) => {
              match select(
                Box::pin(self.dispatch(DispatchReq {
                  sql: &trimmed_sql,
                  budget,
                  abort,
                  max_row: None,
                  param_li,
                  result_fmt_li: &result_fmt_li,
                })),
                token.aborted(),
              )
              .await
              {
                Either::Left(result) => result,
                Either::Right(()) => {
                  let _ = self.abort_statement().await;
                  return Err(self.remote_cancel_diag());
                }
              }
            }
            None => {
              Box::pin(self.dispatch(DispatchReq {
                sql: &trimmed_sql,
                budget,
                abort,
                max_row: None,
                param_li,
                result_fmt_li: &result_fmt_li,
              }))
              .await
            }
          };
          self.abort_if_in_txn(result).await?;
          let built = self.take_output_cache();
          if let Some(bound) = self.plan.portal.get_mut(portal) {
            bound.row_off = 0;
            bound.cache = Some(built);
          }
        }
      }

      let (offset, total, end, suspended) = {
        let bound = self
          .plan
          .portal
          .get(portal)
          .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
        let Some(cache) = bound.cache.as_ref() else {
          return Err(internal("portal cache is missing"));
        };
        let total = cache.row_cnt();
        if streamed_this_call {
          (0, total, total, stream_suspended)
        } else {
          let offset = bound.row_off;
          let limit = if max_row == 0 {
            total
          } else {
            max_row as usize
          };
          let end = offset.saturating_add(limit).min(total);
          (offset, total, end, end < total)
        }
      };
      if let Some(bound) = self.plan.portal.get_mut(portal) {
        bound.row_off = end;
      }
      cpu::checkpoint().map_err(diag::cpu_diag)?;
      Ok((offset.min(total), end, suspended))
    })
    .await
  }

  /// Whether the portal runs a command that must still work in a failed block.
  ///
  /// `COMMIT`, `ROLLBACK` and `ROLLBACK TO SAVEPOINT` are the only statements
  /// PostgreSQL accepts after an error aborted the current transaction.
  fn portal_is_txn_control(&self, portal: &str) -> bool {
    let Some(sql) = self
      .plan
      .portal
      .get(portal)
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
      .map(|prepared| prepared.trimmed_sql.as_ref())
    else {
      return false;
    };
    let text = strip_comment(sql);
    is_txn_control_sql(text.trim().trim_end_matches(';').trim())
  }
}
impl<B: KvClient> EmbedSqlSession<B> {
  /// Runs one extended-protocol portal under the statement CPU budget.
  pub(super) async fn execute_portal_metered<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    Box::pin(async move {
      self.env.stmt_now_micro = now_us();
      self.drop_copy_meter();
      // A suspended portal keeps the CPU meter of the execution that started
      // it; a new Execute on a completed portal receives a fresh budget.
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
      let mut is_ro_point = false;
      let prep = meter
        .track(async {
          // An abandoned `COPY TO STDOUT` cursor must not outlive the statement
          // that started it; its scan and autocommit transaction end first.
          self.reap_copy_out(timeout).await;
          let (sql_text, needs_cluster_view, ro_point) = self.portal_exec_meta(portal, max_row);
          is_ro_point = ro_point;
          let sql = sql_text.as_deref().unwrap_or("");
          self
            .begin_execution_inner(session_pid, sql, needs_cluster_view, timeout, ro_point)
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
        let outcome = self.finish_cpu(&meter, before, Ok(Err(diag)));
        if meter.check().is_err() {
          if let Err(err) = self.close_portal(portal).await {
            log::debug!("portal close after CPU limit failed: {err:?}");
          }
        } else if resumed && let Some(bound) = self.plan.portal.get_mut(portal) {
          // A retry of the same suspended cursor keeps its original budget.
          bound.cpu = Some(meter);
        }
        return outcome;
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        let outcome = self.finish_cpu(&meter, before, Ok(Err(self.remote_cancel_diag())));
        if resumed
          && meter.check().is_ok()
          && let Some(bound) = self.plan.portal.get_mut(portal)
        {
          bound.cpu = Some(meter);
        }
        return outcome;
      }
      // Publish the executing portal so a `COMMIT`/`ROLLBACK` issued through it
      // never closes its own result set.
      let result = Box::pin(self.execute_portal_inner(
        portal,
        max_row,
        timeout,
        abort,
        PortalRunMeter { meter, before, is_ro_point },
      ))
      .await;
      Self::finish_execution(&engine, session_pid, timeout).await;
      result
    })
    .await
  }
}
