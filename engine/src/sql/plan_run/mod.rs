//! Physical plan execution and result encoding.

use anydb_base::{AbortableBackoff, Error as BaseError};
use anydb_spi_kv::KvStore;
use hio_ctrl::ExpBackoff;

mod budget;
mod exec;

pub(super) use budget::delay_abortable;
use budget::{
  MAX_AUTOCOMMIT_INSERT_RETRY, is_retryable_autocommit_insert_diag,
  is_retryable_autocommit_insert_plan, run_with_budget,
};
use exec::resolve_output_cols;

use super::{prelude::*, *};

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Runs one plan while honoring the session cancel token.
  pub(in crate::sql) async fn run_plan_cancellable(&mut self, req: PlanRunReq<'_>) -> PgResult<()> {
    match self.cancel_token() {
      Some(token) => match select(Box::pin(self.run_plan(req)), token.aborted()).await {
        Either::Left(outcome) => outcome,
        Either::Right(()) => {
          let _ = pinned(|| self.abort_statement()).await;
          Err(self.remote_cancel_diag())
        }
      },
      None => self.run_plan(req).await,
    }
  }

  pub(in crate::sql) async fn run_plan(&mut self, req: PlanRunReq<'_>) -> PgResult<()> {
    let can_retry_insert = self.txn.state == TransactionStatus::Idle
      && !self.txn.explicit
      && is_retryable_autocommit_insert_plan(&self.engine, &req.catalog, &req.plan);
    if !can_retry_insert {
      return self.run_plan_once(req).await;
    }
    pinned(|| self.run_plan_insert_retry(req)).await
  }

  #[cold]
  async fn run_plan_insert_retry(&mut self, req: PlanRunReq<'_>) -> PgResult<()> {
    let (budget, abort) = (req.budget, req.abort);
    let mut backoff = AbortableBackoff::new(ExpBackoff::cas(), budget, abort);
    let mut attempt = 0_u32;
    loop {
      if attempt > 0 && self.txn.shared.is_none() {
        pinned(|| self.guard_statement_table_locks(budget)).await?;
      }
      let attempt_req = PlanRunReq {
        sql: req.sql,
        plan: Rc::clone(&req.plan),
        point_fast: req.point_fast.as_ref().map(Rc::clone),
        point_update: req.point_update.as_ref().map(Rc::clone),
        col_name_li: req.col_name_li.as_ref().map(Rc::clone),
        col_ty_li: req.col_ty_li.as_ref().map(Rc::clone),
        col_tymod_li: req.col_tymod_li.as_ref().map(Rc::clone),
        budget: req.budget,
        abort: req.abort,
        max_row: req.max_row,
        param_li: req.param_li.clone(),
        result_fmt_li: req.result_fmt_li,
        catalog: Rc::clone(&req.catalog),
      };
      match self.run_plan_once(attempt_req).await {
        Ok(()) => return Ok(()),
        Err(diag)
          if attempt < MAX_AUTOCOMMIT_INSERT_RETRY
            && self.txn.state == TransactionStatus::Idle
            && self.txn.shared.is_none()
            && is_retryable_autocommit_insert_diag(&diag) =>
        {
          attempt = attempt.saturating_add(1);
          self.reset_output();
          backoff.wait().await.map_err(|err| match err {
            BaseError::Canceled => pg_error(
              SQLSTATE_QUERY_CANCELED,
              "canceling statement due to user request",
            ),
            BaseError::Timeout(kind) => pg_error(kind.sqlstate(), kind.message()),
            other => pg_error(SQLSTATE_INTERNAL_ERROR, other.to_string()),
          })?;
        }
        Err(diag) => return Err(diag),
      }
    }
  }

  async fn run_plan_once(&mut self, mut req: PlanRunReq<'_>) -> PgResult<()> {
    self.txn.stale_schema_hit = false;
    let in_txn = self.txn.state == TransactionStatus::InTransaction;
    if !self.txn.explicit
      && self.txn.shared.is_none()
      && self.default_isolation_level().is_read_committed()
    {
      let root_node = req.plan.node(req.plan.root());
      if matches!(
        root_node,
        Some(PlanNode::Project { .. } | PlanNode::Limit { .. })
      ) && let Some(fast) = req.point_fast.as_ref()
        && fast.lock.is_none()
      {
        check_plan_table_priv(
          &self.engine,
          &self.identity.auth,
          Some(req.catalog.as_ref()),
          &req.plan,
          self.backend_pid(),
        )?;
        let (name_li, col_ty_li, col_tymod_li) = resolve_output_cols(&req);
        let col_cnt = col_ty_li.len();
        resolve_col_fmt_li_into(&col_ty_li, req.result_fmt_li, &mut self.output.col_fmt_li);
        let need_tz = output::result_needs_time_zone(&col_ty_li, &self.output.col_fmt_li);
        let tz_name = (fast.needs_effect || need_tz).then(|| self.effective_time_zone());
        let tz_spec = need_tz.then(|| TimeZoneSpec::parse(tz_name.as_deref().unwrap_or("")));
        self.output.out_flat_buf.clear();
        self.output.out_flat_span_li.clear();
        let mut flat_out = FastFlatOut {
          buf: &mut self.output.out_flat_buf,
          span_li: &mut self.output.out_flat_span_li,
          col_ty_li: &col_ty_li,
          col_fmt_li: &self.output.col_fmt_li,
          time_zone: tz_spec.as_ref(),
        };
        let exec = execute_point_select_autocommit(
          AutocommitSelectCtx {
            engine: &self.engine,
            time_zone: tz_name.as_deref().unwrap_or(""),
          },
          fast,
          &req.plan,
          &mut req.param_li,
          (self.env.stmt_now_micro, req.budget),
          &mut flat_out,
        );
        match run_with_budget(req.budget, exec).await {
          Ok(Some(row_cnt)) => {
            self.env.metric.record_request();
            self.output.col_name_li = Some(name_li);
            self.output.col_ty_li = Some(col_ty_li);
            self.output.col_tymod_li = Some(col_tymod_li);
            self.output.out_flat_row_cnt = row_cnt;
            self.output.out_flat_col_cnt = col_cnt;
            diag::check_deadline(req.budget)?;
            self.output.out_tag = command_tag("SELECT", row_cnt);
            if let Some(limit) = req.max_row {
              self.apply_portal_limit(limit);
            }
            return Ok(());
          }
          Ok(None) => {}
          Err(diag) => {
            if in_txn {
              self.txn.state = TransactionStatus::FailedTransaction;
            }
            return Err(diag);
          }
        }
      } else if matches!(root_node, Some(PlanNode::Update(_)))
        && let Some(fast) = req.point_update.clone()
      {
        return Box::pin(self.run_plan_point_update(req, fast, in_txn)).await;
      }
    }
    let fence_li = plan_schema_fence_li(&req.plan, req.catalog.as_ref());
    let fence_armed = self.should_arm_fence(in_txn, &fence_li);
    Box::pin(self.run_plan_slow(req, fence_li, fence_armed)).await
  }

  pub(super) fn should_arm_fence(&self, in_txn: bool, fence_li: &[SchemaFence]) -> bool {
    if self.txn.explicit || (in_txn && self.txn.shared.is_some()) {
      !fence_li.is_empty()
    } else {
      fence_li
        .iter()
        .any(|fence| !self.engine.is_schema_fence_fresh(fence, Instant::now()))
    }
  }
}
