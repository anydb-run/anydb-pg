//! Statement timeout budget wrapper, abortable delay, and retry classification.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_base::{
  SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SERIALIZATION_FAILURE,
};
use anydb_kv_spi::KvStore;
use hio_exec::Elapsed;

use super::super::*;

/// Bounded retry cap for standalone autocommit `INSERT ... VALUES` statements
/// hitting transient split/overload/conflict failures on newly created tables.
pub(super) const MAX_AUTOCOMMIT_INSERT_RETRY: u32 = 8;

/// Whether a plan is a side-effect-free single-node `INSERT ... VALUES` that is
/// safe to replay under autocommit after a rolled-back transient failure.
pub(super) fn is_retryable_autocommit_insert_plan<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  catalog: &EmbedCatalog,
  plan: &PlanIr,
) -> bool {
  if !plan.dml_cte_li.is_empty()
    || !plan.recursive_cte_li.is_empty()
    || !plan.sequence_li.is_empty()
    || plan.has_materialized_cte()
  {
    return false;
  }
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return false;
  };
  if insert.source_plan.is_some()
    || !insert.returning_li.is_empty()
    || insert.on_conflict.is_some()
    || engine.tier2.has_trigger(insert.table_id.get())
  {
    return false;
  }
  let Some(table) = catalog.table_by_id(insert.table_id) else {
    return false;
  };
  let meta = &table.meta;
  if meta.identity_col.is_some() {
    return false;
  }
  // Skip retries if any column default may invoke `nextval(...)`.
  !meta.column_li.iter().any(|col| {
    matches!(
      &col.default_val,
      Some(OwnedDatum::Text(expr)) if expr.to_ascii_lowercase().contains("nextval")
    )
  })
}

/// Whether a rolled-back autocommit insert error is transient and replayable.
///
/// Explicitly excludes `Undetermined`, `AlreadyExist` (`23505`), and explicit
/// lock timeouts (`55P03` messages containing `timeout`).
pub(super) fn is_retryable_autocommit_insert_diag(diag: &PgDiag) -> bool {
  match diag.sqlstate {
    SQLSTATE_SERIALIZATION_FAILURE | SQLSTATE_DEADLOCK_DETECTED => true,
    SQLSTATE_LOCK_NOT_AVAILABLE => !diag.message.contains("timeout"),
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED => diag.message.contains("retry attempts exhausted"),
    SQLSTATE_IO_ERROR => {
      diag.message.starts_with("region error:") || diag.message.starts_with("stale epoch:")
    }
    _ => false,
  }
}

/// Single-storage budget wrapper so `fut` is never duplicated in coroutine state.
enum BudgetFut<F, T> {
  Plain(F),
  Timed { fut: T, budget: TimeoutBudget },
}

impl<O, F: Future<Output = PgResult<O>>, T: Future<Output = Result<PgResult<O>, Elapsed>>> Future
  for BudgetFut<F, T>
{
  type Output = PgResult<O>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `self` is pinned and each variant's inner future is never moved out.
    let this = unsafe { self.get_unchecked_mut() };
    match this {
      // SAFETY: `fut` is structurally pinned inside `Self::Plain`.
      Self::Plain(fut) => unsafe { Pin::new_unchecked(fut) }.poll(cx),
      Self::Timed { fut, budget } => {
        // SAFETY: `fut` is structurally pinned inside `Self::Timed`.
        match unsafe { Pin::new_unchecked(fut) }.poll(cx) {
          Poll::Pending => Poll::Pending,
          Poll::Ready(Ok(res)) => Poll::Ready(res),
          Poll::Ready(Err(_)) => {
            let kind = budget
              .expired_kind(Instant::now())
              .unwrap_or(TimeoutKind::Statement);
            Poll::Ready(Err(pg_error(kind.sqlstate(), kind.message())))
          }
        }
      }
    }
  }
}

#[inline]
pub(super) fn run_with_budget<O>(
  budget: TimeoutBudget,
  fut: impl Future<Output = PgResult<O>>,
) -> impl Future<Output = PgResult<O>> {
  match budget.effective_deadline() {
    Some(deadline) => BudgetFut::Timed {
      fut: timeout_at(deadline, fut),
      budget,
    },
    None => BudgetFut::Plain(fut),
  }
}

/// Sleeps for `sec` seconds while yielding to a cancel request.
///
/// The sleep stays inside the statement and transaction deadline domain: when
/// the remaining budget of `budget` fires first, the sleep is interrupted with
/// the matching timeout diagnostic instead of outliving the statement.
pub(crate) async fn delay_abortable(
  sec: f64,
  abort: &AbortToken,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if !sec.is_finite() || sec <= 0.0 {
    return Ok(());
  }
  let end = Instant::now() + Duration::from_secs_f64(sec.min(86_400.0));
  let deadline = budget
    .effective_deadline()
    .map_or(end, |limit| limit.min(end));
  let canceled = || {
    pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    )
  };
  if abort.is_aborted() {
    return Err(canceled());
  }
  // One deadline timer raced against cancellation: an idle sleep costs one
  // wake-up at the requested instant instead of a 10 ms polling loop.
  match select(
    sleep(deadline.saturating_duration_since(Instant::now())),
    abort.aborted(),
  )
  .await
  {
    Either::Left(()) => {
      // Waking before the requested instant means the budget deadline fired.
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(pg_error(kind.sqlstate(), kind.message()));
      }
      Ok(())
    }
    Either::Right(()) => Err(canceled()),
  }
}
