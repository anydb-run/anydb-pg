//! Resolution and enforcement of the five PostgreSQL session timeouts.
//!
//! Every value is the smallest non-zero one among the session request, the
//! org ceiling, the database ceiling and the role ceiling. There is no
//! process-wide runtime cap, and `0` never disables a configured upper bound.
//! The server recomputes the effective values after every `SET` so an org
//! administrator lowering a ceiling takes effect on the next statement.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::time::Instant;

use anydb_base::{EffectiveTimeout, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::Severity;
use hio::{
  sync::{AbortFut, AbortToken},
  time::{Sleep, sleep_until},
};

/// Why a race between a session future and its stop condition ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Race<T> {
  /// The session future completed.
  Done(T),
  /// A `CancelRequest` or disconnect aborted the work.
  Abort,
  /// One of the configured deadlines expired.
  Timeout(TimeoutKind),
}

/// Resolved deadlines of one session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutState {
  /// Effective policy after every layer was resolved.
  pub effective: EffectiveTimeout,
  /// Start of the current transaction block, if one is open.
  pub txn_start: Option<Instant>,
}

impl Default for TimeoutState {
  #[inline]
  fn default() -> Self {
    Self {
      effective: EffectiveTimeout::default(),
      txn_start: None,
    }
  }
}

impl TimeoutState {
  /// Resolves the session request against the three policy ceilings.
  #[inline]
  pub fn resolve(
    session: TimeoutCfg,
    org: TimeoutCeiling,
    database: TimeoutCeiling,
    role: TimeoutCeiling,
  ) -> Self {
    Self {
      effective: EffectiveTimeout::resolve(session, org, database, role),
      txn_start: None,
    }
  }

  /// Re-resolves the policy after a `SET` changed the session request.
  #[inline]
  pub fn refresh(
    &mut self,
    session: TimeoutCfg,
    org: TimeoutCeiling,
    database: TimeoutCeiling,
    role: TimeoutCeiling,
  ) {
    self.effective = EffectiveTimeout::resolve(session, org, database, role);
  }

  /// Starts the transaction deadline when a transaction block opens.
  #[inline]
  pub fn begin_txn(&mut self, now: Instant) {
    self.txn_start.get_or_insert(now);
  }

  /// Clears the transaction deadline when the block ends.
  #[inline]
  pub fn end_txn(&mut self) {
    self.txn_start = None;
  }

  /// Budget of one statement starting at `now`.
  ///
  /// `lock_timeout` only counts while a statement is actually waiting for a
  /// lock, so the budget starts without a lock deadline. The executor arms it
  /// with [`TimeoutBudget::with_lock_deadline`] when a wait starts and clears
  /// it when the wait ends; a normal scan or computation is never aborted by a
  /// small `lock_timeout`.
  #[must_use]
  pub fn statement_budget(&self, now: Instant) -> TimeoutBudget {
    TimeoutBudget::new(
      deadline(now, self.effective.statement_ms),
      self.txn_deadline(),
      None,
    )
  }

  /// Budget of one statement, skipping the clock read when no deadline applies.
  ///
  /// Most sessions leave every timeout at zero; returning an empty budget
  /// avoids a `clock_gettime` on each statement without changing enforcement.
  #[must_use]
  pub fn statement_budget_now(&self) -> TimeoutBudget {
    if self.effective.statement_ms == 0 && self.txn_deadline().is_none() {
      return TimeoutBudget::empty();
    }
    self.statement_budget(Instant::now())
  }

  /// Starts the transaction deadline only when one is configured.
  #[inline]
  pub fn begin_txn_now(&mut self) {
    if self.effective.transaction_ms > 0 {
      self.begin_txn(Instant::now());
    }
  }

  /// Absolute transaction deadline, if one is configured.
  #[inline]
  pub fn txn_deadline(&self) -> Option<Instant> {
    self
      .txn_start
      .and_then(|start| deadline(start, self.effective.transaction_ms))
  }

  /// Deadline of a session waiting for its next command inside a transaction.
  ///
  /// The transaction deadline wins an exact tie because it is the `FATAL`
  /// `25P04` condition.
  #[must_use]
  pub fn wait_deadline(&self, last_activity: Instant) -> Option<(Instant, TimeoutKind)> {
    let txn = self.txn_deadline();
    let idle = deadline(last_activity, self.effective.idle_in_txn_ms);
    match (txn, idle) {
      (Some(txn), Some(idle)) if idle < txn => Some((idle, TimeoutKind::IdleInTransaction)),
      (Some(txn), _) => Some((txn, TimeoutKind::Transaction)),
      (None, Some(idle)) => Some((idle, TimeoutKind::IdleInTransaction)),
      (None, None) => None,
    }
  }

  /// Deadline of a connection that just became idle.
  #[inline]
  pub fn idle_session_deadline(&self, idle_since: Instant) -> Option<Instant> {
    deadline(idle_since, self.effective.idle_session_ms)
  }
}

/// Adds `ms` milliseconds to `start`, or reports no deadline for zero.
///
/// `Instant::checked_add` keeps an absurd configured value from panicking.
#[inline]
fn deadline(start: Instant, ms: u64) -> Option<Instant> {
  if ms == 0 {
    return None;
  }
  start.checked_add(Duration::from_millis(ms))
}

/// Single-copy future returned by [`race`].
struct RaceFut<'a, F> {
  fut: F,
  budget: TimeoutBudget,
  deadline: Option<Instant>,
  timer: Option<Sleep>,
  abort: Option<AbortFut<'a>>,
  already_aborted: bool,
}

impl<T, F> Future for RaceFut<'_, F>
where
  F: Future<Output = T>,
{
  type Output = Race<T>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; `fut`, `timer`, and `abort` are never
    // moved out or overwritten while pinned.
    let me = unsafe { self.get_unchecked_mut() };
    if me.already_aborted {
      return Poll::Ready(Race::Abort);
    }
    // SAFETY: `me.fut` stays pinned for the lifetime of `self`.
    if let Poll::Ready(out) = unsafe { Pin::new_unchecked(&mut me.fut) }.poll(cx) {
      return Poll::Ready(Race::Done(out));
    }
    if let Some(abort) = me.abort.as_mut() {
      // SAFETY: `abort` stays pinned inside `me.abort` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(abort) }.poll(cx).is_ready() {
        return Poll::Ready(Race::Abort);
      }
    }
    if let Some(timer) = me.timer.as_mut() {
      // SAFETY: `timer` stays pinned inside `me.timer` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(timer) }.poll(cx).is_ready() {
        // A sleep can fire marginally early; fall back to the deadline that
        // actually triggered so a fatal transaction timeout is never reported as
        // a recoverable statement timeout.
        let kind = me
          .budget
          .expired_kind(Instant::now())
          .or_else(|| {
            me.deadline
              .and_then(|deadline| me.budget.expired_kind(deadline))
          })
          .unwrap_or(TimeoutKind::Statement);
        return Poll::Ready(Race::Timeout(kind));
      }
    }
    Poll::Pending
  }
}

/// Race one session future against its deadlines and abort signal.
///
/// The future is dropped before this returns, so the caller can immediately
/// call [`anydb_pg_proto::SqlSessionSpi::abort_and_rollback`].
pub fn race<T, F>(
  fut: F,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> impl Future<Output = Race<T>>
where
  F: Future<Output = T>,
{
  let already_aborted = abort.is_aborted();
  let deadline = budget.effective_deadline();
  let (timer, abort_fut) = if already_aborted {
    (None, None)
  } else {
    (deadline.map(sleep_until), Some(abort.aborted()))
  };
  RaceFut {
    fut,
    budget,
    deadline,
    timer,
    abort: abort_fut,
    already_aborted,
  }
}

/// Diagnostic PostgreSQL emits when a deadline fires.
#[must_use]
pub fn timeout_diag(kind: TimeoutKind) -> PgDiag {
  PgDiag::new(kind.sqlstate(), kind.message())
}

/// Severity of a fired timeout.
#[inline]
pub const fn timeout_severity(kind: TimeoutKind) -> Severity {
  if kind.is_fatal() {
    Severity::Fatal
  } else {
    Severity::Error
  }
}

/// Diagnostic of a user-triggered cancellation.
#[must_use]
pub fn cancel_diag() -> PgDiag {
  PgDiag::new("57014", "canceling statement due to user request")
}
