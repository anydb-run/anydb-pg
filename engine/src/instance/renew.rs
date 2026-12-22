//! Event-activated renewal of the advisory leases held by one engine core.

use core::{future::Future, pin::pin};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_spi_kv::KvStore;
use hio::{Either, select};
use hio_exec::sleep_until;

use crate::engine::{ADVISORY_LOCK_TTL_MS, EngineCtx};

/// Renews held advisory leases only while this core holds at least one.
///
/// The loop parks on a zero held count instead of waking every `TTL / 3`. Only
/// the `0 <-> >0` edges wake it out of park or return it to park. While leases
/// are held, `next_deadline` persists across activity notifications so short
/// lock churn or unrelated session disconnects can never reset the timer and
/// starve long-held locks.
pub(crate) async fn run_advisory_renewal<B: KvStore + Clone + 'static>(
  engine: Rc<EngineCtx<B>>,
  stop: impl Future<Output = ()>,
) {
  run_advisory_renewal_with_period(
    engine,
    Duration::from_millis(ADVISORY_LOCK_TTL_MS / 3),
    stop,
  )
  .await;
}

/// Runs the advisory lease renewal loop with an explicit renewal period.
pub(crate) async fn run_advisory_renewal_with_period<B: KvStore + Clone + 'static>(
  engine: Rc<EngineCtx<B>>,
  period: Duration,
  stop: impl Future<Output = ()>,
) {
  let mut stop = pin!(stop);
  let mut next_deadline: Option<Instant> = None;
  loop {
    if engine.cluster.advisory.held_cnt() == 0 {
      next_deadline = None;
      match select(engine.cluster.advisory_activity.notified(), stop.as_mut()).await {
        Either::Right(()) => break,
        Either::Left(()) => continue,
      }
    }
    let deadline = *next_deadline.get_or_insert_with(|| Instant::now() + period);
    if Instant::now() >= deadline {
      if let Err(err) = engine
        .cluster
        .advisory
        .renew_all(TimeoutBudget::empty())
        .await
      {
        log::warn!("anydb: advisory lease renewal failed: {err}");
      }
      next_deadline = (engine.cluster.advisory.held_cnt() > 0).then(|| Instant::now() + period);
      continue;
    }
    match select(
      select(
        sleep_until(deadline),
        engine.cluster.advisory_activity.notified(),
      ),
      stop.as_mut(),
    )
    .await
    {
      Either::Right(()) => break,
      Either::Left(Either::Left(())) => {
        if let Err(err) = engine
          .cluster
          .advisory
          .renew_all(TimeoutBudget::empty())
          .await
        {
          log::warn!("anydb: advisory lease renewal failed: {err}");
        }
        next_deadline = (engine.cluster.advisory.held_cnt() > 0).then(|| Instant::now() + period);
      }
      // Keep `next_deadline` intact while held_cnt > 0; the next pass parks
      // only if the count actually dropped to zero.
      Either::Left(Either::Right(())) => {}
    }
  }
}
