//! Event-activated renewal of the advisory leases held by one engine core.

use core::{future::Future, pin::pin};
use std::{rc::Rc, time::Duration};

use anydb_base::TimeoutBudget;
use anydb_kv::KvClient;
use hio::{Either, select, time::sleep};

use crate::engine::{ADVISORY_LOCK_TTL_MS, EngineCtx};

/// Renews held advisory leases only while this core holds at least one.
///
/// The loop parks on a zero held count instead of waking every `TTL / 3`. A
/// grant or release signals the cluster plane's `advisory_activity`, so the
/// first acquisition is the only edge that wakes the loop out of its idle park.
/// While leases are held the loop renews on the `TTL / 3` deadline and re-checks
/// on activity, so dropping back to zero parks promptly.
pub(crate) async fn run_advisory_renewal<B: KvClient>(
  engine: Rc<EngineCtx<B>>,
  stop: impl Future<Output = ()>,
) {
  let mut stop = pin!(stop);
  loop {
    if engine.cluster.advisory.held_cnt() == 0 {
      match select(engine.cluster.advisory_activity.notified(), stop.as_mut()).await {
        Either::Right(()) => break,
        Either::Left(()) => continue,
      }
    }
    match select(
      select(
        sleep(Duration::from_millis(ADVISORY_LOCK_TTL_MS / 3)),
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
      }
      // A release can drop the held count; the next pass re-checks it.
      Either::Left(Either::Right(())) => {}
    }
  }
}
