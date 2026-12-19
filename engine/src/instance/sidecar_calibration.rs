//! Background calibration of legacy sidecar prefixes.
//!
//! Newly created sidecar prefixes carry their calibration marker, while legacy
//! prefixes written before markers existed are calibrated by bounded shards
//! here. One pass touches only resident databases and stops early when the
//! shared pass budget expires.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_kv::KvClient;
use hio::{Either, select, time::sleep};
use hio_sync::AbortToken;

use crate::engine::EngineCtx;

/// Pause between scans when the previous pass found no legacy prefix.
const CALIBRATION_IDLE_MS: u64 = 5_000;
/// Deadline of one background calibration pass.
const CALIBRATION_BUDGET_MS: u64 = 5_000;

/// Drives legacy sidecar calibration until `stop` is aborted.
pub(crate) async fn run<B: KvClient>(engine: Rc<EngineCtx<B>>, stop: AbortToken) {
  loop {
    let calibrated = scan(&engine).await;
    let pause = if calibrated > 0 {
      0
    } else {
      CALIBRATION_IDLE_MS
    };
    match select(stop.aborted(), sleep(Duration::from_millis(pause))).await {
      Either::Left(_) => break,
      Either::Right(()) => {}
    }
  }
}

/// Runs one bounded calibration pass with a fresh budget.
async fn scan<B: KvClient>(engine: &EngineCtx<B>) -> usize {
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(CALIBRATION_BUDGET_MS)),
    None,
    None,
  );
  match engine.calibrate_resident_legacy_sidecar_li(budget).await {
    Ok(calibrated) => calibrated,
    Err(err) => {
      log::warn!("anydb: sidecar calibration pass failed: {err}");
      0
    }
  }
}
