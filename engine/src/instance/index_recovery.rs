//! Background takeover of persisted online index jobs.
//!
//! A fresh instance pages the durable DDL queue and resumes plain B-tree index
//! builds that a previous process left active. One core scans at a time, so the
//! number of builds it drives is bounded by [`RECOVERY_MAX_JOBS`]; shutdown
//! aborts the pass and lets the executor return its table lease.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_ddl::{DdlExecutor, LocalWatermarkSource, RECOVERY_MAX_JOBS, SafePointPlane};
use anydb_spi_kv::KvStore;
use hio::{Either, select};
use hio_exec::sleep;
use hio_sync::AbortToken;

use crate::engine::EngineCtx;

/// Initial pause between scans when the previous pass found no resumable job.
const RECOVERY_IDLE_MIN_MS: u64 = 5_000;
/// Upper bound of the idle scan backoff.
const RECOVERY_IDLE_MAX_MS: u64 = 10_000;
/// Deadline of one queue scan; a started job runs under its own abort, lease
/// renewal and per-RPC timeout instead of this budget.
const RECOVERY_SCAN_BUDGET_MS: u64 = 5_000;

/// Drives durable index recovery until `stop` is aborted.
pub(crate) async fn run<B: KvStore + Clone + 'static>(engine: Rc<EngineCtx<B>>, stop: AbortToken) {
  let mut idle_ms = RECOVERY_IDLE_MIN_MS;
  loop {
    let started = match engine.ddl_executor() {
      Ok(executor) => scan(&executor, engine.runtime.safe_point.as_ref(), &stop).await,
      Err(err) => {
        log::warn!("anydb: DDL recovery executor unavailable: {err}");
        0
      }
    };
    let pause = if started > 0 {
      idle_ms = RECOVERY_IDLE_MIN_MS;
      0
    } else {
      let current = idle_ms;
      idle_ms = idle_ms.saturating_mul(2).min(RECOVERY_IDLE_MAX_MS);
      current
    };
    match select(stop.aborted(), sleep(Duration::from_millis(pause))).await {
      Either::Left(_) => break,
      Either::Right(()) => {}
    }
  }
}

/// Runs one bounded scan with a fresh budget.
async fn scan<B: KvStore + Clone + 'static, P: SafePointPlane, W: LocalWatermarkSource>(
  executor: &DdlExecutor<B, W>,
  safe_point: &P,
  stop: &AbortToken,
) -> usize {
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(RECOVERY_SCAN_BUDGET_MS)),
    None,
    None,
  );
  match executor
    .recover_index_jobs(safe_point, budget, stop, RECOVERY_MAX_JOBS)
    .await
  {
    Ok(cnt) => cnt,
    Err(err) => {
      log::warn!("anydb: DDL index recovery scan failed: {err}");
      0
    }
  }
}
