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
use anydb_ddl::{DdlExecutor, RECOVERY_MAX_JOBS};
use anydb_kv::KvClient;
use hio::{Either, select, time::sleep};
use hio_sync::AbortToken;

use crate::engine::EngineCtx;

/// Pause between scans when the previous pass found no resumable job.
const RECOVERY_IDLE_MS: u64 = 1_000;
/// Deadline of one recovery scan.
const RECOVERY_BUDGET_MS: u64 = 5_000;

/// Drives durable index recovery until `stop` is aborted.
pub(crate) async fn run<B: KvClient>(engine: Rc<EngineCtx<B>>, stop: AbortToken) {
  loop {
    let started = match engine.ddl_executor() {
      Ok(executor) => scan(&executor, &stop).await,
      Err(err) => {
        log::warn!("anydb: DDL recovery executor unavailable: {err}");
        0
      }
    };
    let pause = if started > 0 { 0 } else { RECOVERY_IDLE_MS };
    match select(stop.aborted(), sleep(Duration::from_millis(pause))).await {
      Either::Left(_) => break,
      Either::Right(()) => {}
    }
  }
}

/// Runs one bounded scan with a fresh budget.
async fn scan<B: KvClient>(executor: &DdlExecutor<B>, stop: &AbortToken) -> usize {
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(RECOVERY_BUDGET_MS)),
    None,
    None,
  );
  match executor
    .recover_index_jobs(budget, stop, RECOVERY_MAX_JOBS)
    .await
  {
    Ok(cnt) => cnt,
    Err(err) => {
      log::warn!("anydb: DDL index recovery scan failed: {err}");
      0
    }
  }
}
