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
use anydb_kv::{
  GcBarrier, GcPd, GcState, KvClient, KvError, KvResult, PdClient, TxnSafePointAdvance,
};
use hio::{Either, select, time::sleep};
use hio_sync::AbortToken;

use crate::engine::EngineCtx;

/// Initial pause between scans when the previous pass found no resumable job.
const RECOVERY_IDLE_MIN_MS: u64 = 5_000;
/// Upper bound of the idle scan backoff.
const RECOVERY_IDLE_MAX_MS: u64 = 10_000;
/// Deadline of one queue scan; a started job runs under its own abort, lease
/// renewal and per-RPC timeout instead of this budget.
const RECOVERY_SCAN_BUDGET_MS: u64 = 5_000;

/// PD control plane protecting one recovered index build.
struct RecoveryPd<'a> {
  pd: Option<&'a PdClient>,
}

impl<'a> RecoveryPd<'a> {
  fn new(pd: Option<&'a PdClient>) -> Self {
    Self { pd }
  }
}

impl GcPd for RecoveryPd<'_> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    match self.pd {
      Some(pd) => pd.get_gc_state(keyspace_id).await,
      None => Ok(GcState::default()),
    }
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    match self.pd {
      Some(pd) => pd.advance_txn_safe_point(keyspace_id, target).await,
      None => Err(KvError::RegionError(
        "injected engine has no PD GC control plane",
      )),
    }
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    match self.pd {
      Some(pd) => {
        pd
          .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
          .await
      }
      None => Ok(GcBarrier {
        barrier_id: barrier_id.to_owned(),
        barrier_ts,
        ttl_second,
      }),
    }
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    match self.pd {
      Some(pd) => pd.delete_gc_barrier(keyspace_id, barrier_id).await,
      None => Ok(()),
    }
  }
}

/// Drives durable index recovery until `stop` is aborted.
pub(crate) async fn run<B: KvClient>(engine: Rc<EngineCtx<B>>, stop: AbortToken) {
  let mut idle_ms = RECOVERY_IDLE_MIN_MS;
  loop {
    let pd = RecoveryPd::new(engine.runtime.gc.as_deref());
    let started = match engine.ddl_executor() {
      Ok(executor) => scan(&executor, &pd, &stop).await,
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
async fn scan<B: KvClient, P: GcPd>(
  executor: &DdlExecutor<B>,
  pd: &P,
  stop: &AbortToken,
) -> usize {
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(RECOVERY_SCAN_BUDGET_MS)),
    None,
    None,
  );
  match executor
    .recover_index_jobs(pd, budget, stop, RECOVERY_MAX_JOBS)
    .await
  {
    Ok(cnt) => cnt,
    Err(err) => {
      log::warn!("anydb: DDL index recovery scan failed: {err}");
      0
    }
  }
}
