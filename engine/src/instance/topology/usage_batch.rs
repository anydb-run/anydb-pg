//! Low-frequency per-worker SPSC batch handoff for local usage aggregation.

use core::{future::pending, time::Duration};
use std::rc::Rc;

use anydb_spi_kv::KvStore;
use anydb_usage::{LocalUsageBatch, UsageCollector};
use hio::{Either, select, spawn_local};
use hio_chan::{AsyncTx, MAsyncRx, Mux, mpmc, spsc};
use hio_exec::sleep;
use hio_sync::AbortToken;

use super::coordinator::{CoreReport, CoreReportRx};
use crate::{
  Error, Result,
  engine::{EngineCtx, LOCAL_USAGE_FLUSH_INTERVAL_MS},
};

/// Single-slot handoff routing the usage batch multiplexer to the Infra core.
pub(super) type UsageBatchMuxRx = MAsyncRx<mpmc::One<Mux<spsc::Ring<LocalUsageBatch>>>>;
/// Per-worker slot routing one SPSC batch sender to one SQL core.
pub(super) type UsageBatchSlotRx = MAsyncRx<mpmc::One<AsyncTx<spsc::Ring<LocalUsageBatch>>>>;
/// Single-slot mux wrapper returned by [`spsc_mux_slots`].
pub(super) type MuxSlotRx<T> = MAsyncRx<mpmc::One<Mux<spsc::Ring<T>>>>;
/// Per-worker sender slot returned by [`spsc_mux_slots`].
pub(super) type ChanSlotRx<T> = MAsyncRx<mpmc::One<AsyncTx<spsc::Ring<T>>>>;
/// Combined mux receiver and per-worker sender slots.
pub(super) type MuxSlotPair<T> = (MuxSlotRx<T>, Vec<ChanSlotRx<T>>);

/// Hands one value through a single-slot async channel.
pub(super) fn handoff_one<T: Send>(
  val: T,
  err_msg: &'static str,
) -> Result<MAsyncRx<mpmc::One<T>>> {
  let (tx, rx) = mpmc::one_async::<T>();
  tx.try_send(val)
    .map_err(|_| Error::Runtime(Box::new(String::from(err_msg))))?;
  Ok(rx)
}

/// Builds a bounded SPSC mux with one depth-1 sender slot per SQL worker core.
pub(super) fn spsc_mux_slots<T: Send>(worker_cnt: usize, label: &str) -> Result<MuxSlotPair<T>> {
  let mut mux = Mux::<spsc::Ring<T>>::new();
  let mut slot_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (slot_tx, slot_rx) = mpmc::one_async::<AsyncTx<spsc::Ring<T>>>();
    slot_tx
      .try_send(mux.bounded_async_tx(1))
      .map_err(|_| Error::Runtime(Box::new(format!("{label} sender routing failed"))))?;
    slot_li.push(slot_rx);
  }
  Ok((handoff_one(mux, "mux routing failed")?, slot_li))
}

/// Builds a bounded SPSC mux with one sender slot per SQL worker core.
pub(super) fn spsc_batch_mux_slots(
  worker_cnt: usize,
  cap: usize,
  label: &str,
) -> Result<(UsageBatchMuxRx, Vec<UsageBatchSlotRx>)> {
  let mut mux = Mux::<spsc::Ring<LocalUsageBatch>>::new();
  let mut slot_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (slot_tx, slot_rx) = mpmc::one_async::<AsyncTx<spsc::Ring<LocalUsageBatch>>>();
    slot_tx
      .try_send(mux.bounded_async_tx(cap.max(1)))
      .map_err(|_| Error::Runtime(Box::new(format!("{label} sender routing failed"))))?;
    slot_li.push(slot_rx);
  }
  Ok((handoff_one(mux, "usage batch mux routing failed")?, slot_li))
}

/// Spawns the low-frequency periodic local usage flusher on one SQL worker core.
pub(super) fn spawn_local_usage_flusher<B: KvStore + Clone + 'static>(
  engine: Rc<EngineCtx<B>>,
  abort: AbortToken,
) {
  let interval = Duration::from_millis(LOCAL_USAGE_FLUSH_INTERVAL_MS);
  spawn_local(async move {
    loop {
      match select(sleep(interval), abort.aborted()).await {
        Either::Left(()) => engine.flush_local_usage(),
        Either::Right(()) => break,
      }
    }
  });
}

/// Drains all ready worker-aggregated usage batches into `collector`.
pub(super) fn drain_usage_batch_mux(
  mux: &mut Mux<spsc::Ring<LocalUsageBatch>>,
  collector: &mut UsageCollector,
) {
  while !collector.backpressured() {
    match mux.try_recv() {
      Ok(batch) => {
        let rejected = collector.ingest_batch(batch);
        if rejected > 0 {
          log::warn!("anydb: rejected {rejected} pre-aggregated local usage deltas");
        }
      }
      Err(_) => break,
    }
  }
}

/// Drains every remaining worker-aggregated usage batch on graceful shutdown.
pub(super) fn drain_usage_batch_mux_shutdown(
  mux: &mut Mux<spsc::Ring<LocalUsageBatch>>,
  collector: &mut UsageCollector,
) {
  while let Ok(batch) = mux.try_recv() {
    let rejected = collector.ingest_batch(batch);
    if rejected > 0 {
      log::warn!("anydb: rejected {rejected} pre-aggregated local usage deltas on shutdown");
    }
  }
}

/// Rejects a single worker report received after Infra enters shutdown.
fn reject_shutdown_report(report: CoreReport) {
  if let CoreReport::PublishSnapshot { ack_tx, .. } = report {
    let _ = ack_tx.send(Err(Error::runtime("node snapshot publish channel closed")));
  }
}

/// Drains and rejects every queued worker report so blocked oneshot waiters wake immediately.
pub(super) fn drain_report_rx_shutdown(report_rx: &CoreReportRx) {
  while let Ok(report) = report_rx.try_recv() {
    reject_shutdown_report(report);
  }
}

/// Borrowed handles drained together during Infra-core graceful shutdown.
pub(super) struct ShutdownDrain<'a> {
  pub(super) done_mux: &'a mut Mux<spsc::Ring<()>>,
  pub(super) usage_batch_mux: &'a mut Mux<spsc::Ring<LocalUsageBatch>>,
  pub(super) report_rx: &'a mut CoreReportRx,
  pub(super) collector: &'a mut UsageCollector,
  pub(super) done_cnt: &'a mut usize,
  pub(super) worker_cnt: usize,
}

/// Drains worker completion notices, local usage batches and reports on shutdown.
pub(super) async fn drain_shutdown_workers(drain: ShutdownDrain<'_>) -> bool {
  let ShutdownDrain {
    done_mux,
    usage_batch_mux,
    report_rx,
    collector,
    done_cnt,
    worker_cnt,
  } = drain;
  let mut batch_open = true;
  let mut report_open = true;
  while *done_cnt < worker_cnt {
    drain_usage_batch_mux_shutdown(usage_batch_mux, collector);
    drain_report_rx_shutdown(report_rx);
    let batch_fut = async {
      if batch_open {
        usage_batch_mux.recv_async().await
      } else {
        pending().await
      }
    };
    let report_fut = async {
      if report_open {
        report_rx.recv().await
      } else {
        pending().await
      }
    };
    match select(done_mux.recv_async(), select(batch_fut, report_fut)).await {
      Either::Left(Ok(())) => *done_cnt = done_cnt.saturating_add(1),
      Either::Left(Err(_)) => return false,
      Either::Right(Either::Left(Ok(batch))) => {
        let rejected = collector.ingest_batch(batch);
        if rejected > 0 {
          log::warn!("anydb: rejected {rejected} pre-aggregated local usage deltas on shutdown");
        }
      }
      Either::Right(Either::Left(Err(_))) => batch_open = false,
      Either::Right(Either::Right(Ok(report))) => reject_shutdown_report(report),
      Either::Right(Either::Right(Err(_))) => report_open = false,
    }
  }
  drain_report_rx_shutdown(report_rx);
  true
}
