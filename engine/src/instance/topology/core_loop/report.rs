//! Infra core node-lease publish tracking and report draining.

use anydb_cdc::WatchRouter;
use hio::rt::PlatWake;

use super::*;

/// Last published node-lease stamp tracked by the Infra core.
pub(super) struct LeasePublishStamp {
  pub(super) ms: u64,
  pub(super) ver: u64,
  pub(super) oldest: u64,
}

type PublishWaiter = (TimeoutBudget, OneshotTx<Result<SnapshotPublishAck>>);

/// Drains queued reports and group-commits pending `PublishSnapshot` waiters.
pub(super) async fn drain_report_li<B: KvStore + Clone + 'static>(
  report_rx: &CoreReportRx,
  engine: &EngineCtx<B>,
  coordinator: &RefCell<NodeCoordinator>,
  watch: &mut WatchRouter<PlatWake>,
  lease_stamp: &mut LeasePublishStamp,
  initial: Option<CoreReport>,
) {
  let mut publish_li: Vec<PublishWaiter> = Vec::new();
  let mut pending_report = initial;
  while let Some(report) = pending_report.take().or_else(|| report_rx.try_recv().ok()) {
    match report {
      CoreReport::PublishSnapshot {
        core_idx,
        min_ts,
        budget,
        ack_tx,
      } => {
        coordinator.borrow_mut().set_snapshot_min(core_idx, min_ts);
        publish_li.push((budget, ack_tx));
      }
      CoreReport::OrgCacheInterest {
        core_idx,
        org_id,
        active,
      } => {
        coordinator
          .borrow_mut()
          .set_org_interest(core_idx, org_id, active);
        watch.set_org_interest(core_idx, org_id, active);
      }
      CoreReport::OrgCacheInterestSync { ack_tx } => {
        let _ = ack_tx.send(());
      }
      other => coordinator.borrow_mut().apply_report(other),
    }
  }
  coordinator.borrow_mut().flush_summaries();
  if publish_li.is_empty() {
    return;
  }
  let mut budget = publish_li[0].0;
  for &(next, _) in &publish_li[1..] {
    if next.effective_deadline().is_none()
      || matches!((budget.effective_deadline(), next.effective_deadline()), (Some(c), Some(n)) if n > c)
    {
      budget = next;
    }
  }
  match engine.publish_node_lease_returning(budget).await {
    Ok((lease, generation)) => {
      lease_stamp.ms = unix_now_ms();
      lease_stamp.ver = engine.node_applied_control_ts();
      lease_stamp.oldest = engine.oldest_active_start_ts();
      let lease_pair = lease.map(|l| (l, engine.lease.tso_wall_offset_ms.get()));
      let summary = {
        let mut coord = coordinator.borrow_mut();
        coord.record_generation(generation);
        coord.record_lease(lease_pair);
        coord.flush_summaries();
        coord.summary()
      };
      let ack = SnapshotPublishAck {
        summary,
        lease,
        generation,
      };
      for (_, ack_tx) in publish_li {
        let _ = ack_tx.send(Ok(ack));
      }
    }
    Err(err) => {
      let msg = err.to_string();
      for (_, ack_tx) in publish_li {
        let _ = ack_tx.send(Err(Error::runtime(msg.clone())));
      }
    }
  }
}
