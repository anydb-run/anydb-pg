//! r8k7: directory consumers scan bounded pages at one snapshot, clean cancel
//! signals in batches without replaying them on retry, and swap the cluster
//! view only after a complete refresh.

use std::{error, rc::Rc};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget, tso_physical_ms};
use anydb_catalog::{
  CATALOG_SCAN_PAGE_ROW_MAX, CancelAuth, CancelReason, CancelSignal, Catalog, NodeLease,
  cancel_signal_key, node_lease_key, repl_slot_key,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::pid_node_id;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, cluster::EmbedCancelListener};
use anydb_pg_repl::SlotState;
use anydb_pg_server::cluster::CancelListenerSpi;
use anydb_spi_kv::{KvErr, KvStore};
use hio::MockRuntime;
use probe_store::{ProbeCdcFeed, ProbeFault, ProbeStore};
use shared_mock::{GatePoint, SharedMockClient};

use crate::{probe_store, shared_mock, stack::on_test_stack, support};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type RawPair = (Vec<u8>, Vec<u8>);

fn assert_bounded(limit_li: &[u32], label: &str) {
  assert!(!limit_li.is_empty(), "{label}: no scan request recorded");
  assert!(
    limit_li
      .iter()
      .all(|limit| *limit > 0 && *limit <= CATALOG_SCAN_PAGE_ROW_MAX),
    "{label}: scan request exceeded the page cap: {limit_li:?}"
  );
}

fn slot_row(org_id: u64, db_id: u64, idx: usize) -> (Vec<u8>, Vec<u8>) {
  let name = format!("slot_{idx:05}");
  let mut slot =
    SlotState::try_new(&name, "pgoutput", 1_000 + idx as u64).expect("valid slot state");
  slot.lease_owner = 7;
  slot.lease_until_ms = u64::MAX;
  (
    repl_slot_key(org_id, db_id, &slot.name),
    slot.encode().expect("encode slot"),
  )
}

async fn put_pairs<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  pair_li: &[RawPair],
) -> TestResult {
  for chunk in pair_li.chunks(200) {
    catalog.put_raw_li(chunk, TimeoutBudget::empty()).await?;
  }
  Ok(())
}

async fn stage_wire_signals<B: KvStore + Clone + 'static>(
  node: &EngineCtx<B>,
  cnt: usize,
) -> TestResult<u64> {
  let ts = node.probe().tso.tso().await?;
  let target = u64::from(pid_node_id(node.node_pid_u32()));
  let auth = CancelAuth::wire_secret(b"r8k7").ok_or("wire secret")?;
  let expire_ts_ms = tso_physical_ms(ts).saturating_add(30_000);
  let mut pair_li = Vec::new();
  for idx in 0..cnt {
    let pid = 10_000_u32
      .checked_add(u32::try_from(idx).map_err(|_| "pid overflow")?)
      .ok_or("pid overflow")?;
    let signal = CancelSignal {
      origin_id: LeaseOwnerId::default(),
      expire_ts_ms,
      pid,
      reason: CancelReason::Cancel,
      auth,
    };
    pair_li.push((cancel_signal_key(target, pid), signal.encode().to_vec()));
  }
  let catalog = &node.probe().kv;
  for chunk in pair_li.chunks(200) {
    catalog.put_raw_li(chunk, TimeoutBudget::empty()).await?;
  }
  Ok(target)
}

#[test]
fn r8k7_cancel_scan_pages_cleans_in_batches_and_keeps_bounded_requests() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let cluster = MockKvCluster::new();
      let codec = support::resolve_keyspace(&cluster, &cfg)?;
      let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
      let node = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
      let target = stage_wire_signals(&node, 1_100).await?;
      let prewrite_before = metric.write_commit_cnt.get();

      let mut listener =
        EmbedCancelListener::<ProbeStore, ProbeCdcFeed>::with_feed(Rc::clone(&node)).await?;
      listener.poll().await?;
      let wire_li = listener.take_wire_cancel_li();
      assert_eq!(wire_li.len(), 1_100);
      assert!(
        node
          .probe()
          .kv
          .list_cancel_signal_li(target, TimeoutBudget::empty())
          .await?
          .is_empty(),
        "every replayed signal row must be reclaimed"
      );
      assert!(
        metric
          .write_commit_cnt
          .get()
          .saturating_sub(prewrite_before)
          >= 5,
        "cleanup must commit in bounded delete batches"
      );
      assert_bounded(&metric.scan_limit_li.borrow(), "cancel scan");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn r8k7_cancel_retry_after_delete_failure_delivers_each_signal_once() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let cluster = MockKvCluster::new();
      let codec = support::resolve_keyspace(&cluster, &cfg)?;
      let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
      let node = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
      let target = stage_wire_signals(&node, 3).await?;
      let mut listener =
        EmbedCancelListener::<ProbeStore, ProbeCdcFeed>::with_feed(Rc::clone(&node)).await?;

      metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable("injected".into())));
      assert!(
        listener.poll().await.is_err(),
        "a failed reclaim commit must surface"
      );
      assert!(
        listener.take_wire_cancel_li().is_empty(),
        "signals must not be delivered before their row cleanup commits"
      );
      assert_eq!(
        node
          .probe()
          .kv
          .list_cancel_signal_li(target, TimeoutBudget::empty())
          .await?
          .len(),
        3
      );

      listener.poll().await?;
      assert_eq!(listener.take_wire_cancel_li().len(), 3);
      assert!(
        node
          .probe()
          .kv
          .list_cancel_signal_li(target, TimeoutBudget::empty())
          .await?
          .is_empty()
      );
      assert_bounded(&metric.scan_limit_li.borrow(), "cancel retry scan");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn r8k7_repl_slot_listing_pages_all_bounded_at_one_snapshot() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let cluster = MockKvCluster::new();
      let codec = support::resolve_keyspace(&cluster, &cfg)?;
      let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
      let node = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
      let pair_li: Vec<_> = (0..1_100).map(|idx| slot_row(1, 2, idx)).collect();
      put_pairs(node.probe().kv, &pair_li).await?;

      let slot_li = node.repl_backend(1, 2).list_repl_slot_li().await?;
      assert_eq!(slot_li.len(), 1_100);
      let limit_li = metric.scan_limit_li.borrow().clone();
      assert_bounded(&limit_li, "repl slot scan");
      assert!(
        limit_li.len() >= 2,
        "a large slot directory must span multiple bounded pages: {limit_li:?}"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn r8k7_cluster_refresh_pages_and_swaps_only_a_complete_view() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let cluster = MockKvCluster::new();
      let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
      let client = SharedMockClient::new(cluster, keyspace);
      let engine = EngineCtx::from_backend(client.clone(), &cfg)?;

      let lease = NodeLease {
        node_id: NodeId::new(1).ok_or("node id")?,
        owner_id: LeaseOwnerId::new([1; 16]),
        expire_ts_ms: u64::MAX,
        applied_control_ts: 1,
        oldest_active_start_ts: 0,
      };
      let mut pair_li = vec![(node_lease_key(1), lease.encode().to_vec())];
      pair_li.extend((0..1_100).map(|idx| slot_row(1, 2, idx)));
      for chunk in pair_li.chunks(200) {
        engine
          .probe()
          .kv
          .put_raw_li(chunk, TimeoutBudget::empty())
          .await?;
      }

      engine.refresh_cluster_view(TimeoutBudget::empty()).await?;
      {
        let view = engine.probe().cluster_view.borrow();
        assert_eq!(view.node_lease_li.len(), 1);
        assert_eq!(view.slot_li.len(), 1_100);
      }
      let limit_li = client.scan_limit_li();
      assert_bounded(&limit_li, "cluster refresh scan");
      assert!(
        limit_li.len() >= 2,
        "cluster refresh must page the slot directory: {limit_li:?}"
      );

      let old_slot_li = engine.probe().cluster_view.borrow().slot_li.clone();
      client.arm_fault_current(GatePoint::Scan);
      assert!(
        engine
          .refresh_cluster_view(TimeoutBudget::empty())
          .await
          .is_err(),
        "injected scan failure must surface"
      );
      {
        let view = engine.probe().cluster_view.borrow();
        assert_eq!(view.node_lease_li.len(), 1);
        assert_eq!(
          view.slot_li, old_slot_li,
          "a failed refresh keeps the old view"
        );
      }

      engine.refresh_cluster_view(TimeoutBudget::empty()).await?;
      assert_eq!(engine.probe().cluster_view.borrow().slot_li.len(), 1_100);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
