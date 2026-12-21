//! Compute-node lease heartbeats, cluster view refresh and per-core channel registration.

use core::result::Result as CoreResult;
use std::cell::RefCell;

use anydb_catalog::{CATALOG_SCAN_PAGE_ROW_MAX, parse_repl_slot_key, scan_range_page_req};
use hio::chan::oneshot;

use super::*;
use crate::{
  engine::NodeCoreSlot,
  instance::{
    bind_snapshot_slot, engine_key_of,
    infra::{CoreClient, InfraClient, LocalClient, WorkerClient, format_key_hex},
    insert_core_client, local_node_min, report_client_applied, store_node_lease,
    topology::{CoreReport, CoreReportTx, NodeCoordinator, SnapshotPublishAck, SummaryRx},
    with_core_client_mut, with_standalone_gen,
  },
};

impl<B: KvClient> EngineCtx<B> {
  /// Registers this core as a single-core embedded instance without a topology.
  pub(crate) fn register_applied_control_watermark(&self) -> NodeCoreSlot {
    let engine_key = engine_key_of(self);
    let initial = self.applied_control_ts();
    let local_snapshot_min = bind_snapshot_slot(engine_key);
    insert_core_client(
      engine_key,
      CoreClient::Local(LocalClient {
        last_applied: initial,
        local_snapshot_min,
        generation: None,
        last_lease: None,
      }),
    );
    NodeCoreSlot { engine_key }
  }

  /// Registers the dedicated Infra core directly against its owned coordinator.
  pub(crate) fn register_infra_node_core(
    &self,
    coord: Rc<RefCell<NodeCoordinator>>,
  ) -> NodeCoreSlot {
    let engine_key = engine_key_of(self);
    let initial = self.applied_control_ts();
    let local_snapshot_min = bind_snapshot_slot(engine_key);
    {
      let mut coord_mut = coord.borrow_mut();
      coord_mut.advance_watermark(0, initial);
      coord_mut.set_snapshot_min(0, local_snapshot_min);
      coord_mut.flush_summaries();
    }
    insert_core_client(
      engine_key,
      CoreClient::Infra(InfraClient {
        last_applied: initial,
        last_lease: None,
        coord,
      }),
    );
    NodeCoreSlot { engine_key }
  }

  /// Registers a SQL worker core against its per-instance `hio::chan` endpoints.
  pub(crate) fn register_worker_node_core(
    &self,
    core_idx: usize,
    report_tx: CoreReportTx,
    summary_rx: SummaryRx,
  ) -> NodeCoreSlot {
    let engine_key = engine_key_of(self);
    let initial = self.applied_control_ts();
    let local_snapshot_min = bind_snapshot_slot(engine_key);
    let mut worker = WorkerClient {
      core_idx,
      last_applied: initial,
      pending_watermark: (initial != 0).then_some(initial),
      pending_snapshot: local_snapshot_min != 0,
      pending_exit: false,
      snapshot_seq: 0,
      local_snapshot_min,
      last_summary: None,
      last_lease: None,
      last_synced_lease: None,
      report_tx,
      summary_rx,
    };
    worker.flush_pending();
    insert_core_client(engine_key, CoreClient::Worker(Box::new(worker)));
    NodeCoreSlot { engine_key }
  }

  /// Reliably flushes any pending watermark, snapshot and exit event before drop.
  pub(crate) async fn flush_core_exit(&self) {
    let engine_key = engine_key_of(self);
    let state = with_core_client_mut(engine_key, |slot| match slot {
      Some(CoreClient::Worker(worker)) => {
        worker.pending_exit = true;
        Some((
          worker.report_tx.clone(),
          worker.core_idx,
          worker.pending_watermark,
          worker.pending_snapshot,
          worker.local_snapshot_min,
        ))
      }
      _ => None,
    });
    let Some((report_tx, core_idx, pending_wm, pending_snap, min_ts)) = state else {
      return;
    };
    if let Some(ts) = pending_wm
      && report_tx
        .send(CoreReport::Watermark { core_idx, ts })
        .await
        .is_err()
    {
      return;
    }
    if pending_snap
      && report_tx
        .send(CoreReport::SnapshotMin { core_idx, min_ts })
        .await
        .is_err()
    {
      return;
    }
    let _ = report_tx.send(CoreReport::CoreExit { core_idx }).await;
    with_core_client_mut(engine_key, |slot| {
      if let Some(CoreClient::Worker(worker)) = slot {
        worker.pending_watermark = None;
        worker.pending_snapshot = false;
        worker.pending_exit = false;
      }
    });
  }

  /// Reads the cached node incarnation generation from the coordinator or local state.
  pub(crate) async fn cached_node_generation(&self) -> Option<u64> {
    let engine_key = engine_key_of(self);
    let remote: CoreResult<Option<u64>, CoreReportTx> =
      with_core_client_mut(engine_key, |slot| match slot {
        Some(CoreClient::Infra(infra)) => Ok(infra.coord.borrow().generation()),
        Some(CoreClient::Worker(worker)) => {
          worker.drain_summary();
          worker
            .last_summary
            .and_then(|summary| summary.generation)
            .map_or_else(|| Err(worker.report_tx.clone()), |val| Ok(Some(val)))
        }
        Some(CoreClient::Local(local)) => Ok(local.generation),
        None => Ok(with_standalone_gen(|tbl| tbl.get(&engine_key).copied())),
      });
    let report_tx = match remote {
      Ok(val) => return val,
      Err(tx) => tx,
    };
    let (ack_tx, ack_rx) = oneshot::channel::<Option<u64>>();
    if report_tx
      .send(CoreReport::GetGeneration { ack_tx })
      .await
      .is_err()
    {
      return None;
    }
    ack_rx.await.ok().flatten()
  }

  /// Stores and reconciles a bumped node incarnation generation with the coordinator.
  pub(crate) async fn store_node_generation(&self, bumped: u64) -> u64 {
    let engine_key = engine_key_of(self);
    let remote: CoreResult<u64, CoreReportTx> =
      with_core_client_mut(engine_key, |slot| match slot {
        Some(CoreClient::Infra(infra)) => {
          let mut coord = infra.coord.borrow_mut();
          let value = coord.record_generation(bumped);
          coord.flush_summaries();
          Ok(value)
        }
        Some(CoreClient::Worker(worker)) => Err(worker.report_tx.clone()),
        Some(CoreClient::Local(local)) => {
          let next = local.generation.map_or(bumped, |cur| cur.max(bumped));
          local.generation = Some(next);
          Ok(next)
        }
        None => Ok(with_standalone_gen(|tbl| {
          let entry = tbl.entry(engine_key).or_insert(bumped);
          *entry = (*entry).max(bumped);
          *entry
        })),
      });
    let report_tx = match remote {
      Ok(val) => return val,
      Err(tx) => tx,
    };
    let (ack_tx, ack_rx) = oneshot::channel::<u64>();
    if report_tx
      .send(CoreReport::SetGeneration {
        generation: bumped,
        ack_tx,
      })
      .await
      .is_err()
    {
      return bumped;
    }
    let value = ack_rx.await.unwrap_or(bumped);
    with_core_client_mut(engine_key, |slot| {
      if let Some(CoreClient::Worker(worker)) = slot
        && let Some(summary) = worker.last_summary.as_mut()
      {
        summary.generation = Some(summary.generation.map_or(value, |cur| cur.max(value)));
      }
    });
    value
  }

  /// Requests the Infra core to merge this worker's snapshot and publish `SYS_NODE_LEASE`.
  ///
  /// Returns the committed lease and incarnation generation so the caller can
  /// verify the snapshot proof without issuing redundant TSO/Get RPCs.
  ///
  /// # Errors
  ///
  /// Returns an error when the report channel is closed, the acknowledgement is
  /// dropped, or the Infra core fails to publish the lease.
  pub(crate) async fn publish_worker_snapshot(
    &self,
    budget: TimeoutBudget,
  ) -> Result<(Option<NodeLease>, u64)> {
    let engine_key = engine_key_of(self);
    let req = with_core_client_mut(engine_key, |slot| match slot {
      Some(CoreClient::Worker(worker)) => {
        worker.drain_summary();
        Some((
          worker.report_tx.clone(),
          worker.core_idx,
          worker.pending_watermark,
          worker.local_snapshot_min,
          worker.snapshot_seq,
        ))
      }
      _ => None,
    });
    let Some((report_tx, core_idx, pending_wm, min_ts, sent_seq)) = req else {
      return self.publish_node_lease_returning(budget).await;
    };
    if let Some(ts) = pending_wm {
      report_tx
        .send(CoreReport::Watermark { core_idx, ts })
        .await
        .map_err(|_| Error::runtime("node watermark report channel closed"))?;
    }
    let (ack_tx, ack_rx) = oneshot::channel::<Result<SnapshotPublishAck>>();
    report_tx
      .send(CoreReport::PublishSnapshot {
        core_idx,
        min_ts,
        budget,
        ack_tx,
      })
      .await
      .map_err(|_| Error::runtime("node snapshot publish channel closed"))?;
    let ack = ack_rx
      .await
      .map_err(|_| Error::runtime("node snapshot publish ack channel closed"))??;
    let synced_lease = if let Some(lease) = ack.lease {
      let tso_now = lease.expire_ts_ms.saturating_sub(NODE_LEASE_TTL_MS);
      let offset = tso_now as i64 - now_ms() as i64;
      self.lease.tso_wall_offset_ms.set(offset);
      let _ = self.lease.schema_validator.observe_lease(&lease, tso_now);
      self
        .catalog
        .kv
        .set_table_lock_snapshot_lease(lease.expire_ts_ms, offset);
      Some((lease, offset))
    } else {
      self.lease.schema_validator.expire_lease();
      self.catalog.kv.expire_table_lock_snapshot();
      None
    };
    with_core_client_mut(engine_key, |slot| {
      if let Some(CoreClient::Worker(worker)) = slot {
        if let Some(mut summary) = ack.summary {
          summary.generation = Some(
            summary
              .generation
              .map_or(ack.generation, |cur| cur.max(ack.generation)),
          );
          worker.last_summary = Some(summary);
        }
        worker.last_lease = ack.lease;
        worker.last_synced_lease = synced_lease;
        worker.drain_summary();
        if pending_wm.is_some() && worker.pending_watermark == pending_wm {
          worker.pending_watermark = None;
        }
        if worker.snapshot_seq == sent_seq {
          worker.pending_snapshot = false;
        }
      }
    });
    Ok((ack.lease, ack.generation))
  }

  /// Syncs this SQL worker core's local lease proofs from Infra's summary ring.
  #[inline]
  pub(crate) fn sync_worker_lease_from_summary(&self) {
    let update = with_core_client_mut(engine_key_of(self), |slot| match slot {
      Some(CoreClient::Worker(worker)) => worker.take_updated_lease(),
      _ => None,
    });
    match update {
      Some(Some((lease, offset))) => {
        let tso_now = lease.expire_ts_ms.saturating_sub(NODE_LEASE_TTL_MS);
        self.lease.tso_wall_offset_ms.set(offset);
        let _ = self.lease.schema_validator.observe_lease(&lease, tso_now);
        self
          .catalog
          .kv
          .set_table_lock_snapshot_lease(lease.expire_ts_ms, offset);
      }
      Some(None) => {
        self.lease.schema_validator.expire_lease();
        self.catalog.kv.expire_table_lock_snapshot();
      }
      None => {}
    }
  }

  /// Publishes this core's latest applied control watermark to its coordinator.
  pub(crate) fn report_applied_control_ts(&self) {
    report_client_applied(engine_key_of(self), self.applied_control_ts());
  }

  /// Node lease watermark: the minimum applied control TSO across all cores.
  pub(crate) fn node_applied_control_ts(&self) -> u64 {
    local_node_min(engine_key_of(self)).unwrap_or_else(|| self.applied_control_ts())
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Publishes this node's lease when its applied control watermark advanced.
  ///
  /// Schema-convergence barriers poll `SYS_NODE_LEASE.applied_control_ts`, so
  /// deferring a new watermark to the next periodic heartbeat would stall every
  /// local DDL for up to a third of the lease TTL.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub(crate) async fn heartbeat_node_lease(
    &self,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let applied_ver = self.node_applied_control_ts();
    // A starting or ending explicit transaction must reach the cluster lease
    // promptly, otherwise the safe point can pass a snapshot still in use.
    let oldest = self.oldest_active_start_ts();
    let last_ms = self.lease.last_node_lease_ms.get();
    if last_ms != 0
      && applied_ver <= self.lease.last_node_lease_ver.get()
      && oldest == self.lease.last_node_lease_oldest.get()
      && now_ms.saturating_sub(last_ms) < NODE_LEASE_TTL_MS / 3
    {
      return Ok(());
    }
    self.publish_node_lease(budget).await?;
    // Record the observation only after a committed heartbeat, so a failed
    // store call is retried on the next tick instead of waiting for the TTL.
    self.lease.last_node_lease_ms.set(now_ms);
    self.lease.last_node_lease_ver.set(applied_ver);
    self.lease.last_node_lease_oldest.set(oldest);
    Ok(())
  }

  /// Publishes or renews this compute node's `SYS_NODE_LEASE` heartbeat.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn publish_node_lease(&self, budget: TimeoutBudget) -> Result<()> {
    self.publish_node_lease_returning(budget).await.map(|_| ())
  }

  /// Publishes `SYS_NODE_LEASE` and returns the committed row plus incarnation generation.
  pub(crate) async fn publish_node_lease_returning(
    &self,
    budget: TimeoutBudget,
  ) -> Result<(Option<NodeLease>, u64)> {
    let node_id = self.node_id;
    // Bump the durable incarnation generation once per process lifetime, so a
    // restart invalidates every lease or snapshot proof from the previous
    // incarnation even though the deterministic node owner bytes are reused.
    let generation = self.ensure_node_generation(budget).await?;
    let template = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new(self.node_owner_raw()),
      expire_ts_ms: 0,
      applied_control_ts: self.node_applied_control_ts(),
      oldest_active_start_ts: self.oldest_active_start_ts(),
    };
    let committed = self
      .catalog
      .kv
      .upsert_node_lease(template, NODE_LEASE_TTL_MS, budget)
      .await?;
    store_node_lease(engine_key_of(self), committed);
    let Some(lease) = committed else {
      // Another incarnation owns a live lease for this node id or the CAS lost
      // the race, so no heartbeat was committed. The zero-RPC proof must expire
      // and the cluster view must drop this node's stale observation instead of
      // fabricating liveness.
      self.lease.schema_validator.expire_lease();
      self.catalog.kv.expire_table_lock_snapshot();
      self
        .cluster
        .cluster_view
        .borrow_mut()
        .node_lease_li
        .retain(|lease| lease.node_id != node_id);
      return Ok((None, generation));
    };
    // Derive the TSO physical timestamp stamped onto `lease` without issuing a
    // second TSO RPC, keeping each heartbeat at 1 TSO + 1 Get + 1 CAS Put.
    let tso_now = lease.expire_ts_ms.saturating_sub(NODE_LEASE_TTL_MS);
    let offset = tso_now as i64 - now_ms() as i64;
    self.lease.tso_wall_offset_ms.set(offset);
    // A committed heartbeat is also the local lease observation: the zero-RPC
    // schema proof and the cluster view must see the value the store committed
    // without waiting for the next remote scan.
    if !self.lease.schema_validator.observe_lease(&lease, tso_now) {
      log::warn!("anydb: committed node lease was rejected by the local schema proof");
    } else {
      self
        .catalog
        .kv
        .set_table_lock_snapshot_lease(lease.expire_ts_ms, offset);
    }
    {
      let mut view = self.cluster.cluster_view.borrow_mut();
      view.node_lease_li.retain(|lease| lease.node_id != node_id);
      view.node_lease_li.push(lease);
    }
    Ok((Some(lease), generation))
  }

  /// Refreshes the coordination cache from `SYS_NODE_LEASE` and `SYS_REPL_SLOT`.
  ///
  /// # Errors
  ///
  /// Returns the TSO, catalog, backend scan or corrupt `SYS_REPL_SLOT` entry
  /// failure.
  pub async fn refresh_cluster_view(&self, budget: TimeoutBudget) -> Result<()> {
    let ts = self.store.tso.tso().await.map_err(Error::from)?;
    let now_ms = tso_physical_ms(ts);
    let lease_li: Vec<NodeLease> = self
      .catalog
      .kv
      .list_node_lease_li_at(ts, budget)
      .await?
      .into_iter()
      .filter(|lease| lease.is_live(now_ms))
      .collect();
    let begin = table_prefix_with(SYS_REPL_SLOT, 0);
    let end = table_boundary(SYS_REPL_SLOT.saturating_add(1));
    let mut slot_li = Vec::new();
    let mut cursor = begin;
    loop {
      let (pair_li, next) = scan_range_page_req(
        self.catalog.kv.backend(),
        ScanReq {
          begin: cursor,
          end: end.clone(),
          limit: CATALOG_SCAN_PAGE_ROW_MAX,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "internal_catalog".into(),
          budget,
          now: Instant::now(),
        },
      )
      .await?;
      for (key, raw) in pair_li {
        let Some((org_id, db_id, _)) = parse_repl_slot_key(&key) else {
          return Err(Error::runtime(format!(
            "malformed SYS_REPL_SLOT key in cluster view refresh: key={}",
            format_key_hex(&key)
          )));
        };
        let slot = SlotState::decode(&raw).map_err(|err| {
          Error::runtime(format!(
            "corrupt SlotState in cluster view refresh for scope=({org_id},{db_id}) key={}: {err}",
            format_key_hex(&key)
          ))
        })?;
        if slot.is_live(now_ms) {
          slot_li.push((org_id, db_id, slot));
        }
      }
      let Some(next) = next else {
        break;
      };
      cursor = next;
    }
    // Publish only after both tables were fully scanned at one snapshot, so a
    // failed page leaves the previous view intact.
    *self.cluster.cluster_view.borrow_mut() = ClusterViewState {
      node_lease_li: lease_li,
      slot_li,
    };
    Ok(())
  }

  /// Deletes this node's heartbeat lease during a clean shutdown.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn release_node_lease(&self, budget: TimeoutBudget) -> Result<()> {
    self
      .catalog
      .kv
      .release_node_lease(self.node_id.get(), self.advisory_origin(), budget)
      .await?;
    Ok(())
  }

  /// Stable GC lease owner shared by every core of this compute node.
  #[inline]
  pub fn gc_lease_owner_id(&self) -> LeaseOwnerId {
    LeaseOwnerId::new(self.node_owner_raw())
  }

  /// Whether this compute node currently owns the live keyspace GC lease.
  pub async fn holds_gc_lease(&self, budget: TimeoutBudget) -> bool {
    let keyspace_id = self.store.keyspace.id().get();
    let lease = match self.catalog.kv.get_gc_lease(keyspace_id, budget).await {
      Ok(Some(lease)) => lease,
      Ok(None) => return false,
      Err(err) => {
        log::debug!("anydb: GC lease ownership probe failed: {err}");
        return false;
      }
    };
    if lease.owner_id != self.gc_lease_owner_id() {
      return false;
    }
    match self.store.tso.tso().await {
      Ok(ts) => lease.is_live(tso_physical_ms(ts)),
      Err(err) => {
        log::debug!("anydb: GC lease timestamp probe failed: {err}");
        false
      }
    }
  }
}
