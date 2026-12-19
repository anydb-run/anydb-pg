//! Compute-node lease heartbeats and cluster view refresh.

use anydb_catalog::{CATALOG_SCAN_PAGE_ROW_MAX, parse_repl_slot_key, scan_range_page_req};

use super::*;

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
    let node_id = self.node_id;
    // Bump the durable incarnation generation once per process lifetime, so a
    // restart invalidates every lease or snapshot proof from the previous
    // incarnation even though the deterministic node owner bytes are reused.
    let _generation = self.ensure_node_generation(budget).await?;
    let template = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new(self.node_owner_raw()),
      expire_ts_ms: 0,
      applied_control_ts: self.node_applied_control_ts(),
      oldest_active_start_ts: self.oldest_active_start_ts(),
    };
    // Observe the TSO clock before the commit so the local proof checks can
    // translate their wall clock into the clock that stamped the lease.
    let tso_now = tso_physical_ms(self.store.tso.tso().await.map_err(Error::from)?);
    self
      .lease
      .tso_wall_offset_ms
      .set(tso_now as i64 - now_ms() as i64);
    let current = self
      .catalog
      .kv
      .get_node_lease(node_id.get(), budget)
      .await?;
    let committed = if current.is_some() {
      self
        .catalog
        .kv
        .renew_node_lease(template, NODE_LEASE_TTL_MS, budget)
        .await?
    } else {
      self
        .catalog
        .kv
        .acquire_node_lease(template, NODE_LEASE_TTL_MS, budget)
        .await?
    };
    let Some(lease) = committed else {
      // Another incarnation owns a live lease for this node id or the CAS lost
      // the race, so no heartbeat was committed. The zero-RPC proof must expire
      // and the cluster view must drop this node's stale observation instead of
      // fabricating liveness.
      self.lease.schema_validator.expire_lease();
      self
        .cluster
        .cluster_view
        .borrow_mut()
        .node_lease_li
        .retain(|lease| lease.node_id != node_id);
      return Ok(());
    };
    // A committed heartbeat is also the local lease observation: the zero-RPC
    // schema proof and the cluster view must see the value the store committed
    // without waiting for the next remote scan.
    if !self.lease.schema_validator.observe_lease(&lease, tso_now) {
      log::warn!("anydb: committed node lease was rejected by the local schema proof");
    }
    {
      let mut view = self.cluster.cluster_view.borrow_mut();
      view.node_lease_li.retain(|lease| lease.node_id != node_id);
      view.node_lease_li.push(lease);
    }
    Ok(())
  }

  /// Refreshes the coordination cache from `SYS_NODE_LEASE` and `SYS_REPL_SLOT`.
  ///
  /// # Errors
  ///
  /// Returns the TSO, catalog or backend scan failure.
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
          continue;
        };
        let Ok(slot) = SlotState::decode(&raw) else {
          continue;
        };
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
}
