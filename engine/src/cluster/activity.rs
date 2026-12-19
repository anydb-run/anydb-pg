//! System-view activity and replication row rendering.

use super::*;

impl<B: KvClient> EngineCtx<B> {
  /// Business activity rows visible to `(org, db)`.
  ///
  /// Only real backend sessions belong to an org scope; cluster compute-node
  /// rows are not org data and are deliberately excluded, so a caller can
  /// never treat a node broadcast pid as one of its own backends. The ACL-aware
  /// system view uses [`Self::cluster_activity_all_li`] instead.
  pub fn cluster_activity_li(&self, org: OrgId, db: DatabaseId) -> Vec<ActivityMeta> {
    self.activity_scope_li(Some((org, db)))
  }

  /// Activity rows of every scope, filtered later by the session clamp.
  ///
  /// Node rows carry the reserved system scope `(OrgId(0), DatabaseId(0))`
  /// so the view's `admits` rule decides their visibility exactly as it does
  /// for local backends.
  pub fn cluster_activity_all_li(&self) -> Vec<ActivityMeta> {
    self.activity_scope_li(None)
  }

  /// Collects activity rows under an optional exact `(org, db)` scope.
  ///
  /// Node rows only appear in the unscoped cluster-wide view; a scoped caller
  /// receives its own business sessions and nothing that is not org data.
  fn activity_scope_li(&self, scope: Option<(OrgId, DatabaseId)>) -> Vec<ActivityMeta> {
    let mut row_li: Vec<ActivityMeta> = Vec::new();
    if scope.is_none() {
      row_li.extend(
        self
          .cluster
          .cluster_view
          .borrow()
          .node_lease_li
          .iter()
          .map(|lease| node_activity(lease, OrgId::new(0), DatabaseId::new(0))),
      );
    }
    // Parked wire sessions keep their pid, org and quota, so they must stay
    // visible even though their executor was dehydrated.
    for (pid, org_id, db_id) in self.parked_session_li() {
      if scope.is_none_or(|(org, db)| org_id == org && db_id == db) {
        row_li.push(parked_activity(pid, org_id, db_id));
      }
    }
    let reg = self.cluster.activity_map.borrow();
    for (pid, activity) in reg.iter() {
      let visible = scope.is_none_or(|(org, db)| activity.org_id == org && activity.db_id == db);
      if visible {
        row_li.push(local_activity(*pid, activity));
      }
    }
    row_li
  }

  /// WAL sender rows synthesized from live logical replication slots.
  pub fn cluster_replication_li(&self) -> Vec<ReplicationMeta> {
    self
      .cluster
      .cluster_view
      .borrow()
      .slot_li
      .iter()
      .map(|(org_id, db_id, slot)| replication_row(*org_id, *db_id, slot))
      .collect()
  }

  /// Persists every staged `pg_cancel_backend` / `pg_terminate_backend` signal.
  ///
  /// # Errors
  ///
  /// Returns the TSO or catalog write failure.
  pub async fn flush_cancel_signal_li(&self, budget: TimeoutBudget) -> Result<()> {
    let staged_li: Vec<BackendSignal> = self.cluster.signal_li.borrow_mut().drain(..).collect();
    if staged_li.is_empty() {
      return Ok(());
    }
    let ts = self.store.tso.tso().await.map_err(Error::from)?;
    let expire_ts_ms = tso_physical_ms(ts).saturating_add(CANCEL_SIGNAL_TTL_MS);
    let node_pid = self.node_pid_u32();
    for request in staged_li {
      let reason = match request.kind {
        BackendSignalKind::Cancel => CancelReason::Cancel,
        BackendSignalKind::Terminate => CancelReason::Terminate,
      };
      let Ok(pid) = u32::try_from(request.pid) else {
        continue;
      };
      if pid == 0 {
        continue;
      }
      if pid != node_pid && self.cluster.cancel_map.borrow().contains_key(&pid) {
        self.cancel_backend_with(pid, reason);
        continue;
      }
      if pid == node_pid {
        self.cancel_backend_with(pid, reason);
      }
      let signal = CancelSignal {
        origin_id: self.advisory_origin(),
        expire_ts_ms,
        pid,
        reason,
        // Locally staged requests are emitted by this trusted node.
        auth: CancelAuth::Trusted,
      };
      self
        .catalog
        .kv
        .put_cancel_signal(node_id_of_pid(signal.pid), signal.pid, &signal, budget)
        .await?;
    }
    Ok(())
  }
}

/// One `pg_stat_activity` row per live compute node.
///
/// Node rows are cluster-wide, so they are rendered in the scope that asks for
/// them instead of whichever org happened to refresh the view first.
fn node_activity(lease: &NodeLease, org: OrgId, db: DatabaseId) -> ActivityMeta {
  let pid = node_pid_of(lease.node_id);
  ActivityMeta {
    org_id: org,
    db_id: db,
    datid: 0,
    datname: String::new(),
    pid,
    leader_pid: None,
    usesysid: 0,
    usename: String::new(),
    application_name: String::from("anydb"),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 0,
    xact_start: None,
    query_start: None,
    state_change: None,
    wait_event_type: None,
    wait_event: None,
    state: String::from("idle"),
    backend_xid: None,
    backend_xmin: None,
    query_id: None,
    query: format!(
      "applied_control_ts={} oldest_active_start_ts={}",
      lease.applied_control_ts, lease.oldest_active_start_ts
    ),
    backend_type: String::from("compute node"),
  }
}

/// One `pg_stat_activity` row for a dehydrated wire backend.
fn parked_activity(pid: u32, org_id: OrgId, db_id: DatabaseId) -> ActivityMeta {
  ActivityMeta {
    org_id,
    db_id,
    // The OID view is a display field; saturating the raw identifier keeps the
    // conversion exact for every representable `u32` without a lossy fallback.
    datid: db_id.get().min(u64::from(u32::MAX)) as u32,
    datname: String::new(),
    pid: pid as i32,
    leader_pid: None,
    usesysid: 0,
    usename: String::new(),
    application_name: String::new(),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 0,
    xact_start: None,
    query_start: None,
    state_change: None,
    wait_event_type: None,
    wait_event: None,
    state: String::from("idle"),
    backend_xid: None,
    backend_xmin: None,
    query_id: None,
    query: String::new(),
    backend_type: String::from("client backend"),
  }
}

/// One `pg_stat_activity` row for a local backend.
fn local_activity(pid: u32, activity: &SessionActivity) -> ActivityMeta {
  ActivityMeta {
    org_id: activity.org_id,
    db_id: activity.db_id,
    datid: activity.datid,
    datname: activity.datname.clone(),
    // Registered backend pids are positive 31-bit wire values, so the signed
    // view PostgreSQL reports is exact.
    pid: pid as i32,
    leader_pid: None,
    usesysid: activity.usesysid,
    usename: activity.usename.clone(),
    application_name: activity.application_name.clone(),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: activity.backend_start,
    xact_start: None,
    query_start: None,
    state_change: None,
    wait_event_type: None,
    wait_event: None,
    state: activity.state.clone(),
    backend_xid: None,
    backend_xmin: None,
    query_id: None,
    query: activity.query.clone(),
    backend_type: String::from("client backend"),
  }
}

/// One `pg_stat_replication` row per live slot lease.
fn replication_row(org_id: u64, db_id: u64, slot: &SlotState) -> ReplicationMeta {
  ReplicationMeta {
    org_id: OrgId::new(org_id),
    db_id: DatabaseId::new(db_id),
    pid: i32::try_from(slot.slot_id & 0x7fff_ffff)
      .unwrap_or(i32::MAX)
      .max(1),
    usesysid: 0,
    usename: String::new(),
    application_name: slot.name.clone(),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 0,
    backend_xmin: None,
    state: String::from("streaming"),
    sent_lsn: Some(slot.confirmed_flush_lsn),
    write_lsn: Some(slot.confirmed_flush_lsn),
    flush_lsn: Some(slot.confirmed_flush_lsn),
    replay_lsn: None,
    write_lag: None,
    flush_lag: None,
    replay_lag: None,
    sync_priority: 0,
    sync_state: String::from("async"),
    reply_time: None,
  }
}

/// Parses one `SYS_REPL_SLOT` key into `(org, database, slot)`.
pub(super) fn parse_repl_slot_key(key: &[u8]) -> Option<(u64, u64, u64)> {
  let prefix = table_prefix_with(SYS_REPL_SLOT, 0);
  let tail = key.strip_prefix(prefix.as_slice())?;
  if tail.len() != 24 {
    return None;
  }
  let org = u64::from_be_bytes(tail.get(..8)?.try_into().ok()?);
  let db = u64::from_be_bytes(tail.get(8..16)?.try_into().ok()?);
  let slot = u64::from_be_bytes(tail.get(16..24)?.try_into().ok()?);
  Some((org, db, slot))
}
