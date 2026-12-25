//! Transaction lifecycle, savepoints and routine staging.

use anydb_catalog::CancelReason;
use anydb_fts::store::KvGinStore;
use anydb_spi_kv::KvStore;

use super::{prelude::*, *};

mod commit;
pub(in crate::sql) mod control;
pub(crate) use commit::publish_index_overlay_in;

use crate::tier2::{DeferredFireReq, SetConstraintsReq, parse_set_constraints_sql};

/// Execution metadata looked up once per portal invocation.
pub(super) struct PortalExecMeta {
  pub sql: Option<Rc<str>>,
  pub needs_cluster_view: bool,
  pub ro_point: bool,
  pub skip_stmt_now: bool,
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  pub(super) async fn release_xact_advisory(&self) {
    let session = self.advisory_session();
    if !self.engine.has_xact_advisory_lock(session) {
      return;
    }
    let org = self.identity.auth.tenant_id.get();
    let db = self.identity.auth.db_id.get();
    match self
      .engine
      .cluster
      .advisory
      .release_transaction(org, db, session, TimeoutBudget::empty())
      .await
    {
      Ok(()) => self.engine.finish_xact_advisory(org, db, session),
      Err(err) => {
        // Teardown must still wake local waiters; the durable rows are reaped by
        // the advisory sweep when the release cannot reach storage.
        log::warn!("transaction advisory release failed: {err}");
      }
    }
    self.engine.cluster.lock_wake.signal();
  }

  /// Backend process id exposed to `pg_backend_pid` and advisory locks.
  pub(super) fn backend_pid(&self) -> i32 {
    if self.env.backend_pid != 0 {
      return i32::try_from(self.env.backend_pid)
        .unwrap_or(i32::MAX)
        .max(1);
    }
    i32::try_from(embedded_pid(
      self.engine.node_id,
      self.engine.cluster.core_id.get(),
      self.env.tier2_id,
    ))
    .unwrap_or(i32::MAX)
    .max(1)
  }

  /// Advisory lock session identifier matching [`Self::backend_pid`].
  pub(super) fn advisory_session(&self) -> u64 {
    u64::try_from(self.backend_pid()).unwrap_or(0)
  }

  /// Cancel token of this session, used to interrupt executor waits.
  pub(super) fn cancel_token(&self) -> Option<AbortToken> {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.session_cancel_token(pid)
  }

  /// Consumes one delivered cancel and installs a fresh source for later ones.
  pub(super) fn rearm_session_cancel(&mut self) {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    if let Some(cancel) = self.env.cancel.as_mut() {
      cancel.take_cancelled(&self.engine, pid);
    }
  }

  /// Whether `sql` observes cluster state that the cached view must refresh.
  ///
  /// The identifiers are matched case-insensitively in place, so a statement
  /// that never touches a cluster view costs no allocation on its hot path.
  pub(super) fn needs_cluster_view(sql: &str) -> bool {
    const VIEW_FN_LI: [&[u8]; 4] = [
      b"pg_stat_activity",
      b"pg_stat_replication",
      b"pg_cancel_backend",
      b"pg_terminate_backend",
    ];
    let bytes = sql.as_bytes();
    VIEW_FN_LI
      .iter()
      .any(|needle| contains_ascii_ci(bytes, needle))
  }

  /// Execution metadata looked up once per portal invocation.
  pub(super) fn portal_exec_meta(&self, portal: &str, max_row: u32) -> PortalExecMeta {
    let Some(prepared) = self
      .plan
      .portal
      .get(portal)
      .filter(|p| p.active)
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
    else {
      return PortalExecMeta {
        sql: None,
        needs_cluster_view: false,
        ro_point: false,
        skip_stmt_now: false,
      };
    };
    let cached = self.cached_plan_entry(prepared);
    let ro_point = !self.txn.explicit
      && self.txn.shared.is_none()
      && max_row == 0
      && self.default_isolation_level().is_read_committed()
      && prepared.can_fast_exec
      && self.engine.is_node_lease_live()
      && cached.as_ref().is_some_and(|entry| {
        entry.point_fast.is_some()
          && matches!(
            entry.plan.node(entry.plan.root()),
            Some(PlanNode::Project { .. } | PlanNode::Limit { .. })
          )
      });
    let skip_stmt_now = prepared.can_fast_exec
      && cached.as_ref().is_some_and(|entry| {
        entry.point_fast.as_ref().is_some_and(|f| !f.needs_effect)
          || entry.point_update.as_ref().is_some_and(|f| !f.needs_effect)
      });
    PortalExecMeta {
      sql: Some(Rc::clone(&prepared.trimmed_sql)),
      needs_cluster_view: prepared.needs_cluster_view,
      ro_point,
      skip_stmt_now,
    }
  }

  /// Diagnostic for a remote cancel or administrator terminate.
  pub(super) fn remote_cancel_diag(&self) -> Box<PgDiag> {
    if self.is_terminated() {
      Box::new(PgDiag::new(
        SQLSTATE_ADMIN_SHUTDOWN,
        "terminating connection due to administrator command",
      ))
    } else {
      Box::new(PgDiag::new(SQLSTATE_QUERY_CANCELED, "canceling statement"))
    }
  }

  /// Marks the backend active and applies the per-statement cluster hooks.
  ///
  /// Both simple and extended query execution go through this path, so
  /// `pg_stat_activity` and cancel delivery observe the same state transitions.
  pub(super) async fn begin_execution(
    &mut self,
    session_pid: u32,
    sql: &str,
    needs_cluster_view: bool,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let sql = (!sql.is_empty()).then(|| Rc::from(sql));
    self
      .begin_execution_inner(session_pid, sql, needs_cluster_view, budget, false)
      .await
  }

  fn check_cancel_and_clear_portal(&mut self, session_pid: u32) -> PgResult<()> {
    // A previous failed portal may not have reached its clear path.
    self.plan.active_portal.replace(None);
    let remote_cancel = self
      .env
      .cancel
      .as_mut()
      .is_some_and(|cancel| cancel.take_cancelled(&self.engine, session_pid));
    if remote_cancel || self.is_terminated() {
      return Err(self.remote_cancel_diag());
    }
    Ok(())
  }

  fn finish_begin_execution(
    &mut self,
    session_pid: u32,
    sql: Option<Rc<str>>,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    if budget.effective_deadline().is_some()
      && let Some(kind) = budget.expired_kind(Instant::now())
    {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    self.engine.mark_session_rc(session_pid, "active", sql);
    if !self.guc.map.is_empty()
      && let Some(application_name) = self.guc.map.get("application_name")
      && let Some(activity) = self
        .engine
        .cluster
        .activity_map
        .borrow_mut()
        .get_mut(&session_pid)
      && activity.application_name != application_name.as_str()
    {
      activity.application_name.clear();
      activity.application_name.push_str(application_name);
    }
    Ok(())
  }

  /// Synchronous fast path for [`Self::begin_execution_inner`].
  ///
  /// Returns `Ok(result)` when no snapshot fetch or cluster-view refresh is
  /// needed, or `Err(sql)` to fall back to the async path without reallocating.
  pub(super) fn try_begin_execution_fast(
    &mut self,
    session_pid: u32,
    sql: Option<Rc<str>>,
    needs_cluster_view: bool,
    budget: TimeoutBudget,
    reuse_ro_snap: bool,
  ) -> Result<PgResult<()>, Option<Rc<str>>> {
    if needs_cluster_view {
      return Err(sql);
    }
    if let Err(diag) = self.check_cancel_and_clear_portal(session_pid) {
      return Ok(Err(diag));
    }
    {
      let role_id = RoleId::new(self.identity.login_auth.principal_id.get());
      let org_id = OrgId::new(self.identity.login_auth.tenant_id.get());
      let Some(snapshot) = reuse_ro_snap
        .then(|| self.engine.cached_org_snapshot(org_id))
        .flatten()
      else {
        return Err(sql);
      };
      if snapshot
        .pg_role_of(role_id)
        .is_some_and(|role| role.org_id == org_id && (role.disabled || role.frozen))
      {
        let _ = self
          .engine
          .cancel_backend_with(session_pid, CancelReason::Terminate);
        return Ok(Err(self.remote_cancel_diag()));
      }
    }
    Ok(self.finish_begin_execution(session_pid, sql, budget))
  }

  /// Marks the backend active, allowing a resident `_sys` snapshot peek when
  /// `reuse_ro_snap` is enabled (live node lease on a read-only point select).
  pub(super) async fn begin_execution_inner(
    &mut self,
    session_pid: u32,
    sql: Option<Rc<str>>,
    needs_cluster_view: bool,
    budget: TimeoutBudget,
    reuse_ro_snap: bool,
  ) -> PgResult<()> {
    self.check_cancel_and_clear_portal(session_pid)?;
    {
      let role_id = RoleId::new(self.identity.login_auth.principal_id.get());
      let org_id = OrgId::new(self.identity.login_auth.tenant_id.get());
      let cached = reuse_ro_snap
        .then(|| self.engine.cached_org_snapshot(org_id))
        .flatten();
      let snapshot = match cached {
        Some(snap) => snap,
        None => pinned(|| self.engine.org_snapshot(org_id, budget))
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?,
      };
      if snapshot
        .pg_role_of(role_id)
        .is_some_and(|role| role.org_id == org_id && (role.disabled || role.frozen))
      {
        let _ = self
          .engine
          .cancel_backend_with(session_pid, CancelReason::Terminate);
        return Err(self.remote_cancel_diag());
      }
    }
    self.finish_begin_execution(session_pid, sql, budget)?;
    if needs_cluster_view {
      pinned(|| self.engine.refresh_cluster_view(budget))
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    Ok(())
  }

  /// Flushes staged cluster work and returns the backend to `idle`.
  ///
  /// Called on both the success and error paths so an early failure never
  /// strands the session as `active` in `pg_stat_activity`.
  pub(super) async fn finish_execution(
    engine: &EngineCtx<B>,
    session_pid: u32,
    budget: TimeoutBudget,
  ) {
    if !engine.cluster.signal_li.borrow().is_empty()
      && let Err(err) = pinned(|| engine.flush_cancel_signal_li(budget)).await
    {
      // The statement result is already decided; keep the backend idle while
      // surfacing the failure instead of swallowing it.
      log::warn!("cancel-signal flush failed while finishing execution: {err}");
    }
    engine.mark_session_rc(session_pid, "idle", None);
  }
}

/// Whether `haystack` contains `needle`, ignoring ASCII case, without copying.
pub(super) fn contains_ascii_ci(haystack: &[u8], needle: &[u8]) -> bool {
  !needle.is_empty()
    && haystack.len() >= needle.len()
    && haystack
      .windows(needle.len())
      .any(|window| window.eq_ignore_ascii_case(needle))
}
