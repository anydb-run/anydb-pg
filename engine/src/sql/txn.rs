//! Transaction lifecycle, savepoints and routine staging.

use anydb_catalog::CancelReason;
use anydb_fts::TiKvGinStore;
use anydb_kv::KvClient;

use super::{prelude::*, *};

mod commit;
mod control;
use crate::tier2::{DeferredFireReq, SetConstraintsReq, parse_set_constraints_sql};

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn release_xact_advisory(&self) {
    if let Err(err) = self
      .engine
      .cluster
      .advisory
      .release_transaction(
        self.identity.auth.org_id.get(),
        self.identity.auth.db_id.get(),
        self.advisory_session(),
        TimeoutBudget::empty(),
      )
      .await
    {
      // Teardown must still wake local waiters; the durable rows are reaped by
      // the advisory sweep when the release cannot reach storage.
      log::warn!("transaction advisory release failed: {err}");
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

  /// SQL text of one portal, used for the `pg_stat_activity` query column.
  pub(super) fn portal_sql_text(&self, portal: &str) -> Rc<str> {
    self
      .plan
      .portal
      .get(portal)
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
      .map_or_else(|| Rc::from(""), |prepared| Rc::clone(&prepared.trimmed_sql))
  }

  /// Whether one portal reads cluster state that the cached view must refresh.
  pub(super) fn portal_needs_cluster_view(&self, portal: &str) -> bool {
    self
      .plan
      .portal
      .get(portal)
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
      .is_some_and(|prepared| prepared.needs_cluster_view)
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
  /// `pg_stat_activity`, advisory renewal and cancel delivery observe the same
  /// state transitions.
  pub(super) async fn begin_execution(
    &mut self,
    session_pid: u32,
    sql: &str,
    needs_cluster_view: bool,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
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
    if let Some(user_id) = self.identity.login_auth.user_id {
      let org_id = self.identity.login_auth.org_id;
      let snapshot = self
        .engine
        .org_snapshot(org_id, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let disabled = snapshot
        .user(user_id)
        .is_some_and(|user| user.org_id == org_id && user.disabled);
      if disabled {
        let _ = self
          .engine
          .cancel_backend_with(session_pid, CancelReason::Terminate);
        return Err(self.remote_cancel_diag());
      }
    }
    if budget.effective_deadline().is_some()
      && let Some(kind) = budget.expired_kind(Instant::now())
    {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    self.engine.mark_session(session_pid, "active", sql);
    if let Some(application_name) = self.guc.map.get("application_name") {
      self
        .engine
        .set_session_application(session_pid, application_name);
    }
    if needs_cluster_view {
      self
        .engine
        .refresh_cluster_view(budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    if self.engine.cluster.advisory.held_cnt() > 0 {
      self
        .engine
        .cluster
        .advisory
        .renew_all(budget)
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
      && let Err(err) = engine.flush_cancel_signal_li(budget).await
    {
      // The statement result is already decided; keep the backend idle while
      // surfacing the failure instead of swallowing it.
      log::warn!("cancel-signal flush failed while finishing execution: {err}");
    }
    engine.mark_session(session_pid, "idle", "");
  }
}

/// Whether `haystack` contains `needle`, ignoring ASCII case, without copying.
fn contains_ascii_ci(haystack: &[u8], needle: &[u8]) -> bool {
  !needle.is_empty()
    && haystack.len() >= needle.len()
    && haystack
      .windows(needle.len())
      .any(|window| window.eq_ignore_ascii_case(needle))
}
