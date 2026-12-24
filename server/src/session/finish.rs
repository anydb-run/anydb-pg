//! Session teardown and idle dehydration.

use super::{wire_mode::WireMode, *};
use crate::idle::PendingOverlay;

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Sends every notification queued for this session and reports whether any
  /// frame was written.
  pub(super) fn send_notification_li(&mut self) -> Result<bool> {
    let notification_li = self.session.take_notification_li();
    for item in &notification_li {
      encode::send_be(
        &mut self.conn,
        &BeMessage::NotificationResponse {
          process_id: item.process_id,
          channel: item.channel.as_str(),
          payload: item.payload.as_str(),
        },
      )?;
    }
    Ok(!notification_li.is_empty())
  }

  /// Dehydrates the session into an idle connection.
  pub(super) async fn finish_idle(mut self) -> Result<RunEnd> {
    if self.shutting_down.get() || self.driver_abort.is_aborted() {
      // A session that goes idle after shutdown started is closed with the
      // same `FATAL 57P01` the driver sends to every parked connection. The
      // normal close path then releases the lease and the cancel entry too,
      // instead of only dropping the registry entry.
      let pid = self.pid;
      let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
      let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
      let _ = self.conn.flush().await;
      self.cleanup_closed().await;
      return Ok(RunEnd::Closed { pid });
    }
    // A replication handler may still own temporary slots; releasing them here
    // keeps dehydration from silently dropping connection-scoped slots.
    let replication = self.repl.is_some();
    if let Some(mut repl) = self.repl.take() {
      repl.cleanup().await;
    }
    let Self {
      conn,
      auth,
      bypass_rls,
      session,
      pid,
      conn_epoch,
      proto_ver,
      cancel,
      timeout,
      guc,
      prep,
      deep_idle,
      registry,
      driver_abort,
      ..
    } = self;
    registry.remove(pid);
    let mut guc_delta = session.guc_delta();
    if !guc::defer_autoid_enabled(&guc) {
      guc::push_setting(&mut guc_delta, ON_CONFLICT_DEFER_AUTOID, GUC_OFF);
    }
    let admitted = session.admitted_at();
    drop(session);
    let secret = cancel.secret;
    let peer = conn.peer;
    let Ok(state) = conn.into_idle() else {
      return Ok(RunEnd::Closed { pid });
    };
    let IdleState { io, tls, .. } = state;
    let deep_delay_ms = u64::try_from(deep_idle.as_millis()).unwrap_or(u64::MAX);
    let guc = (!guc_delta.setting_li.is_empty()).then(|| Box::new(guc_delta));
    let prep = (!prep.is_empty()).then(|| Box::new(prep));
    let pending = (guc.is_some() || prep.is_some()).then(|| Box::new(PendingOverlay { guc, prep }));
    let idle_timeout_ms = timeout.effective.idle_session_ms;
    let tenant_id = Some(auth.tenant_id);
    let session = PgIdleSession {
      pid,
      conn_epoch,
      proto_ver,
      replication,
      secret,
      auth,
      bypass_rls,
      pending,
      peer,
      idle_timeout_ms,
      admitted,
    };
    let tls = match tls {
      IdleTls::Plain => SpiIdleTls::Plain,
      IdleTls::Ktls => SpiIdleTls::Ktls,
      IdleTls::UserTls(state) => SpiIdleTls::UserTls(state),
    };
    let deadline_ms = (idle_timeout_ms > 0)
      .then(|| {
        hio_exec::try_now_ms()
          .ok()
          .map(|now| DeadlineMs::new(now.saturating_add(idle_timeout_ms)))
      })
      .flatten();
    Ok(RunEnd::Idle(Box::new(SpiIdleParkReq {
      io: NetTcpStream::new(io),
      tls,
      abort: driver_abort,
      session,
      idle_timeout_ms,
      deep_delay_ms,
      tenant_id,
      deadline_ms,
    })))
  }

  /// Ends a closed session.
  pub(super) async fn finish_closed(mut self) -> Result<RunEnd> {
    self.cleanup_closed().await;
    Ok(RunEnd::Closed { pid: self.pid })
  }

  /// Releases every resource of a session that is ending for any reason.
  pub(super) async fn cleanup_closed(&mut self) {
    // A disconnect aborts in-flight work before the rollback can observe it,
    // matching the cancel plane so no executor call keeps running.
    self.registry.abort(self.pid);
    if self.mode.copy_in_extended().is_some() {
      let _ = self.session.copy_in_abort().await;
      self.mode = WireMode::Idle;
    }
    // A disconnected replication session must not leave its TEMPORARY slots
    // behind until the cluster-wide lease TTL expires.
    if let Some(mut repl) = self.repl.take() {
      repl.cleanup().await;
    }
    self.rollback().await;
    self.registry.remove(self.pid);
    let _ = self.conn.shutdown().await;
  }
}
