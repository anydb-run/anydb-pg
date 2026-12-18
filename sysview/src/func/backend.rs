//! Backend cancel and terminate signaling.

use super::*;

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Validates one backend signal against cluster evidence and delegates it.
  pub(super) fn backend_signal(&self, function: &str, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let pid = self.int_arg(arg_li, 0, function)?;
    if let Some(timeout) = arg_li.get(1) {
      let raw = datum::as_i64(timeout).ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "timeout is not an integer",
      })?;
      if raw < 0 {
        return Err(Error::InvalidArgument {
          function: String::from(function),
          reason: "timeout must not be negative",
        });
      }
    }
    let Ok(pid) = i32::try_from(pid) else {
      return Ok(OwnedDatum::Bool(false));
    };
    if pid <= 0 {
      return Ok(OwnedDatum::Bool(false));
    }
    let kind = if function == "pg_terminate_backend" {
      BackendSignalKind::Terminate
    } else {
      BackendSignalKind::Cancel
    };
    let activity_li = self.source.activity_li();
    if let Some(target) = activity_li.iter().find(|item| item.pid == pid) {
      if !self.signal_allowed(target) {
        return Ok(OwnedDatum::Bool(false));
      }
      let request = BackendSignal {
        org_id: target.org_id,
        db_id: target.db_id,
        pid,
        kind,
      };
      return Ok(OwnedDatum::Bool(self.source.signal_backend(request)));
    }
    if pid != self.ctx.backend_pid {
      return Ok(OwnedDatum::Bool(false));
    }
    // A self-signal still goes through the cluster hook so a wired source can
    // observe the request. Only an offline catalog may answer it locally.
    let request = BackendSignal {
      org_id: self.ctx.session.org_id,
      db_id: self.ctx.session.db_id,
      pid,
      kind,
    };
    if self.source.signal_backend(request) {
      return Ok(OwnedDatum::Bool(true));
    }
    Ok(OwnedDatum::Bool(activity_li.is_empty()))
  }

  /// Whether the session may signal one backend of the cluster evidence.
  fn signal_allowed(&self, target: &ActivityMeta) -> bool {
    if self.ctx.session.is_superuser {
      return true;
    }
    if !self.ctx.session.admits(target.org_id, target.db_id) {
      return false;
    }
    target.usename == self.ctx.session.user_name
      || u32::try_from(self.ctx.session.role_id.get()).ok() == Some(target.usesysid)
  }
}
