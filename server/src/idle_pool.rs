//! Shared group of parked-slot tables bound to one worker core.
//!
//! Sibling listeners of one worker core share one engine and one cancel
//! registry, so their cancel routing and activity views address the parked
//! slots of every listener in the group. Each slot carries its own cancel
//! facts; this group only fans an operation over the few listener handles and
//! wakes the matching core loops after an abort.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, RoleScope, TimeoutCeiling, Tso};
use anydb_engine_spi::{IdleSlotMeta, SessionIdentity};
use anydb_net::IdleSlotHandle;
use hio_conn::IdleSweepWaker;
use hio_sync::AbortSource;

use crate::{cancel::CancelSecret, idle::PgIdleSession};

/// One listener's slot table paired with its core sweep waker.
struct PoolLink {
  /// Shared parked-slot table of the listener.
  slots: IdleSlotHandle<PgIdleSession>,
  /// Sweep waker of the owning core, absent for a table-level test link.
  wake: Option<IdleSweepWaker>,
}

/// Shared parked-slot group of one worker core.
#[derive(Clone, Default)]
pub struct IdlePoolGroup(Rc<RefCell<GroupState>>);

#[derive(Default)]
struct GroupState {
  /// Listener tables in registration order.
  link_li: Vec<PoolLink>,
}

impl IdlePoolGroup {
  /// Registers one listener's slot table and its immediate-sweep waker.
  pub fn attach(&self, slots: IdleSlotHandle<PgIdleSession>, wake: IdleSweepWaker) {
    self.0.borrow_mut().link_li.push(PoolLink {
      slots,
      wake: Some(wake),
    });
  }

  /// Whether any parked slot of the group owns `pid`.
  pub fn contains_pid(&self, pid: u32) -> bool {
    self
      .0
      .borrow()
      .link_li
      .iter()
      .any(|link| link.slots.contains_pid(pid))
  }

  /// Verifies one cancel secret against the parked slot of `pid`.
  pub fn verify_cancel(&self, pid: u32, secret: &[u8]) -> bool {
    self
      .0
      .borrow()
      .link_li
      .iter()
      .any(|link| link.slots.verify_cancel(pid, secret))
  }

  /// Marks the parked slot of `pid` aborted and wakes its owning core.
  pub fn abort_pid(&self, pid: u32) -> bool {
    let state = self.0.borrow();
    let mut hit = false;
    for link in &state.link_li {
      if link.slots.abort_pid(pid) {
        hit = true;
        break;
      }
    }
    if hit {
      for link in &state.link_li {
        if let Some(wake) = &link.wake {
          wake.wake();
        }
      }
    }
    hit
  }

  /// Marks every parked slot of the group aborted and wakes every core.
  pub fn abort_all(&self) -> usize {
    let state = self.0.borrow();
    let mut cnt = 0_usize;
    for link in &state.link_li {
      cnt += link.slots.abort_all();
    }
    if cnt > 0 {
      for link in &state.link_li {
        if let Some(wake) = &link.wake {
          wake.wake();
        }
      }
    }
    cnt
  }

  /// Counts parked slots matching the optional scope filters.
  pub fn count_scope(
    &self,
    org_id: OrgId,
    db_id: Option<DatabaseId>,
    before: Option<Tso>,
  ) -> usize {
    self
      .0
      .borrow()
      .link_li
      .iter()
      .map(|link| link.slots.count_scope(org_id, db_id, before))
      .sum()
  }

  /// Marks matching parked slots aborted and wakes every core.
  pub fn abort_scope(
    &self,
    org_id: OrgId,
    db_id: Option<DatabaseId>,
    before: Option<Tso>,
  ) -> usize {
    let state = self.0.borrow();
    let mut cnt = 0_usize;
    for link in &state.link_li {
      cnt += link.slots.abort_scope(org_id, db_id, before);
    }
    if cnt > 0 {
      for link in &state.link_li {
        if let Some(wake) = &link.wake {
          wake.wake();
        }
      }
    }
    cnt
  }

  /// Appends the cancel-facing metadata of every parked slot.
  pub fn meta_li(&self, out: &mut Vec<IdleSlotMeta>) {
    for link in &self.0.borrow().link_li {
      link.slots.meta_li(out);
    }
  }

  /// Inserts one synthetic parked slot into a table-level test handle.
  #[doc(hidden)]
  pub fn test_insert(
    &self,
    pid: u32,
    org_id: OrgId,
    db_id: DatabaseId,
    admitted: Tso,
    secret: CancelSecret,
  ) {
    let mut state = self.0.borrow_mut();
    let idx = match state.link_li.iter().position(|link| link.wake.is_none()) {
      Some(idx) => idx,
      None => {
        state.link_li.push(PoolLink {
          slots: IdleSlotHandle::new_test(),
          wake: None,
        });
        state.link_li.len() - 1
      }
    };
    let auth = Rc::new(SessionIdentity {
      user_id: None,
      engine: EngineKind::Pg,
      org_id,
      org_name: "org".into(),
      db_id,
      db_name: "db".into(),
      role_id: RoleId::new(1),
      role_name: "role".into(),
      scope: RoleScope::DatabaseScoped,
      is_superuser: false,
      can_replicate: false,
      require_tls: false,
      org_ceiling: TimeoutCeiling::default(),
      db_ceiling: TimeoutCeiling::default(),
      role_ceiling: TimeoutCeiling::default(),
    });
    let session = PgIdleSession {
      pid,
      conn_epoch: 0,
      proto_ver: anydb_pg_proto::PROTOCOL_VERSION_3 as u32,
      replication: false,
      secret,
      auth,
      bypass_rls: false,
      pending: None,
      peer: None,
      idle_timeout_ms: 0,
      admitted,
    };
    let token = AbortSource::new().token();
    state.link_li[idx]
      .slots
      .test_insert(u64::from(pid), session, token);
  }

  /// Removes one synthetic parked slot from a table-level test handle.
  #[doc(hidden)]
  pub fn test_remove_pid(&self, pid: u32) -> bool {
    self
      .0
      .borrow()
      .link_li
      .iter()
      .any(|link| link.slots.test_remove_pid(pid))
  }

  /// Reports whether the synthetic parked slot of `pid` was aborted.
  #[doc(hidden)]
  pub fn test_is_aborted(&self, pid: u32) -> bool {
    self
      .0
      .borrow()
      .link_li
      .iter()
      .any(|link| link.slots.test_is_aborted(pid))
  }
}
