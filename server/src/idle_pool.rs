//! Shared group of parked-slot tables bound to one worker core.
//!
//! Sibling listeners of one worker core share one engine and one cancel
//! registry, so their cancel routing and activity views address the parked
//! slots of every listener in the group. Each slot carries its own cancel
//! facts; this group only fans an operation over the few listener handles and
//! wakes the matching core loops after an abort.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_net::IdleSlotHandle;
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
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
    for link in &state.link_li {
      if link.slots.abort_pid(pid) {
        if let Some(wake) = &link.wake {
          wake.wake();
        }
        return true;
      }
    }
    false
  }

  /// Marks every parked slot of the group aborted and wakes every core with aborted slots.
  pub fn abort_all(&self) -> usize {
    let state = self.0.borrow();
    let mut cnt = 0_usize;
    for link in &state.link_li {
      let aborted = link.slots.abort_all();
      if aborted > 0 {
        cnt += aborted;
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
    let tenant = (db_id.is_none() && before.is_none())
      .then(|| TenantId::new(org_id.get()))
      .flatten();
    self
      .0
      .borrow()
      .link_li
      .iter()
      .map(|link| match tenant {
        // Production listener links index parked slots by `TenantId`; synthetic
        // test links (`wake.is_none()`) insert sessions without an index entry.
        Some(tenant_id) if link.wake.is_some() => link.slots.count_tenant(tenant_id),
        _ => link
          .slots
          .count_where(|session| scope_matches(session, org_id, db_id, before)),
      })
      .sum()
  }

  /// Marks matching parked slots aborted and wakes only the cores with aborted slots.
  pub fn abort_scope(
    &self,
    org_id: OrgId,
    db_id: Option<DatabaseId>,
    before: Option<Tso>,
  ) -> usize {
    let tenant = (db_id.is_none() && before.is_none())
      .then(|| TenantId::new(org_id.get()))
      .flatten();
    let state = self.0.borrow();
    let mut cnt = 0_usize;
    for link in &state.link_li {
      let aborted = match tenant {
        Some(tenant_id) if link.wake.is_some() => link.slots.abort_tenant(tenant_id),
        _ => link
          .slots
          .abort_where(|session| scope_matches(session, org_id, db_id, before)),
      };
      if aborted > 0 {
        cnt += aborted;
        if let Some(wake) = &link.wake {
          wake.wake();
        }
      }
    }
    cnt
  }

  /// Visits every parked session across all registered listener tables.
  pub fn for_each(&self, mut f: impl FnMut(&PgIdleSession)) {
    for link in &self.0.borrow().link_li {
      link.slots.for_each_session(&mut f);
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
    const FALLBACK_PRINCIPAL: PrincipalId = match PrincipalId::new(1) {
      Some(id) => id,
      None => unreachable!(),
    };
    let auth = Rc::new(SessionIdentity {
      engine_id: EngineId::PG,
      tenant_id: TenantId::new(org_id.get()).unwrap_or(TenantId::ROOT),
      tenant_name: "org".into(),
      db_id: SpiDatabaseId::new(db_id.get()),
      db_name: "db".into(),
      principal_id: FALLBACK_PRINCIPAL,
      principal_name: "role".into(),
      is_superuser: false,
      is_system: false,
      can_replicate: false,
      require_tls: false,
      timeout_ceiling_ms: u64::MAX,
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

fn scope_matches(
  session: &PgIdleSession,
  org_id: OrgId,
  db_id: Option<DatabaseId>,
  before: Option<Tso>,
) -> bool {
  if session.auth.tenant_id.get() != org_id.get() {
    return false;
  }
  if db_id.is_some_and(|id| session.auth.db_id.get() != id.get()) {
    return false;
  }
  if before.is_some_and(|limit| session.admitted >= limit) {
    return false;
  }
  true
}
