//! Engine-scoped accessors for cached `_sys` PG role snapshots.

use std::rc::Rc;

use anydb_base::{OrgId, RoleId};
use anydb_kv_spi::KvStore;

use super::snapshot::OrgSnapshot;
use crate::engine::{EngineCtx, org_cache::SysObserved};

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Returns the cached scoped snapshot of one PG role when still fresh.
  pub(crate) fn cached_pg_role_snapshot(
    &self,
    org_id: OrgId,
    role_id: RoleId,
  ) -> Option<Rc<OrgSnapshot>> {
    self
      .inval
      .org_cache
      .borrow()
      .get_pg_role_snapshot(org_id, role_id)
  }

  /// Stores one scoped role snapshot fenced by its pre-load observation.
  pub(super) fn store_pg_role_snapshot(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    snapshot: Rc<OrgSnapshot>,
    observed: SysObserved,
  ) -> bool {
    self
      .inval
      .org_cache
      .borrow_mut()
      .insert_pg_role_snapshot_if_fresh(org_id, role_id, snapshot, observed)
  }

  /// Drops every cached scoped role snapshot belonging to `org_id` on this engine.
  pub(crate) fn clear_role_snapshot_cache_org(&self, org_id: OrgId) {
    self
      .inval
      .org_cache
      .borrow_mut()
      .evict_pg_role_snapshots_org(org_id);
  }
}
