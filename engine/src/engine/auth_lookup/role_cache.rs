//! Per-core bounded cache of scoped `_sys` PG role snapshots.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{OrgId, RoleId};
use ihash::HashMap;

use super::snapshot::OrgSnapshot;
use crate::engine::EngineCtx;
use anydb_kv::KvClient;

/// Maximum scoped role snapshots kept by the per-core lookup cache.
const ROLE_SNAPSHOT_CACHE_CAP: usize = 256;

/// Key of one cached scoped role snapshot.
pub(super) type RoleSnapshotKey = ([u8; 16], OrgId, RoleId);

/// One cached scoped role snapshot fenced by its `_sys` observation.
struct RoleSnapshotEntry {
  clear_gen: u64,
  org_gen: u64,
  snapshot: Rc<OrgSnapshot>,
}

thread_local! {
  /// Scoped role snapshots shared by every warm login on this worker core.
  static ROLE_SNAPSHOT_CACHE: RefCell<HashMap<RoleSnapshotKey, RoleSnapshotEntry>> =
    RefCell::new(HashMap::default());
}

impl<B: KvClient> EngineCtx<B> {
  /// Returns the cached scoped snapshot of one PG role when still fresh.
  pub(super) fn cached_pg_role_snapshot(
    &self,
    key: RoleSnapshotKey,
    org_id: OrgId,
  ) -> Option<Rc<OrgSnapshot>> {
    let observed = self.inval.org_cache.borrow().observe_sys(org_id);
    ROLE_SNAPSHOT_CACHE.with(|cell| {
      let cache = cell.borrow();
      let entry = cache.get(&key)?;
      (entry.clear_gen == observed.clear_gen && entry.org_gen == observed.org_gen)
        .then(|| Rc::clone(&entry.snapshot))
    })
  }

  /// Stores one scoped role snapshot fenced by its pre-load observation.
  pub(super) fn store_pg_role_snapshot(
    &self,
    key: RoleSnapshotKey,
    clear_gen: u64,
    org_gen: u64,
    snapshot: Rc<OrgSnapshot>,
  ) {
    ROLE_SNAPSHOT_CACHE.with(|cell| {
      let mut cache = cell.borrow_mut();
      if cache.len() >= ROLE_SNAPSHOT_CACHE_CAP
        && !cache.contains_key(&key)
        && let Some(oldest) = cache.keys().next().copied()
      {
        cache.remove(&oldest);
      }
      cache.insert(
        key,
        RoleSnapshotEntry {
          clear_gen,
          org_gen,
          snapshot,
        },
      );
    });
  }

  /// Drops every cached scoped role snapshot belonging to `org_id` on this engine.
  pub(crate) fn clear_role_snapshot_cache_org(&self, org_id: OrgId) {
    let owner = self.cluster.advisory.owner_id().get();
    ROLE_SNAPSHOT_CACHE.with(|cell| {
      cell
        .borrow_mut()
        .retain(|&(entry_owner, entry_org, _), _| !(entry_owner == owner && entry_org == org_id));
    });
  }
}
