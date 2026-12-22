//! Lazy per-database catalog loading and scope-local invalidation.
//!
//! A core never mirrors the whole cluster. The first statement of a session
//! loads exactly the `(org_id, db_id)` it names. A non-drop invalidation only
//! marks that scope stale and never empties the resident view, so an in-flight
//! statement keeps observing the previous snapshot until the next entry point
//! atomically replaces it. Caches of sibling orgs and databases are never
//! touched.

use std::result::Result as StdResult;

use anydb_trigger::TriggerSet;

use super::*;
use crate::{
  catalog_store::{LoadedSchema, LoadedTable},
  sql::{ddl::sweep_stale_temp_tables, dml_host::replay_hnsw_intent_li},
  tier2::{
    HnswEntrySnapshot, HnswGraphConn, PreparedTableTier2, RestoreHooks, view_trigger_rel_id,
  },
};

mod evict;
mod load;
mod refresh;

/// Maximum number of inactive drop tombstones kept per core.
const DB_TOMBSTONE_CAP: usize = 4_096;
/// One retained drop tombstone: scope key and its drop timestamp.
type DbTomb = ((OrgId, DatabaseId), Tso);

/// One changed sequence whose local windows must be dropped after a reload.
struct SequenceInvalidation {
  /// Schema holding the sequence.
  schema_id: SchemaId,
  /// Sequence name as registered in the directory.
  name: LocalHipStr<'static>,
  /// Distributed allocation key of the sequence.
  key: AutoIdKey,
  /// Storage table component when the sequence owns a serial column.
  table_key: Option<u64>,
}

/// Pending incremental refresh work drained from one database's invalidation state.
struct IncrementalPlan {
  start_inv_gen: u64,
  tables: Vec<(SchemaId, TableId)>,
  schemas: Vec<SchemaId>,
}

/// Result of attempting one incremental refresh batch.
enum IncrementalOutcome {
  /// All pending changes were applied in place.
  Applied,
  /// The batch needs a full database reload instead.
  NeedsFull,
}

/// Resident Tier-2 identifiers affected by one schema-scoped refresh.
struct SchemaTier2Old {
  view_trigger_li: Vec<u64>,
  policy_table_li: Vec<u64>,
  trigger_table_li: Vec<u64>,
}

/// Inputs of one schema Tier-2 apply pass.
struct SchemaTier2Ref<'a> {
  schema_name: &'a str,
  old: SchemaTier2Old,
}

/// Builds one KV-backed HNSW index from its persisted descriptor.
fn restore_hnsw_index<B: KvStore + Clone + 'static>(
  backend: B,
  snapshot: &HnswEntrySnapshot,
) -> StdResult<KvHnswIndex<HnswGraphConn<B>>, String> {
  let spec = KvHnsw {
    phys_table_id: snapshot.phys_table_id,
    index_id: IndexId::new(snapshot.index_id),
  };
  KvHnswIndex::new(HnswGraphConn::new(backend), spec, snapshot.metric, 4096)
    .map_err(|err| err.to_string())
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Monotonic invalidation epoch of one `(org_id, db_id)`.
  #[inline]
  pub fn db_epoch(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .inval
      .db_state
      .borrow()
      .get(&(org_id, db_id))
      .map_or(0, |state| state.epoch)
  }

  /// Monotonic invalidation generation of one `(org_id, db_id)`.
  ///
  /// Every non-drop invalidation bumps this counter. A loader captures it
  /// before reading storage and only marks the scope loaded when it is
  /// unchanged, so an invalidation arriving across the read survives.
  #[inline]
  pub fn db_inv_gen(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .inval
      .db_state
      .borrow()
      .get(&(org_id, db_id))
      .map_or(0, |state| state.inv_gen)
  }

  /// Registers an in-flight load of one scope and returns its generation.
  ///
  /// A cold scope has no `db_state` entry yet, so a concurrent full or org
  /// invalidation would miss it and leave the generation at zero. Registering
  /// the entry before the catalog read makes that invalidation bump this scope,
  /// so the finished snapshot is never published as current.
  #[inline]
  fn begin_db_load(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    let mut state = self.inval.db_state.borrow_mut();
    state.entry((org_id, db_id)).or_default().inv_gen
  }

  /// Whether one database is already resident in the org catalog.
  #[inline]
  pub fn db_loaded(&self, org_id: OrgId, db_id: DatabaseId) -> bool {
    self
      .inval
      .db_state
      .borrow()
      .get(&(org_id, db_id))
      .is_some_and(|state| state.loaded)
  }

  /// Advances one database epoch without touching any peer scope.
  ///
  /// `floor` carries the epoch persisted in the descriptors, so a cold core
  /// continues the surviving sequence after a restart or on a peer node that
  /// never observed the invalidations that advanced it.
  pub(crate) fn advance_db_epoch(&self, org_id: OrgId, db_id: DatabaseId, floor: u64) -> u64 {
    // The executor may have observed a higher persisted epoch while reading a
    // descriptor for a DDL, so its per-database value is part of the floor.
    let floor = floor.max(self.executor_epoch(org_id, db_id));
    let epoch = {
      let mut state = self.inval.db_state.borrow_mut();
      let entry = state.entry((org_id, db_id)).or_default();
      entry.epoch = entry.epoch.saturating_add(1).max(floor);
      entry.epoch
    };
    self.sync_executor_epoch(org_id, db_id, epoch);
    epoch
  }

  /// Catalog epoch the shared DDL executor has observed for one database.
  #[inline]
  fn executor_epoch(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .catalog
      .ddl_exec
      .borrow()
      .as_ref()
      .map_or(0, |executor| executor.observed_catalog_epoch(org_id, db_id))
  }

  /// Raises the shared DDL executor to the current database epoch.
  ///
  /// The executor keeps one epoch per database for every descriptor it
  /// publishes. Without this hand-off a core that advanced its epoch through
  /// a restart load or a peer invalidation would still stamp older epochs on
  /// later rewrites and regress the persisted sequence.
  fn sync_executor_epoch(&self, org_id: OrgId, db_id: DatabaseId, epoch: u64) {
    if let Some(executor) = self.catalog.ddl_exec.borrow().as_ref() {
      executor.observe_catalog_epoch(org_id, db_id, epoch);
    }
  }

  /// Publishes one scoped local DDL invalidation to the other worker cores.
  ///
  /// The local core already mutated its own view, so this only advances the
  /// local epoch and forwards the targeted message. It never evicts local state
  /// and never emits [`CatalogInvalidation::All`] on the success path.
  pub fn bump_catalog_epoch(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: Option<TableId>,
  ) -> u64 {
    let msg = match table_id.and_then(|table_id| {
      self
        .catalog
        .dir
        .borrow()
        .table_by_id(org_id, db_id, table_id)
        .map(|table| (table.meta.schema_id, table_id))
    }) {
      Some((schema_id, table_id)) => CatalogInvalidation::Table {
        org_id: org_id.get(),
        db_id: db_id.get(),
        schema_id: schema_id.get(),
        table_id: table_id.get(),
        new_epoch: 0,
      },
      None => CatalogInvalidation::database(org_id.get(), db_id.get()),
    };
    let next = self.advance_db_epoch(org_id, db_id, 0);
    // The issuing core must apply its own invalidation as well: a retry that
    // still holds the short-lived lease proof must not pass the fence locally.
    self.observe_schema_invalidation(msg);
    self.forward_invalidation(msg);
    next
  }

  /// Forwards one local invalidation to the Infra core without ever dropping it.
  ///
  /// A full ring would silently lose a targeted message and leave a sibling
  /// worker core serving a stale descriptor. The overflow flag instead makes
  /// the next send emit a full invalidation first, which covers every targeted
  /// message that could not be queued.
  pub(crate) fn forward_invalidation(&self, msg: CatalogInvalidation) {
    let tx_ref = self.inval.inv_tx.borrow();
    let Some(tx) = tx_ref.as_ref() else {
      return;
    };
    if self.inval.inv_overflow.replace(false)
      && tx
        .try_send(CatalogInvalidation::All {
          new_epoch: self.applied_control_ts(),
        })
        .is_err()
    {
      self.inval.inv_overflow.set(true);
    }
    if tx.try_send(msg).is_err() {
      self.inval.inv_overflow.set(true);
    }
  }

  /// Records the storage TSO proving `(org_id, db_id)` exists.
  pub(crate) fn record_db_created(&self, org_id: OrgId, db_id: DatabaseId, create_ts: Tso) {
    let mut state = self.inval.db_state.borrow_mut();
    let entry = state.entry((org_id, db_id)).or_default();
    entry.exist_ts = entry.exist_ts.max(create_ts);
  }

  /// Whether a `DatabaseDropped` invalidation at `drop_ts` is causally older
  /// than a recreation already observed in storage.
  pub(crate) fn is_stale_db_drop(&self, org_id: OrgId, db_id: DatabaseId, drop_ts: Tso) -> bool {
    drop_ts != Tso::ZERO
      && self
        .inval
        .db_state
        .borrow()
        .get(&(org_id, db_id))
        .is_some_and(|state| state.exist_ts >= drop_ts || state.dropped_ts > drop_ts)
  }
}
