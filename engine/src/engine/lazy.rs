//! Lazy per-database catalog loading and scope-local invalidation.
//!
//! A core never mirrors the whole cluster. The first statement of a session
//! loads exactly the `(org_id, db_id)` it names. A non-drop invalidation only
//! marks that scope stale and never empties the resident view, so an in-flight
//! statement keeps observing the previous snapshot until the next entry point
//! atomically replaces it. Caches of sibling orgs and databases are never
//! touched.

use core::mem::take;
use std::result::Result as StdResult;

use anydb_trigger::TriggerSet;

use super::*;
use crate::{
  catalog_store::{LoadedSchema, LoadedTable},
  sql::{ddl::sweep_stale_temp_tables, dml_host::replay_hnsw_intent_li},
  tier2::{HnswEntrySnapshot, HnswUsageKv, PreparedTableTier2, RestoreHooks, view_trigger_rel_id},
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
  database: bool,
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
fn restore_hnsw_index<B: KvClient>(
  backend: B,
  snapshot: &HnswEntrySnapshot,
) -> StdResult<KvHnswIndex<HnswUsageKv<B>>, String> {
  let spec = KvHnsw {
    phys_table_id: snapshot.phys_table_id,
    index_id: IndexId::new(snapshot.index_id),
    scope_id: snapshot.scope_id,
  };
  KvHnswIndex::new(HnswUsageKv::new(backend), spec, snapshot.metric, 4096)
    .map_err(|err| err.to_string())
}

impl<B: KvClient> EngineCtx<B> {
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
    let msg = match table_id {
      Some(table_id) => CatalogInvalidation::Table {
        org_id: org_id.get(),
        db_id: db_id.get(),
        schema_id: 0,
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
          new_epoch: self.applied_schema_epoch(),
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
        .is_some_and(|state| state.exist_ts >= drop_ts)
  }
}
#[cfg(test)]
mod tests {
  use std::{error, rc::Rc};

  use anydb_base::{
    ColId, KeyspaceId, RoleId, SchemaId, SqlType, TableId, TierPolicy, TimeoutBudget,
    TimeoutCeiling, Tso,
  };
  use anydb_catalog::{
    ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableExtList, TableMeta, obj_key,
  };
  use anydb_cdc::InvalidationKey;
  use anydb_kv::KeyspaceCodec;
  use anydb_kv_mock::{MockCluster, MockTiKvClient};
  use anydb_runtime::AnyDbConfig;
  use hio::MockRuntime;

  use crate::{EngineCtx, RuntimeInvalidation};

  #[test]
  fn incremental_table_refresh_updates_counters_without_full_reload()
  -> Result<(), Box<dyn error::Error>> {
    let rt = MockRuntime::new()?;
    rt.block_on(Box::pin(async {
      let cluster = MockCluster::new();
      let cfg = AnyDbConfig::default();
      let codec = cluster.add_keyspace(&cfg.keyspace);
      let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
      let keyspace = KeyspaceCodec::new(id, &codec.name);
      let engine = Rc::new(EngineCtx::from_backend(
        MockTiKvClient::new(cluster, keyspace),
        &cfg,
      )?);
      let (org, db, _) = engine
        .seed("lazy_t", "lazy_db", "admin", TimeoutCeiling::default())
        .await?;
      let schema_id = SchemaId::new(1);
      let table_id = TableId::new(5_001);
      let mut meta = TableMeta {
        org_id: org.org_id,
        db_id: db.db_id,
        schema_id,
        table_id,
        name: "t_inc".into(),
        pg_oid: FIRST_USER_OID + 5_001,
        phys_table_id: 10_001,
        scope_id: None,
        temporary: false,
        unlogged: false,
        replica_identity: ReplicaIdentity::Default,
        replica_identity_index_id: None,
        relallfrozen: 0,
        table_version: 1,
        identity_col: Some(ColId::new(1)),
        column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
        constraint_li: Vec::new(),
        foreign_key_li: Vec::new(),
        index_li: Vec::new(),
        tier_policy: TierPolicy::HOT_ONLY,
        rls: false,
        force_rls: false,
        owner: RoleId::new(1),
      };
      engine
        .catalog
        .kv
        .put_raw_li(
          &[(
            obj_key(
              org.org_id.get(),
              db.db_id.get(),
              schema_id.get(),
              table_id.get(),
            ),
            meta.encode_with_ext(1, &TableExtList::default())?,
          )],
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(
        engine
          .ensure_db_loaded(org.org_id, db.db_id, TimeoutBudget::empty())
          .await?
      );
      let (full_before, table_before, inc_before) = {
        let dir = engine.catalog.dir.borrow();
        (
          dir.full_load_cnt(),
          dir.table_refresh_cnt(),
          dir.incremental_refresh_cnt(),
        )
      };
      assert_eq!(full_before, 1);

      meta.table_version = 2;
      engine
        .catalog
        .kv
        .put_raw_li(
          &[(
            obj_key(
              org.org_id.get(),
              db.db_id.get(),
              schema_id.get(),
              table_id.get(),
            ),
            meta.encode_with_ext(2, &TableExtList::default())?,
          )],
          TimeoutBudget::empty(),
        )
        .await?;
      let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::Table {
          org_id: org.org_id,
          db_id: db.db_id,
          schema_id,
          table_id,
          new_epoch: 2,
        },
        Tso::new(100),
      ));
      assert!(
        engine
          .ensure_db_loaded(org.org_id, db.db_id, TimeoutBudget::empty())
          .await?
      );
      let dir = engine.catalog.dir.borrow();
      assert_eq!(dir.full_load_cnt(), full_before);
      assert_eq!(dir.table_refresh_cnt(), table_before + 1);
      assert_eq!(dir.incremental_refresh_cnt(), inc_before + 1);
      assert_eq!(dir.schema_refresh_cnt(), 0);
      assert_eq!(dir.database_refresh_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    Ok(())
  }
}
