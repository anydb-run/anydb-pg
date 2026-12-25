//! Per-core application of committed cross-core metadata invalidations.
//!
//! One compact [`InvalidationKey`] arrives from the ordered CDC watcher on every
//! worker core. The same payload drives the catalog cache, the org snapshot
//! planes, the auto-increment windows and the declarative partition directory,
//! so a committed object or control-plane change never leaves one of those
//! caches serving a stale descriptor.

use anydb_autoid::{AutoIdKey, AutoIdSlot};
use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso, UserId};
use anydb_catalog::{AUTOID_KIND_TXID, CatalogInvalidation, TableLockScope};
use anydb_cdc::{CdcChange, InvalidationKey, WatchEvent, WatchPayload};
use anydb_rel_sys::PrincipalRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelKey, RelRow, SpiRowCodec, StaticTable};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, RowCodec, RowScratch};
use ihash::HashMap;

use super::{DEFAULT_SCHEMA_ID, EngineCtx};

/// One user whose primary row changed in the ordered org CDC stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UserRevoke {
  /// Org owning the user record.
  pub org_id: OrgId,
  /// User whose primary row was created, updated or deleted.
  pub user_id: UserId,
}

fn decode_principal_revokes(raw: &[u8]) -> bool {
  let mut scratch = RowScratch::new();
  match SpiRowCodec.decode_row(PrincipalRow::SCHEMA.col_li, raw, &[], &mut scratch) {
    Ok(decoded) => match PrincipalRow::decode(&decoded) {
      Ok(row) => row.disabled || row.frozen,
      Err(err) => {
        log::warn!("anydb: corrupt principal CDC payload, revoking fail-closed: {err}");
        true
      }
    },
    Err(err) => {
      log::warn!("anydb: unreadable principal CDC row, revoking fail-closed: {err}");
      true
    }
  }
}

#[must_use]
pub(crate) fn user_revoke_li(change_li: &[CdcChange]) -> Vec<(UserRevoke, Tso)> {
  let mut out: Vec<(UserRevoke, Tso)> = Vec::new();
  let mut seen_idx: HashMap<UserRevoke, usize> = HashMap::default();
  for change in change_li {
    if let Some((org_id, user_id)) = RuntimeInvalidation::parse_principal_row_key(&change.key) {
      let revokes = match change.value() {
        None => true,
        Some(raw) => decode_principal_revokes(raw),
      };
      if !revokes {
        continue;
      }
      let revoke = UserRevoke { org_id, user_id };
      if let Some(&idx) = seen_idx.get(&revoke) {
        out[idx].1 = out[idx].1.max(change.commit_ts);
      } else {
        seen_idx.insert(revoke, out.len());
        out.push((revoke, change.commit_ts));
      }
    }
  }
  out
}

/// One committed change applied to every per-core metadata cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeInvalidation {
  /// Compact invalidation projected from the committed row.
  pub key: InvalidationKey,
  /// Safe watermark of the publishing batch.
  pub commit_ts: Tso,
  /// Catalog epoch carried by a full invalidation; a table key carries its own.
  pub new_epoch: u64,
  /// User primary row change that must terminate that user's live sessions.
  pub user_revoke: Option<UserRevoke>,
}

pub(crate) type ColocatedRowKey<'a> = (OrgId, TableId, &'a [u8]);

impl RuntimeInvalidation {
  /// Parses `(org_id, table_id, handle)` from a colocated control-plane row key.
  pub(crate) fn parse_colocated_row_key(key: &[u8]) -> Option<ColocatedRowKey<'_>> {
    if key.len() < 19 || key[0] != b's' || key[1] != 8 || key[18] != b'r' {
      return None;
    }
    let tenant_raw: [u8; 8] = key.get(2..10)?.try_into().ok()?;
    let table_raw: [u8; 8] = key.get(10..18)?.try_into().ok()?;
    Some((
      OrgId::new(u64::from_be_bytes(tenant_raw)),
      TableId::new(u64::from_be_bytes(table_raw)),
      &key[19..],
    ))
  }

  /// Parses `(org_id, user_id)` from a `principal` primary row key via `RelKey::decode`.
  pub(crate) fn parse_principal_row_key(key: &[u8]) -> Option<(OrgId, UserId)> {
    let (org_id, table_id, handle) = Self::parse_colocated_row_key(key)?;
    if table_id.get() != sys_table_id::PRINCIPAL.get() {
      return None;
    }
    let pk = <PrincipalRow as RelRow>::Key::decode(handle).ok()?;
    Some((org_id, UserId::new(pk.principal_id)))
  }

  /// Builds one invalidation from a compact key and its safe watermark.
  #[inline]
  pub const fn from_key(key: InvalidationKey, commit_ts: Tso) -> Self {
    let new_epoch = match key {
      InvalidationKey::Table { new_epoch, .. } => new_epoch,
      _ => 0,
    };
    Self {
      key,
      commit_ts,
      new_epoch,
      user_revoke: None,
    }
  }

  /// Builds one invalidation that also terminates a user's live sessions.
  #[inline]
  pub const fn for_user_revoke(revoke: UserRevoke, commit_ts: Tso) -> Self {
    Self {
      key: InvalidationKey::Org {
        org_id: revoke.org_id,
      },
      commit_ts,
      new_epoch: 0,
      user_revoke: Some(revoke),
    }
  }

  /// Compact invalidation carried by this message.
  #[inline]
  pub const fn key(self) -> InvalidationKey {
    self.key
  }

  /// Compact invalidation key exposed through the watch-event accessor shape.
  #[inline]
  pub const fn invalidation(&self) -> Option<InvalidationKey> {
    Some(self.key)
  }
}

impl From<CatalogInvalidation> for RuntimeInvalidation {
  fn from(msg: CatalogInvalidation) -> Self {
    match msg {
      CatalogInvalidation::All { new_epoch } => Self {
        key: InvalidationKey::All,
        commit_ts: Tso::ZERO,
        new_epoch,
        user_revoke: None,
      },
      CatalogInvalidation::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => Self {
        key: InvalidationKey::Table {
          org_id: OrgId::new(org_id),
          db_id: DatabaseId::new(db_id),
          schema_id: SchemaId::new(schema_id),
          table_id: TableId::new(table_id),
          new_epoch,
        },
        commit_ts: Tso::ZERO,
        new_epoch,
        user_revoke: None,
      },
      CatalogInvalidation::Schema {
        org_id,
        db_id,
        schema_id,
      } => Self {
        key: InvalidationKey::Schema {
          org_id: OrgId::new(org_id),
          db_id: DatabaseId::new(db_id),
          schema_id: SchemaId::new(schema_id),
        },
        commit_ts: Tso::ZERO,
        new_epoch: 0,
        user_revoke: None,
      },
      CatalogInvalidation::Database { org_id, db_id } => Self {
        key: InvalidationKey::Database {
          org_id: OrgId::new(org_id),
          db_id: DatabaseId::new(db_id),
        },
        commit_ts: Tso::ZERO,
        new_epoch: 0,
        user_revoke: None,
      },
      CatalogInvalidation::Org { org_id } => Self {
        key: InvalidationKey::Org {
          org_id: OrgId::new(org_id),
        },
        commit_ts: Tso::ZERO,
        new_epoch: 0,
        user_revoke: None,
      },
    }
  }
}

impl From<WatchEvent> for RuntimeInvalidation {
  fn from(event: WatchEvent) -> Self {
    match event.payload {
      WatchPayload::Invalidation(key) => Self::from_key(key, event.resolved_ts),
      // A key-scoped watcher cannot address one cache entry, so the only sound
      // response is a full invalidation.
      WatchPayload::Key(_) => Self::from_key(InvalidationKey::All, event.resolved_ts),
    }
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Applies one committed invalidation without echoing it back onto `inv_tx`.
  ///
  /// Returns the epoch of the targeted database, or zero for a full wipe.
  #[inline]
  pub fn apply_invalidation(&self, msg: impl Into<RuntimeInvalidation>) -> u64 {
    self.apply_runtime_invalidation(msg.into())
  }

  /// Applies the user primary row changes of one committed CDC batch locally.
  ///
  /// Returns deduplicated user revocations so a multi-core launcher can
  /// forward the same targeted termination to every SQL worker core.
  pub(crate) fn apply_user_change_li(&self, change_li: &[CdcChange]) -> Vec<(UserRevoke, Tso)> {
    let revoke_li = user_revoke_li(change_li);
    for &(revoke, _) in &revoke_li {
      self.revoke_user_sessions(revoke.org_id, revoke.user_id);
    }
    revoke_li
  }

  /// Applies one CDC invalidation carrying its committed auto-id watermark.
  ///
  /// For `SYS_AUTOID`, monotonic batch commits at or above the local window
  /// ceiling keep the core's disjoint cached range intact across self-echo.
  pub(crate) fn apply_cdc_invalidation(&self, key: InvalidationKey, commit_ts: Tso) {
    if let InvalidationKey::AutoId {
      org_id,
      db_id,
      kind,
      object_id,
      sub_id,
      watermark,
    } = key
    {
      if sub_id & AutoIdSlot::RESET_MARKER_BIT != 0 {
        let auto_key = AutoIdKey::from_raw(
          org_id.get(),
          db_id.get(),
          kind,
          object_id,
          sub_id & !AutoIdSlot::RESET_MARKER_BIT,
        );
        self.invalidate_auto_id_seq(auto_key);
        self.note_control_ts(commit_ts);
        return;
      }
      if kind == AUTOID_KIND_TXID {
        self.note_control_ts(commit_ts);
        return;
      }
      if let Some(watermark) = watermark {
        let auto_key = AutoIdKey::from_raw(org_id.get(), db_id.get(), kind, object_id, sub_id);
        self.invalidate_auto_id_seq_if_below(auto_key, watermark, commit_ts);
        self.note_control_ts(commit_ts);
        return;
      }
    }
    self.apply_runtime_invalidation(RuntimeInvalidation::from_key(key, commit_ts));
  }

  /// Applies every cache handler selected by one compact invalidation key.
  ///
  /// Every arm addresses exactly the scope it names; a database or table event
  /// never advances a peer database epoch and never touches a sibling org.
  pub fn apply_runtime_invalidation(&self, msg: RuntimeInvalidation) -> u64 {
    let ts = msg.commit_ts;
    if let Some(revoke) = msg.user_revoke {
      self.revoke_user_sessions(revoke.org_id, revoke.user_id);
    }
    let next = match msg.key {
      InvalidationKey::All => {
        let db_li: Vec<(OrgId, DatabaseId)> =
          self.inval.db_state.borrow().keys().copied().collect();
        self.stop_all_subscription();
        self.clear_metadata(msg.new_epoch, ts);
        self
          .inval
          .org_cache
          .borrow_mut()
          .mark_all_tenant_meta_dirty();
        for (org_id, db_id) in db_li {
          self.schedule_subscription_reconcile(org_id, db_id);
        }
        0
      }
      InvalidationKey::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => {
        let inv = CatalogInvalidation::Table {
          org_id: org_id.get(),
          db_id: db_id.get(),
          schema_id: schema_id.get(),
          table_id: table_id.get(),
          new_epoch,
        };
        self.apply_catalog_invalidation(inv);
        // A dropped table (`new_epoch == 0`) must not keep minting identifiers.
        self
          .catalog
          .stats_cache
          .evict_table(org_id, db_id, table_id);
        self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
        self.catalog.sysview_snap_cache.evict_db(org_id, db_id);
        let drop_autoid = (new_epoch == 0).then_some(table_id);
        if schema_id.get() == 0 {
          self.mark_db_stale(org_id, db_id, new_epoch, drop_autoid)
        } else {
          self.mark_table_pending(org_id, db_id, (schema_id, table_id), new_epoch, drop_autoid)
        }
      }
      InvalidationKey::Database { org_id, db_id } => {
        self.apply_catalog_invalidation(CatalogInvalidation::database(org_id.get(), db_id.get()));
        self.catalog.dir.borrow_mut().clear_org_dbs_loaded(org_id);
        self.catalog.stats_cache.evict_db(org_id, db_id);
        self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
        self.invalidate_db_plan_cache(org_id, db_id);
        // A database-scoped invalidation covers DDL that adds or removes
        // tables, views, or sequences, so the next entry reloads the full DB
        // snapshot atomically instead of refreshing only DatabaseMeta.
        let next = self.mark_db_stale(org_id, db_id, 0, None);
        self.schedule_subscription_reconcile(org_id, db_id);
        self.touch_idle_db(org_id, db_id);
        next
      }
      InvalidationKey::DatabaseDropped { org_id, db_id } => {
        self.invalidate_db_plan_cache(org_id, db_id);
        if self.is_stale_db_drop(org_id, db_id, ts) {
          self.db_epoch(org_id, db_id)
        } else {
          self.apply_catalog_invalidation(CatalogInvalidation::database(org_id.get(), db_id.get()));
          self.evict_db_scope_at(org_id, db_id, ts);
          self
            .catalog
            .txid_alloc_map
            .borrow_mut()
            .evict_db(org_id, db_id);
          self.catalog.stats_cache.evict_db(org_id, db_id);
          self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
          self.inval.idle_db.borrow_mut().remove(org_id, db_id);
          self.catalog.dir.borrow_mut().clear_org_dbs_loaded(org_id);
          self.stop_db_subscriptions(org_id, db_id);
          self.schedule_subscription_reconcile(org_id, db_id);
          self.advance_db_epoch(org_id, db_id, 0)
        }
      }
      InvalidationKey::Schema {
        org_id,
        db_id,
        schema_id,
      } => {
        self.apply_catalog_invalidation(CatalogInvalidation::schema(
          org_id.get(),
          db_id.get(),
          schema_id.get(),
        ));
        if db_id.get() == 0 && schema_id.get() == 0 {
          // Org-wide database ACLs and startup role defaults live under
          // `(org_id, 0, 0)` in `SYS_META_EXT`.
          self.catalog.acl.borrow_mut().clear_org_role_default(org_id);
          self.invalidate_pg_org_cache(org_id);
        }
        // A schema-scoped refresh replaces only one schema's non-table
        // objects at the next entry point while every resident object stays
        // readable meanwhile.
        if schema_id == DEFAULT_SCHEMA_ID {
          self.schedule_subscription_reconcile(org_id, db_id);
        }
        self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
        self.catalog.sysview_snap_cache.evict_db(org_id, db_id);
        if db_id.get() == 0 {
          self.invalidate_org_plan_cache(org_id);
        } else {
          self.invalidate_db_plan_cache(org_id, db_id);
        }
        self.mark_schema_pending(org_id, db_id, schema_id)
      }
      InvalidationKey::Org { org_id } | InvalidationKey::OrgRevoked { org_id, .. } => {
        if matches!(
          msg.key,
          InvalidationKey::OrgRevoked { engine, .. } if engine == EngineId::PG
        ) {
          self.record_org_revocation(org_id, ts);
        }
        // An org-plane change covers role, membership and database rows, so
        // only this org's identity caches are dropped. The L1 cache and the
        // schema proof are invalidated through the same path as the table,
        // schema and database keys. Resident database descriptors stay until a
        // reload or `apply_org_dbs` replaces them.
        self.apply_catalog_invalidation(CatalogInvalidation::org(org_id.get()));
        if matches!(msg.key, InvalidationKey::OrgRevoked { .. }) {
          self.catalog.dir.borrow_mut().evict_org(org_id);
        } else {
          let mut dir = self.catalog.dir.borrow_mut();
          dir.clear_org_dbs_loaded(org_id);
          dir.evict_org_names(org_id);
        }
        self.invalidate_sys_org_cache(org_id);
        self
          .catalog
          .acl
          .borrow_mut()
          .invalidate_role_closure(org_id);
        let db_li: Vec<DatabaseId> = self
          .inval
          .db_state
          .borrow()
          .keys()
          .filter_map(|(org, db)| (*org == org_id).then_some(*db))
          .collect();
        self.stop_org_subscription(org_id);
        for db_id in db_li {
          self.mark_db_stale(org_id, db_id, 0, None);
          self.schedule_subscription_reconcile(org_id, db_id);
        }
        self.catalog.stats_cache.evict_org(org_id);
        self.catalog.catalog_snap_cache.evict_org(org_id);
        self.catalog.sysview_snap_cache.evict_org(org_id);
        self.trim_auxiliary_maps();
        self.invalidate_org_plan_cache(org_id);
        self
          .inval
          .org_cache
          .borrow_mut()
          .mark_tenant_meta_dirty(org_id);
        self.cluster.lock_wake.signal();
        0
      }
      InvalidationKey::OrgName { .. } => {
        self.catalog.dir.borrow_mut().clear_all_org_names();
        self
          .inval
          .org_cache
          .borrow_mut()
          .mark_all_tenant_meta_dirty();
        0
      }
      InvalidationKey::AutoId {
        org_id,
        db_id,
        kind,
        object_id,
        sub_id,
        watermark,
      } => {
        if sub_id & AutoIdSlot::RESET_MARKER_BIT != 0 {
          let auto_key = AutoIdKey::from_raw(
            org_id.get(),
            db_id.get(),
            kind,
            object_id,
            sub_id & !AutoIdSlot::RESET_MARKER_BIT,
          );
          self.invalidate_auto_id_seq(auto_key);
        } else if kind != AUTOID_KIND_TXID {
          let auto_key = AutoIdKey::from_raw(org_id.get(), db_id.get(), kind, object_id, sub_id);
          match watermark {
            Some(wm) => {
              self.invalidate_auto_id_seq_if_below(auto_key, wm, ts);
            }
            None => self.invalidate_auto_id_seq(auto_key),
          }
        }
        self.db_epoch(org_id, db_id)
      }
      InvalidationKey::Partition {
        org_id,
        db_id,
        table_id,
      } => {
        let evicted = self
          .catalog
          .kv
          .cache()
          .remove_table_id(org_id, db_id, table_id);
        log::trace!("anydb: partition invalidation evicted {evicted} cached table entries");
        let schema_id = self
          .catalog
          .dir
          .borrow()
          .table_by_id(org_id, db_id, table_id)
          .map(|table| table.meta.schema_id);
        let next = if let Some(schema_id) = schema_id {
          self.mark_table_pending(org_id, db_id, (schema_id, table_id), 0, Some(table_id))
        } else {
          self.mark_db_stale(org_id, db_id, 0, Some(table_id))
        };
        self.catalog.sysview_snap_cache.evict_db(org_id, db_id);
        self.invalidate_db_plan_cache(org_id, db_id);
        next
      }
      InvalidationKey::Advisory => {
        // A peer released an advisory lease. No descriptor is stale, so the
        // only action is to re-check local blocking waiters.
        self.cluster.lock_wake.signal();
        0
      }
      InvalidationKey::Stats {
        org_id,
        db_id,
        phys_table_id,
      } => {
        self
          .catalog
          .stats_cache
          .evict_phys_table(org_id, db_id, phys_table_id);
        self.invalidate_db_plan_cache(org_id, db_id);
        0
      }
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask,
      } => {
        self.catalog.kv.apply_table_lock_cdc(
          TableLockScope {
            org_id: org_id.get(),
            db_id: db_id.get(),
            table_id,
          },
          guard_mask,
        );
        self.cluster.lock_wake.signal();
        0
      }
      InvalidationKey::NodeLease => {
        if let Ok(executor) = self.ddl_executor() {
          executor.wake_node_barrier();
        }
        0
      }
    };
    // The separate user-revocation stream can overtake the ordered watch
    // stream, so only the watch copy proves the contiguous consumed progress.
    // Self-emitted `NodeLease` heartbeats must not bump `applied_control_ts`
    // or `heartbeat_node_lease` would chase its own commit TSO in a loop.
    if msg.user_revoke.is_none() && !matches!(msg.key, InvalidationKey::NodeLease) {
      self.note_control_ts(ts);
      self.report_applied_control_ts();
    }
    next
  }

  /// Applies one catalog invalidation to the L1 cache and the local proof.
  fn apply_catalog_invalidation(&self, msg: CatalogInvalidation) {
    self.catalog.kv.cache().apply_invalidation(msg);
    self.observe_schema_invalidation(msg);
    if let CatalogInvalidation::Database { org_id, db_id } = msg {
      // A database row change invalidates that database's `_pg` login entry and
      // the org's complete-list residency mark without dropping `_sys` roles.
      let org = OrgId::new(org_id);
      self.invalidate_pg_db_cache(org, DatabaseId::new(db_id));
      self.catalog.dir.borrow_mut().clear_org_dbs_loaded(org);
      self.catalog.sysview_snap_cache.evict_org(org);
    }
    self.cluster.lock_wake.signal();
  }

  /// Advances this core's consumed control-plane CDC watermark monotonically.
  fn note_control_ts(&self, ts: Tso) {
    if ts.get() != 0 {
      let current = self.lease.applied_control_ts.get();
      self.lease.applied_control_ts.set(current.max(ts.get()));
    }
  }

  /// Advances the local schema proof with one committed invalidation.
  pub(crate) fn observe_schema_invalidation(&self, msg: CatalogInvalidation) {
    self.lease.schema_validator.apply_invalidation(msg);
  }

  /// Clears every metadata cache after a full invalidation.
  ///
  /// The resident views of every known database are only marked stale; their
  /// objects stay readable until the next entry point replaces them.
  fn clear_metadata(&self, new_epoch: u64, commit_ts: Tso) {
    let inv = CatalogInvalidation::All { new_epoch };
    self.catalog.kv.cache().apply_invalidation(inv);
    self.observe_schema_invalidation(inv);
    let db_li: Vec<(OrgId, DatabaseId)> = self.inval.db_state.borrow().keys().copied().collect();
    for (org_id, db_id) in db_li {
      self.mark_db_stale(org_id, db_id, new_epoch, None);
    }
    self.inval.org_cache.borrow_mut().clear_all();
    self.catalog.acl.borrow_mut().clear_role_closure();
    self.catalog.dir.borrow_mut().clear_all_org_dbs_loaded();
    self.catalog.stats_cache.clear();
    self.catalog.catalog_snap_cache.clear();
    self.catalog.sysview_snap_cache.clear();
    self.catalog.kv.clear_table_lock_empty();
    self.catalog.txid_alloc_map.borrow_mut().prune_dead_weak();
    self.trim_auxiliary_maps();
    let _ = commit_ts;
    self.clear_auto_id();
    self.clear_plan_cache();
    self.cluster.lock_wake.signal();
  }

  /// Drops one exact auto-increment window decoded from `SYS_AUTOID`.
  fn invalidate_auto_id_seq(&self, key: AutoIdKey) {
    let cache = &self.catalog.auto_id.0;
    cache.invalidate(key);
    let dropped = self.catalog.sys_id.invalidate(key);
    log::trace!("anydb: sys id window dropped={dropped}");
  }

  /// Drops one `SYS_AUTOID` window only if the committed watermark fell below it
  /// in a commit newer than the reservation that installed this window.
  fn invalidate_auto_id_seq_if_below(&self, key: AutoIdKey, watermark: i64, commit_ts: Tso) {
    let cache = &self.catalog.auto_id.0;
    cache.invalidate_if_watermark_below_at(key, watermark, commit_ts.get());
    let dropped =
      self
        .catalog
        .sys_id
        .invalidate_if_watermark_below_at(key, watermark, commit_ts.get());
    log::trace!("anydb: sys id watermark drop below={dropped}");
  }

  /// Drops every cached auto-increment window after a full invalidation.
  fn clear_auto_id(&self) {
    let cache = &self.catalog.auto_id.0;
    cache.clear();
    self.catalog.sys_id.clear();
  }

  /// Current `(global, org, db)` plan-cache generations for one database scope.
  #[doc(hidden)]
  #[inline]
  pub fn scope_plan_gens(&self, org_id: OrgId, db_id: DatabaseId) -> (u64, u64, u64) {
    (
      self.plan_cache_gen(),
      self.org_plan_gen(org_id),
      self.db_plan_gen(org_id, db_id),
    )
  }

  /// Tenant-scoped generation counter bumped on org-wide invalidations.
  #[inline]
  pub(crate) fn org_plan_gen(&self, org_id: OrgId) -> u64 {
    self
      .runtime
      .org_plan_gen
      .borrow()
      .get(&org_id)
      .copied()
      .unwrap_or(0)
  }

  /// Database-scoped generation counter bumped on DB layout/schema/stats invalidations.
  #[inline]
  pub(crate) fn db_plan_gen(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .runtime
      .db_plan_gen
      .borrow()
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or(0)
  }

  /// Drops cached plans whose table versions changed in one database.
  pub(crate) fn prune_plan_cache(&self, org_id: OrgId, db_id: DatabaseId) {
    let table_ver_li: Vec<(TableId, u64)> = self
      .catalog
      .dir
      .borrow()
      .table_li(org_id, db_id)
      .map(|(_, table)| (table.meta.table_id, table.meta.table_version))
      .collect();
    self
      .runtime
      .plan_cache
      .borrow_mut()
      .retain_table_versions(org_id, db_id, &table_ver_li);
  }

  /// Invalidates every cached plan belonging to one `(org_id, db_id)` scope
  /// without disturbing any other database or tenant.
  pub(crate) fn invalidate_db_plan_cache(&self, org_id: OrgId, db_id: DatabaseId) {
    self
      .runtime
      .plan_cache
      .borrow_mut()
      .retain_table_versions(org_id, db_id, &[]);
    self
      .runtime
      .db_plan_gen
      .borrow_mut()
      .entry((org_id, db_id))
      .and_modify(|epoch| *epoch = epoch.wrapping_add(1))
      .or_insert(1);
  }

  /// Invalidates every cached plan belonging to `org_id` without disturbing
  /// any other tenant.
  pub(crate) fn invalidate_org_plan_cache(&self, org_id: OrgId) {
    self
      .runtime
      .org_plan_gen
      .borrow_mut()
      .entry(org_id)
      .and_modify(|epoch| *epoch = epoch.wrapping_add(1))
      .or_insert(1);
    self
      .runtime
      .db_plan_gen
      .borrow_mut()
      .retain(|(org, _), _| *org != org_id);
  }

  /// Drops every cached plan of this core.
  #[doc(hidden)]
  pub fn clear_plan_cache(&self) {
    self.runtime.plan_cache.borrow_mut().clear();
    self.runtime.org_plan_gen.borrow_mut().clear();
    self.runtime.db_plan_gen.borrow_mut().clear();
    self
      .runtime
      .plan_cache_gen
      .set(self.runtime.plan_cache_gen.get().wrapping_add(1));
  }
}
