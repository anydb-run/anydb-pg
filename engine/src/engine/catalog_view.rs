//! Binder catalog snapshot over one core directory.

use core::{cell::Cell, cmp::Ordering};

use anydb_base::BoundedLru;
use anydb_plan::StatsCatalog;

use super::*;

/// Maximum table statistics entries retained per core.
pub(crate) const STATS_CACHE_ENTRY_CAP: usize = 8_192;
/// Maximum table statistics bytes retained per core (16 MiB).
pub(crate) const STATS_CACHE_BYTE_CAP: usize = 16 * 1024 * 1024;
/// Maximum shared `EmbedCatalog` snapshots retained per core.
pub(crate) const CATALOG_SNAP_ENTRY_CAP: usize = 1_024;
/// Maximum shared `EmbedCatalog` snapshot bytes retained per core (32 MiB).
pub(crate) const CATALOG_SNAP_BYTE_CAP: usize = 32 * 1024 * 1024;
/// Approximate decoded heap bytes charged for one cached table `StatsCatalog`.
const STATS_CATALOG_OVERHEAD_BYTES: usize = 512;

/// One cached table-level `SYS_STATS` entry.
pub(crate) struct CachedStatsEntry {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) table_id: TableId,
  pub(crate) phys_table_id: i64,
  pub(crate) table_version: u64,
  pub(crate) raw: Option<Vec<u8>>,
  pub(crate) stats: Option<Rc<StatsCatalog>>,
}

impl CachedStatsEntry {
  fn weight(&self, key_len: usize) -> usize {
    key_len
      .saturating_add(size_of::<Self>())
      .saturating_add(self.raw.as_ref().map_or(0, Vec::capacity))
      .saturating_add(self.stats.as_ref().map_or(0, |s| STATS_CATALOG_OVERHEAD_BYTES + s.column_bytes()))
  }
}

/// Byte-weighted LRU cache of decoded `SYS_STATS` catalogs owned by one core.
pub(crate) struct StatsTableCache {
  lru: BoundedLru<Vec<u8>, (CachedStatsEntry, usize)>,
  generation: Cell<u64>,
  total_bytes: Cell<usize>,
  max_bytes: usize,
}

impl StatsTableCache {
  pub(crate) fn new() -> Self {
    Self::with_limits(STATS_CACHE_ENTRY_CAP, STATS_CACHE_BYTE_CAP)
  }

  pub(crate) fn with_limits(max_entries: usize, max_bytes: usize) -> Self {
    Self {
      lru: BoundedLru::with_capacity_clamped(max_entries),
      generation: Cell::new(0),
      total_bytes: Cell::new(0),
      max_bytes: max_bytes.max(1),
    }
  }

  /// Returns `Some(stats_opt)` when `key` matches both version and raw payload.
  pub(crate) fn get_if_fresh(
    &self,
    key: &[u8],
    table_version: u64,
    raw: Option<&[u8]>,
  ) -> Option<Option<Rc<StatsCatalog>>> {
    let hash = BoundedLru::<Vec<u8>, (CachedStatsEntry, usize)>::hash_key(key);
    self
      .lru
      .touch_hashed(
        hash,
        |stored| stored.as_slice() == key,
        |(entry, _)| {
          if entry.table_version == table_version && entry.raw.as_deref() == raw {
            Some(entry.stats.clone())
          } else {
            None
          }
        },
      )
      .flatten()
  }

  /// Returns `Some(stats_opt)` when `key` matches `table_version` and was not
  /// invalidated since installation (zero-RPC hot path).
  pub(crate) fn get_if_version_fresh(
    &self,
    key: &[u8],
    table_version: u64,
  ) -> Option<Option<Rc<StatsCatalog>>> {
    let hash = BoundedLru::<Vec<u8>, (CachedStatsEntry, usize)>::hash_key(key);
    self
      .lru
      .touch_hashed(
        hash,
        |stored| stored.as_slice() == key,
        |(entry, _)| {
          if entry.table_version == table_version {
            Some(entry.stats.clone())
          } else {
            None
          }
        },
      )
      .flatten()
  }

  /// Stores one table statistics generation under byte and entry caps.
  pub(crate) fn insert(&self, key: Vec<u8>, entry: CachedStatsEntry) {
    let weight = entry.weight(key.len());
    if weight > self.max_bytes {
      self.evict_phys_table(entry.org_id, entry.db_id, entry.phys_table_id);
      return;
    }
    let evicted = self.lru.insert(key, (entry, weight));
    let mut total = self.total_bytes.get().saturating_add(weight);
    if let Some((_, (_, old_w))) = evicted {
      total = total.saturating_sub(old_w);
    }
    while total > self.max_bytes && self.lru.len() > 1 {
      let Some((_, (_, old_w))) = self.lru.pop_tail() else {
        break;
      };
      total = total.saturating_sub(old_w);
    }
    self.total_bytes.set(total);
  }

  /// A cold read that crosses invalidation cannot repopulate this core's cache.
  pub(crate) fn generation(&self) -> u64 {
    self.generation.get()
  }

  fn evict(&self, matches: impl Fn(&CachedStatsEntry) -> bool) {
    // Also invalidate reads in flight when the key has not been cached yet.
    self.generation.set(self.generation.get().wrapping_add(1));
    let removed = self.lru.remove_where(|_, (e, _)| matches(e));
    let freed: usize = removed.into_iter().map(|(_, (_, w))| w).sum();
    self.total_bytes.set(self.total_bytes.get() - freed);
  }

  pub(crate) fn evict_table(&self, org_id: OrgId, db_id: DatabaseId, table_id: TableId) {
    self.evict(|e| e.org_id == org_id && e.db_id == db_id && e.table_id == table_id);
  }

  pub(crate) fn evict_phys_table(&self, org_id: OrgId, db_id: DatabaseId, phys_table_id: i64) {
    self.evict(|e| e.org_id == org_id && e.db_id == db_id && e.phys_table_id == phys_table_id);
  }

  pub(crate) fn evict_db(&self, org_id: OrgId, db_id: DatabaseId) {
    self.evict(|e| e.org_id == org_id && e.db_id == db_id);
  }

  pub(crate) fn evict_org(&self, org_id: OrgId) {
    self.evict(|e| e.org_id == org_id);
  }

  pub(crate) fn clear(&self) {
    self.generation.set(self.generation.get().wrapping_add(1));
    self.lru.clear();
    self.total_bytes.set(0);
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.lru.len()
  }

  #[inline]
  pub(crate) fn size_bytes(&self) -> usize {
    self.total_bytes.get()
  }
}

/// Key identifying one shared binder catalog snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct CatalogSnapKey {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) epoch: u64,
}

/// Byte-weighted LRU cache sharing base `Rc<EmbedCatalog>` snapshots across sessions.
pub(crate) struct CatalogSnapCache {
  lru: BoundedLru<CatalogSnapKey, (Rc<EmbedCatalog>, usize)>,
  total_bytes: Cell<usize>,
  max_bytes: usize,
}

impl CatalogSnapCache {
  pub(crate) fn new() -> Self {
    Self::with_limits(CATALOG_SNAP_ENTRY_CAP, CATALOG_SNAP_BYTE_CAP)
  }

  pub(crate) fn with_limits(max_entries: usize, max_bytes: usize) -> Self {
    Self {
      lru: BoundedLru::with_capacity_clamped(max_entries),
      total_bytes: Cell::new(0),
      max_bytes: max_bytes.max(1),
    }
  }

  pub(crate) fn get(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    epoch: u64,
  ) -> Option<Rc<EmbedCatalog>> {
    self
      .lru
      .get(&CatalogSnapKey {
        org_id,
        db_id,
        epoch,
      })
      .map(|(cat, _)| cat)
  }

  pub(crate) fn insert(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    epoch: u64,
    catalog: Rc<EmbedCatalog>,
  ) {
    let weight = catalog.approx_bytes();
    let evicted = self.lru.insert(
      CatalogSnapKey {
        org_id,
        db_id,
        epoch,
      },
      (catalog, weight),
    );
    let mut total = self.total_bytes.get().saturating_add(weight);
    if let Some((_, (_, old_w))) = evicted {
      total = total.saturating_sub(old_w);
    }
    while total > self.max_bytes && self.lru.len() > 1 {
      let Some((_, (_, old_w))) = self.lru.pop_tail() else {
        break;
      };
      total = total.saturating_sub(old_w);
    }
    self.total_bytes.set(total);
  }

  pub(crate) fn evict_db(&self, org_id: OrgId, db_id: DatabaseId) {
    let removed = self
      .lru
      .remove_where(|k, _| k.org_id == org_id && k.db_id == db_id);
    let freed: usize = removed.into_iter().map(|(_, (_, w))| w).sum();
    self
      .total_bytes
      .set(self.total_bytes.get().saturating_sub(freed));
  }

  pub(crate) fn evict_org(&self, org_id: OrgId) {
    let removed = self.lru.remove_where(|k, _| k.org_id == org_id);
    let freed: usize = removed.into_iter().map(|(_, (_, w))| w).sum();
    self
      .total_bytes
      .set(self.total_bytes.get().saturating_sub(freed));
  }

  pub(crate) fn clear(&self) {
    self.lru.clear();
    self.total_bytes.set(0);
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.lru.len()
  }

  #[inline]
  pub(crate) fn size_bytes(&self) -> usize {
    self.total_bytes.get()
  }
}

/// Binder catalog snapshot over one core's directory.
#[derive(Debug, Clone, Default)]
pub(crate) struct EmbedCatalog {
  pub db_li: Vec<DatabaseMeta>,
  pub schema_li: Vec<SchemaMeta>,
  pub table_li: Vec<TableSnapshot>,
  pub view_li: Vec<ViewMeta>,
  pub sequence_li: Vec<SequenceMeta>,
  pub enum_li: Vec<EnumTypeMeta>,
  pub role_li: Vec<OrgRole>,
  pub role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  pub trigger_li: Vec<TriggerMeta>,
  pub publication_li: Vec<PublicationMeta>,
  pub subscription_li: Vec<SubscriptionMeta>,
  pub replication_slot_li: Vec<ReplicationSlotMeta>,
  pub plugin_reg: Option<Rc<RefCell<PluginRegistry>>>,
  pub sql_func_li: Vec<SqlRoutine>,
}

impl EmbedCatalog {
  /// Estimated heap and inline bytes occupied by this catalog snapshot.
  pub(crate) fn approx_bytes(&self) -> usize {
    use core::mem::size_of;

    let mut bytes = size_of::<Self>()
      .saturating_add(self.db_li.capacity() * size_of::<DatabaseMeta>())
      .saturating_add(self.schema_li.capacity() * size_of::<SchemaMeta>())
      .saturating_add(self.table_li.capacity() * size_of::<TableSnapshot>())
      .saturating_add(self.view_li.capacity() * size_of::<ViewMeta>())
      .saturating_add(self.sequence_li.capacity() * size_of::<SequenceMeta>())
      .saturating_add(self.enum_li.capacity() * size_of::<EnumTypeMeta>())
      .saturating_add(self.role_li.capacity() * size_of::<OrgRole>())
      .saturating_add(
        self.role_member_li.capacity() * size_of::<(LocalHipStr<'static>, LocalHipStr<'static>)>(),
      )
      .saturating_add(self.trigger_li.capacity() * size_of::<TriggerMeta>())
      .saturating_add(self.publication_li.capacity() * size_of::<PublicationMeta>())
      .saturating_add(self.subscription_li.capacity() * size_of::<SubscriptionMeta>())
      .saturating_add(self.replication_slot_li.capacity() * size_of::<ReplicationSlotMeta>())
      .saturating_add(self.sql_func_li.capacity() * size_of::<SqlRoutine>());
    for table in &self.table_li {
      bytes = bytes
        .saturating_add(table.meta.name.len())
        .saturating_add(table.meta.column_li.capacity() * size_of::<ColumnMeta>())
        .saturating_add(table.meta.index_li.capacity() * size_of::<IndexMeta>())
        .saturating_add(table.meta.constraint_li.capacity() * size_of::<ConstraintMeta>());
    }
    for db in &self.db_li {
      bytes = bytes.saturating_add(db.name.len());
    }
    for schema in &self.schema_li {
      bytes = bytes.saturating_add(schema.name.len());
    }
    bytes.max(1)
  }
}

impl CatalogView for EmbedCatalog {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.db_id == db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.name.as_str() == name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.table_id == table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str() == name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .sequence_li
      .iter()
      .find(|sequence| sequence.schema_id == schema_id && sequence.name.as_str() == name)
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self
      .enum_li
      .iter()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self.enum_li.iter().find(|item| item.pg_oid == oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(&self.role_member_li, user, target_role)
  }

  /// Declared argument names of the routine an `arg_cnt`-argument call targets.
  ///
  /// An exact arity match wins. When the call omits trailing parameters, the
  /// only wider overload is accepted so named notation can still reach its
  /// declared names; the binder then rejects an omitted slot it cannot fill,
  /// because `SqlRoutine` records neither default expressions nor which
  /// arguments declare one.
  fn func_arg_name_li(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_cnt: usize,
  ) -> Option<Vec<String>> {
    let lower = name.to_ascii_lowercase();
    let mut exact: Option<&SqlRoutine> = None;
    let mut wider: Option<&SqlRoutine> = None;
    let mut wider_cnt = 0_usize;
    for routine in &self.sql_func_li {
      if routine.name != lower
        || schema.is_some_and(|schema| !routine.schema.eq_ignore_ascii_case(schema))
      {
        continue;
      }
      match routine.arg_ty_li.len().cmp(&arg_cnt) {
        Ordering::Equal => {
          if exact.is_none() {
            exact = Some(routine);
          }
        }
        Ordering::Greater if arg_cnt > 0 => {
          wider_cnt += 1;
          if wider.is_none() {
            wider = Some(routine);
          }
        }
        _ => {}
      }
    }
    // A wider arity is only unambiguous when one overload matches; several
    // wider routines would make the declared-name lookup arbitrary.
    let chosen = exact.or(if wider_cnt == 1 { wider } else { None });
    chosen.map(|routine| routine.arg_name_li.clone())
  }

  fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    let lower = name.to_ascii_lowercase();
    let mut best: Option<(u32, &SqlRoutine)> = None;
    for routine in &self.sql_func_li {
      if routine.name != lower || routine.arg_ty_li.len() != arg_ty_li.len() {
        continue;
      }
      if let Some(target_schema) = schema
        && !routine.schema.eq_ignore_ascii_case(target_schema)
      {
        continue;
      }
      let Some(mut score) = overload_match_score(arg_ty_li, &routine.arg_ty_li) else {
        continue;
      };
      if schema.is_none() && routine.schema != "public" {
        score = score.saturating_add(1);
      }
      if best.is_none_or(|(best_score, _)| score < best_score) {
        best = Some((score, routine));
      }
    }
    if let Some((_, routine)) = best {
      return Some(routine.to_plugin_def());
    }
    if let Some(target_schema) = schema
      && !target_schema.eq_ignore_ascii_case("public")
      && !target_schema.eq_ignore_ascii_case("pg_catalog")
      && let Some(reg) = &self.plugin_reg
    {
      let reg_ref = reg.borrow();
      let in_ext_schema = reg_ref.installed_li().into_iter().any(|ext| {
        ext.schema.eq_ignore_ascii_case(target_schema)
          && ext.func_name_li.iter().any(|f| f == &lower)
      });
      if !in_ext_schema {
        return None;
      }
    }
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_func(name, arg_ty_li.len()).cloned())
  }

  fn plugin_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_op(symbol, left_ty, right_ty).cloned())
  }

  fn plugin_type(&self, name: &str) -> Option<PluginTypeDef> {
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_type(name).cloned())
  }
}
