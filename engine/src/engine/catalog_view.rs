//! Binder catalog snapshot over one core directory.

use core::{cell::Cell, cmp::Ordering, fmt, hash::Hash, result::Result as CoreResult};

use anydb_plan::StatsCatalog;
use anydb_plugin_core::PluginFuncDef as CorePluginFuncDef;
use anydb_spi_plugin::PluginFuncDef;
use anydb_spi_type::SqlType as SpiSqlType;
use wsieve::WSieve;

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

// An oversized replacement must invalidate the old generation, even though
// the new payload will be used only by this query.
fn cache_insert<K: Eq + Hash, V>(
  cache: &mut WSieve<K, V>,
  key: K,
  value: V,
  weight: usize,
) -> CoreResult<(), wsieve::Error> {
  if weight > cache.max_weight() {
    cache.remove(&key);
    return Ok(());
  }
  cache
    .insert_on_evict(key, value, weight, |_, _, _| {})
    .map(|_| ())
}

fn evict_matching<K: Copy + Eq + Hash, V>(
  cache: &mut WSieve<K, V>,
  matches: impl Fn(&K, &V) -> bool,
) {
  let key_li: Vec<_> = cache
    .iter()
    .filter_map(|(k, v, _)| matches(k, v).then_some(*k))
    .collect();
  for key in key_li {
    cache.remove(&key);
  }
}

/// The physical table identifies the statistics row even after TRUNCATE.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct StatsKey {
  org_id: OrgId,
  db_id: DatabaseId,
  phys_table_id: i64,
}

impl From<&TableMeta> for StatsKey {
  fn from(meta: &TableMeta) -> Self {
    Self {
      org_id: meta.org_id,
      db_id: meta.db_id,
      phys_table_id: meta.phys_table_id,
    }
  }
}

struct CachedStatsEntry {
  table_id: TableId,
  table_version: u64,
  raw: Option<Vec<u8>>,
  stats: Option<Rc<StatsCatalog>>,
}

/// Per-core cache of decoded statistics, including negative lookups.
pub(crate) struct StatsTableCache {
  cache: RefCell<WSieve<StatsKey, CachedStatsEntry>>,
  generation: Cell<u64>,
}

impl StatsTableCache {
  pub(crate) fn new() -> CoreResult<Self, wsieve::Error> {
    Ok(Self {
      cache: RefCell::new(WSieve::try_new(
        STATS_CACHE_ENTRY_CAP,
        STATS_CACHE_BYTE_CAP,
      )?),
      generation: Cell::new(0),
    })
  }

  /// The live lease permits version-only validation. Otherwise the caller
  /// supplies the snapshot read, including an explicitly absent row.
  pub(crate) fn lookup(
    &self,
    meta: &TableMeta,
    raw: Option<Option<&[u8]>>,
  ) -> Option<Option<Rc<StatsCatalog>>> {
    let mut cache = self.cache.borrow_mut();
    let entry = cache.get(&StatsKey::from(meta))?;
    (entry.table_id == meta.table_id
      && entry.table_version == meta.table_version
      && raw.is_none_or(|payload| entry.raw.as_deref() == payload))
    .then(|| entry.stats.clone())
  }

  pub(crate) fn insert(
    &self,
    meta: &TableMeta,
    raw: Option<Vec<u8>>,
    stats: Option<Rc<StatsCatalog>>,
  ) -> CoreResult<(), wsieve::Error> {
    let weight = size_of::<StatsKey>()
      + size_of::<CachedStatsEntry>()
      + raw.as_ref().map_or(0, Vec::capacity)
      + stats
        .as_ref()
        .map_or(0, |s| STATS_CATALOG_OVERHEAD_BYTES + s.column_bytes());
    let entry = CachedStatsEntry {
      table_id: meta.table_id,
      table_version: meta.table_version,
      raw,
      stats,
    };
    cache_insert(
      &mut self.cache.borrow_mut(),
      StatsKey::from(meta),
      entry,
      weight,
    )
  }

  /// A cold read that crosses invalidation cannot repopulate this core's cache.
  pub(crate) fn generation(&self) -> u64 {
    self.generation.get()
  }

  fn invalidate(&self) {
    self.generation.set(self.generation.get().wrapping_add(1));
  }

  pub(crate) fn evict_table(&self, org_id: OrgId, db_id: DatabaseId, table_id: TableId) {
    self.invalidate();
    evict_matching(&mut self.cache.borrow_mut(), |k, e| {
      k.org_id == org_id && k.db_id == db_id && e.table_id == table_id
    });
  }

  pub(crate) fn evict_phys_table(&self, org_id: OrgId, db_id: DatabaseId, phys_table_id: i64) {
    self.invalidate();
    self.cache.borrow_mut().remove(&StatsKey {
      org_id,
      db_id,
      phys_table_id,
    });
  }

  pub(crate) fn evict_db(&self, org_id: OrgId, db_id: DatabaseId) {
    self.invalidate();
    evict_matching(&mut self.cache.borrow_mut(), |k, _| {
      k.org_id == org_id && k.db_id == db_id
    });
  }

  pub(crate) fn evict_org(&self, org_id: OrgId) {
    self.invalidate();
    evict_matching(&mut self.cache.borrow_mut(), |k, _| k.org_id == org_id);
  }

  pub(crate) fn clear(&self) {
    self.invalidate();
    self.cache.borrow_mut().clear();
  }

  pub(crate) fn len(&self) -> usize {
    self.cache.borrow().len()
  }

  pub(crate) fn size_bytes(&self) -> usize {
    self.cache.borrow().weight()
  }
}

/// Key identifying one shared binder catalog snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct CatalogSnapKey {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) epoch: u64,
}

/// Byte-weighted SIEVE sharing binder snapshots across sessions.
pub(crate) struct CatalogSnapCache {
  cache: RefCell<WSieve<CatalogSnapKey, Rc<EmbedCatalog>>>,
}

impl CatalogSnapCache {
  pub(crate) fn new() -> CoreResult<Self, wsieve::Error> {
    Ok(Self {
      cache: RefCell::new(WSieve::try_new(
        CATALOG_SNAP_ENTRY_CAP,
        CATALOG_SNAP_BYTE_CAP,
      )?),
    })
  }

  pub(crate) fn get(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    epoch: u64,
  ) -> Option<Rc<EmbedCatalog>> {
    self
      .cache
      .borrow_mut()
      .get(&CatalogSnapKey {
        org_id,
        db_id,
        epoch,
      })
      .cloned()
  }

  pub(crate) fn insert(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    epoch: u64,
    catalog: Rc<EmbedCatalog>,
  ) -> CoreResult<(), wsieve::Error> {
    let weight = catalog.approx_bytes();
    let key = CatalogSnapKey {
      org_id,
      db_id,
      epoch,
    };
    cache_insert(&mut self.cache.borrow_mut(), key, catalog, weight)
  }

  pub(crate) fn evict_db(&self, org_id: OrgId, db_id: DatabaseId) {
    evict_matching(&mut self.cache.borrow_mut(), |k, _| {
      k.org_id == org_id && k.db_id == db_id
    });
  }

  pub(crate) fn evict_org(&self, org_id: OrgId) {
    evict_matching(&mut self.cache.borrow_mut(), |k, _| k.org_id == org_id);
  }

  pub(crate) fn clear(&self) {
    self.cache.borrow_mut().clear();
  }

  pub(crate) fn len(&self) -> usize {
    self.cache.borrow().len()
  }

  pub(crate) fn size_bytes(&self) -> usize {
    self.cache.borrow().weight()
  }
}

/// Key identifying one shared [`anydb_pg_sysview::SnapshotSource`] across queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct SysViewSnapKey {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) role_id: RoleId,
  pub(crate) catalog_epoch: u64,
  pub(crate) acl_epoch: u64,
  pub(crate) routine_epoch: u64,
  pub(crate) part_epoch: u64,
  pub(crate) plugin_epoch: u64,
}

/// Byte-weighted SIEVE sharing built `SnapshotSource` instances across queries.
pub(crate) struct SysViewSnapCache {
  cache: RefCell<WSieve<SysViewSnapKey, Rc<anydb_pg_sysview::SnapshotSource>>>,
}

impl SysViewSnapCache {
  pub(crate) fn new() -> CoreResult<Self, wsieve::Error> {
    Ok(Self {
      cache: RefCell::new(WSieve::try_new(
        CATALOG_SNAP_ENTRY_CAP,
        CATALOG_SNAP_BYTE_CAP,
      )?),
    })
  }

  pub(crate) fn get(&self, key: &SysViewSnapKey) -> Option<Rc<anydb_pg_sysview::SnapshotSource>> {
    self.cache.borrow_mut().get(key).cloned()
  }

  pub(crate) fn insert(
    &self,
    key: SysViewSnapKey,
    source: Rc<anydb_pg_sysview::SnapshotSource>,
    weight: usize,
  ) -> CoreResult<(), wsieve::Error> {
    cache_insert(&mut self.cache.borrow_mut(), key, source, weight.max(1))
  }

  pub(crate) fn evict_db(&self, org_id: OrgId, db_id: DatabaseId) {
    evict_matching(&mut self.cache.borrow_mut(), |k, _| {
      k.org_id == org_id && k.db_id == db_id
    });
  }

  pub(crate) fn evict_org(&self, org_id: OrgId) {
    evict_matching(&mut self.cache.borrow_mut(), |k, _| k.org_id == org_id);
  }

  pub(crate) fn clear(&self) {
    self.cache.borrow_mut().clear();
  }
}

/// Binder catalog snapshot over one core's directory.
#[derive(Clone, Default)]
pub(crate) struct EmbedCatalog {
  pub db_li: Vec<DatabaseMeta>,
  pub schema_li: Vec<SchemaMeta>,
  pub table_li: Vec<TableSnapshot>,
  pub view_li: Vec<ViewMeta>,
  pub sequence_li: Vec<SequenceMeta>,
  pub enum_li: Vec<EnumTypeMeta>,
  pub role_li: Vec<PgRoleRecord>,
  pub role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  pub trigger_li: Vec<TriggerMeta>,
  pub publication_li: Vec<PublicationMeta>,
  pub subscription_li: Vec<SubscriptionMeta>,
  pub replication_slot_li: Vec<ReplicationSlotMeta>,
  pub plugin_reg: Option<Rc<RefCell<PluginRegistry>>>,
  pub sql_func_li: Vec<SqlRoutine>,
  /// True when this snapshot is free of session-private temp tables and live
  /// replication slots, making derived sysview snapshots safe to share across queries.
  pub is_shared: bool,
}

impl fmt::Debug for EmbedCatalog {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("EmbedCatalog")
      .field("db_cnt", &self.db_li.len())
      .field("table_cnt", &self.table_li.len())
      .field("view_cnt", &self.view_li.len())
      .finish_non_exhaustive()
  }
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
      .saturating_add(self.role_li.capacity() * size_of::<PgRoleRecord>())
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
    self.plugin_reg.as_ref().and_then(|reg| {
      reg
        .borrow()
        .resolve_func(name, arg_ty_li.len())
        .map(CorePluginFuncDef::to_spi_def)
    })
  }

  fn plugin_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    let to_spi =
      |ty: SqlType| SpiSqlType::from_type_id(ty.type_id()).unwrap_or(SpiSqlType::Unknown);
    self.plugin_reg.as_ref().and_then(|reg| {
      reg
        .borrow()
        .resolve_op(symbol, left_ty.map(to_spi), to_spi(right_ty))
        .cloned()
    })
  }

  fn plugin_type(&self, name: &str) -> Option<PluginTypeDef> {
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_type(name).cloned())
  }
}
