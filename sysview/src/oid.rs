//! Deterministic, collision-free OID synthesis for derived catalog rows.
//!
//! Attributes, policies and triggers lack a stored PostgreSQL OID, so the
//! virtual catalogs derive one from the full entity identity
//! `(org, database, table, slot)`. Independent per-database OID spaces
//! therefore never overwrite each other, and every stored catalog OID is
//! reserved first, so a derived value never shadows a real object. Sequences
//! and constraints carry a real OID and are read from the descriptor directly.
//!
//! Composite row types and view rules are a bijective function of the relation
//! OID into the high half of the OID space. Stored catalog OIDs are allocated
//! from `FIRST_USER_OID` upward, and the snapshot also reserves every derived
//! value, so neither a stored object nor another derived row reuses one.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::{ConstraintKind, ConstraintMeta};
use anydb_plan::TableSnapshot;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  scan::SysContext,
  source::{MetaSource, schema_pg_oid},
};

/// First identifier handed to a derived catalog object.
pub const OID_START: u32 = 16_384;
/// Highest identifier in the low half of the OID space.
const OID_LOW_MAX: u32 = 0x7FFF_FFFF;

/// `(org, database, table OID, slot or column id)`.
type EntityKey = (u64, u64, u32, u32);
/// `(org, database, table OID)`.
type TableKey = (u64, u64, u32);

/// Per-database derived OID cache keyed by `(org_id, db_id)` and storing `(catalog_epoch, map)`.
pub(crate) type DbOidCache = HashMap<(u64, u64), (u64, Rc<DerivedOidMap>)>;

/// Derived OIDs keyed by their full entity identity.
#[derive(Debug, Clone, Default)]
pub struct DerivedOidMap {
  attr: HashMap<EntityKey, u32>,
  policy: HashMap<EntityKey, u32>,
  trigger: HashMap<EntityKey, u32>,
  pk_index: HashMap<TableKey, u32>,
  attr_by_oid: HashMap<u32, EntityKey>,
  policy_by_oid: HashMap<u32, EntityKey>,
  trigger_by_oid: HashMap<u32, EntityKey>,
}

impl DerivedOidMap {
  /// OID of a column default (`pg_attrdef`).
  pub fn attr(&self, org: OrgId, db: DatabaseId, table_oid: u32, col_id: u32) -> Option<u32> {
    self
      .attr
      .get(&(org.get(), db.get(), table_oid, col_id))
      .copied()
  }

  /// OID of a row-security policy (`pg_policy`).
  pub fn policy(&self, org: OrgId, db: DatabaseId, table_oid: u32, slot: u32) -> Option<u32> {
    self
      .policy
      .get(&(org.get(), db.get(), table_oid, slot))
      .copied()
  }

  /// OID of an internal trigger (`pg_trigger`).
  pub fn trigger(&self, org: OrgId, db: DatabaseId, table_oid: u32, slot: u32) -> Option<u32> {
    self
      .trigger
      .get(&(org.get(), db.get(), table_oid, slot))
      .copied()
  }

  /// OID of a synthesized primary-key index when absent from `index_li`.
  pub fn pk_index(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<u32> {
    self
      .pk_index
      .get(&(org.get(), db.get(), table_oid))
      .copied()
  }

  /// Resolves `(org, db, table_oid, col_id)` from a derived `pg_attrdef` OID.
  pub(crate) fn find_attr(&self, oid: u32) -> Option<EntityKey> {
    self.attr_by_oid.get(&oid).copied()
  }

  /// Resolves `(org, db, table_oid, slot)` from a derived `pg_policy` OID.
  pub(crate) fn find_policy(&self, oid: u32) -> Option<EntityKey> {
    self.policy_by_oid.get(&oid).copied()
  }

  /// Resolves `(org, db, table_oid, slot)` from a derived `pg_trigger` OID.
  pub(crate) fn find_trigger(&self, oid: u32) -> Option<EntityKey> {
    self.trigger_by_oid.get(&oid).copied()
  }

  fn merge_from(&mut self, other: Self) {
    self.attr.extend(other.attr);
    self.policy.extend(other.policy);
    self.trigger.extend(other.trigger);
    self.pk_index.extend(other.pk_index);
    self.attr_by_oid.extend(other.attr_by_oid);
    self.policy_by_oid.extend(other.policy_by_oid);
    self.trigger_by_oid.extend(other.trigger_by_oid);
  }
}

/// Primary-key constraint that lacks a materialized entry in `table.meta.index_li`.
pub(crate) fn missing_pk_constraint(table: &TableSnapshot) -> Option<&ConstraintMeta> {
  let pk = table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)?;
  let has_index = table.meta.index_li.iter().any(|idx| {
    idx.name.as_str() == pk.name.as_str()
      || (idx.unique && !pk.col_li.is_empty() && idx.key_col_li == pk.col_li)
  });
  (!has_index).then_some(pk)
}

enum PendingOid {
  Attr { table_oid: u32, col_id: u32 },
  Policy { table_oid: u32, slot: u32 },
  Trigger { table_oid: u32, slot: u32 },
  PkIndex { table_oid: u32 },
}

/// Builds the derived-OID map of one database in a single catalog pass.
pub(crate) fn build_db_oid_map<S: MetaSource>(
  source: &S,
  org: OrgId,
  db: DatabaseId,
) -> DerivedOidMap {
  let mut used: HashSet<u32> = HashSet::new();
  let mut pending = Vec::new();
  let mut table_index = 0;
  while let Some(table) = source.table_at(org, db, table_index) {
    let table_oid = table.meta.pg_oid;
    used.insert(table_oid);
    for index in &table.meta.index_li {
      used.insert(index.pg_oid);
    }
    for constraint in &table.meta.constraint_li {
      used.insert(constraint.pg_oid.get());
    }
    for column in &table.meta.column_li {
      if !column.dropped && column.default_val.is_some() {
        pending.push(PendingOid::Attr {
          table_oid,
          col_id: column.col_id.get(),
        });
      }
    }
    for (slot, _) in table.policy_li.iter().enumerate() {
      pending.push(PendingOid::Policy {
        table_oid,
        slot: slot as u32,
      });
    }
    for (slot, _) in table.fk_li.iter().enumerate() {
      pending.push(PendingOid::Trigger {
        table_oid,
        slot: slot as u32,
      });
    }
    if missing_pk_constraint(&table).is_some() {
      pending.push(PendingOid::PkIndex { table_oid });
    }
    table_index += 1;
  }
  if pending.is_empty() {
    return DerivedOidMap::default();
  }
  reserve_db_non_table_oids(source, org, db, &mut used);
  let org_raw = org.get();
  let db_raw = db.get();
  let mut out = DerivedOidMap::default();
  for item in pending {
    match item {
      PendingOid::Attr { table_oid, col_id } => {
        let oid = alloc(&mut used, seed(0x61, table_oid, col_id));
        let key = (org_raw, db_raw, table_oid, col_id);
        out.attr.insert(key, oid);
        out.attr_by_oid.insert(oid, key);
      }
      PendingOid::Policy { table_oid, slot } => {
        let oid = alloc(&mut used, seed(0x70, table_oid, slot));
        let key = (org_raw, db_raw, table_oid, slot);
        out.policy.insert(key, oid);
        out.policy_by_oid.insert(oid, key);
      }
      PendingOid::Trigger { table_oid, slot } => {
        let oid = alloc(&mut used, seed(0x74, table_oid, slot));
        let key = (org_raw, db_raw, table_oid, slot);
        out.trigger.insert(key, oid);
        out.trigger_by_oid.insert(oid, key);
      }
      PendingOid::PkIndex { table_oid } => {
        let oid = alloc(&mut used, seed(0x69, table_oid, 0));
        out.pk_index.insert((org_raw, db_raw, table_oid), oid);
      }
    }
  }
  out
}

/// Builds the derived-OID table of every entity the session can see.
pub fn snapshot_oid_map<S: MetaSource>(source: &S, ctx: &SysContext) -> DerivedOidMap {
  let mut out = DerivedOidMap::default();
  for (org, db) in ctx.scope_li(source) {
    out.merge_from(build_db_oid_map(source, org, db));
  }
  out
}

/// Returns the derived-OID map of `(org, db)` for its current catalog epoch.
///
/// Each database keeps an independent epoch slot and OID space, so catalog
/// mutations in one database neither invalidate nor shift another database.
pub(crate) fn cached_db_oid_map<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  org: OrgId,
  db: DatabaseId,
) -> Rc<DerivedOidMap> {
  let epoch = source.catalog_epoch(org, db);
  let cache_key = (org.get(), db.get());
  if let Some((cached_epoch, map)) = ctx.oid_cache.borrow().get(&cache_key)
    && *cached_epoch == epoch
  {
    return Rc::clone(map);
  }
  let map = Rc::new(build_db_oid_map(source, org, db));
  ctx
    .oid_cache
    .borrow_mut()
    .insert(cache_key, (epoch, Rc::clone(&map)));
  map
}

/// Composite type OID of a table or view row (`pg_class.reltype`).
///
/// The value is a bijective map of the relation OID into the high half of the
/// OID space, so two relations never share a composite type and a stored user
/// OID (allocated from `FIRST_USER_OID` upward) stays in the low half.
pub fn derived_rel_type(relation_oid: u32) -> u32 {
  relation_oid ^ 0x8000_0000
}

/// OID of the synthetic `_RETURN` rule attached to a view.
///
/// `pg_rewrite` stores no rules beside the synthesized view rules, and the XOR
/// keeps the value in a namespace disjoint from composite type OIDs.
pub fn derived_rule_oid(view_id: u32) -> u32 {
  view_id ^ 0xC000_0000
}

/// Reserves non-table stored catalog OIDs in one database so derived values
/// never shadow existing objects in that database.
fn reserve_db_non_table_oids<S: MetaSource>(
  source: &S,
  org: OrgId,
  db: DatabaseId,
  used: &mut HashSet<u32>,
) {
  let mut schema_index = 0;
  while let Some(schema) = source.schema_at(org, db, schema_index) {
    used.insert(schema_pg_oid(schema.schema_id));
    schema_index += 1;
  }
  let mut sequence_index = 0;
  while let Some(sequence) = source.sequence_at(org, db, sequence_index) {
    used.insert(sequence.pg_oid.get());
    sequence_index += 1;
  }
  let mut view_index = 0;
  while let Some(view) = source.view_at(org, db, view_index) {
    used.insert(view.view_id);
    used.insert(derived_rel_type(view.view_id));
    used.insert(derived_rule_oid(view.view_id));
    view_index += 1;
  }
  let mut enum_index = 0;
  while let Some(item) = source.enum_at(org, db, enum_index) {
    used.insert(item.pg_oid);
    used.insert(item.array_oid);
    for label in &item.label_li {
      used.insert(label.pg_oid);
    }
    enum_index += 1;
  }
  for trigger in source.trigger_li(org, db) {
    used.insert(trigger.oid);
  }
  for publication in source.publication_li(org, db) {
    used.insert(publication.oid);
  }
  for subscription in source.subscription_li(org, db) {
    used.insert(subscription.oid);
  }
  for routine in source.routine_li(org, db) {
    used.insert(routine.oid);
  }
  for extension in source.extension_li(org, db) {
    used.insert(extension.oid);
  }
}

fn seed(tag: u32, left: u32, right: u32) -> u32 {
  let mut raw = [0_u8; 12];
  raw[..4].copy_from_slice(&tag.to_le_bytes());
  raw[4..8].copy_from_slice(&left.to_le_bytes());
  raw[8..].copy_from_slice(&right.to_le_bytes());
  ihash::hash32(&raw)
}

fn alloc(used: &mut HashSet<u32>, seed_oid: u32) -> u32 {
  let mut oid = (seed_oid & OID_LOW_MAX).max(OID_START);
  while !used.insert(oid) {
    oid = if oid >= OID_LOW_MAX {
      OID_START
    } else {
      oid + 1
    };
  }
  oid
}
