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

use std::{cell::RefCell, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::ConstraintKind;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  scan::SysContext,
  source::{MetaSource, schema_pg_oid},
};

/// Maximum derived-OID maps retained across statements on one worker core.
const SHARED_OID_CACHE_CAP: usize = 8;

thread_local! {
  /// Derived-OID maps shared by statements of the same catalog epoch.
  static SHARED_OID_CACHE: RefCell<HashMap<u64, Rc<DerivedOidMap>>> =
    RefCell::new(HashMap::default());
}

/// First identifier handed to a derived catalog object.
pub const OID_START: u32 = 16_384;

/// `(org, database, table OID, slot or column id)`.
type EntityKey = (u64, u64, u32, u32);
/// `(org, database, table OID)`.
type TableKey = (u64, u64, u32);

/// Catalog epoch cached together with its derived OID map.
pub(crate) type EpochOidMap = (u64, Rc<DerivedOidMap>);

/// Derived OIDs keyed by their full entity identity.
#[derive(Debug, Clone, Default)]
pub struct DerivedOidMap {
  attr: HashMap<EntityKey, u32>,
  policy: HashMap<EntityKey, u32>,
  trigger: HashMap<EntityKey, u32>,
  pk_index: HashMap<TableKey, u32>,
  /// Composite `pg_type` row of one table or view, keyed by relation OID.
  rel_type: HashMap<u32, u32>,
  /// Synthetic `_RETURN` rule of one view, keyed by view OID.
  rule: HashMap<u32, u32>,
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

  /// Composite `pg_type.oid` of a table or view (`pg_class.reltype`).
  pub fn rel_type(&self, relation_oid: u32) -> Option<u32> {
    self.rel_type.get(&relation_oid).copied()
  }

  /// OID of the synthetic `_RETURN` rule attached to a view.
  pub fn rule(&self, view_id: u32) -> Option<u32> {
    self.rule.get(&view_id).copied()
  }
}

/// Builds the derived-OID table of every entity the session can see.
pub fn snapshot_oid_map<S: MetaSource>(source: &S, ctx: &SysContext) -> DerivedOidMap {
  let scope_li = ctx.scope_li(source);
  let mut used = reserve_stored_oid_li(source, ctx, &scope_li);
  let mut out = DerivedOidMap::default();
  for (org, db) in &scope_li {
    let db = *db;
    let org = *org;
    let mut table_index = 0;
    while let Some(table) = source.table_at(org, db, table_index) {
      let table_oid = table.meta.pg_oid;
      let rel_type = derived_rel_type(table_oid);
      used.insert(rel_type);
      out.rel_type.insert(table_oid, rel_type);
      for column in &table.meta.column_li {
        if column.dropped || column.default_val.is_none() {
          continue;
        }
        let oid = alloc(&mut used, seed(0x61, table_oid, column.col_id.get()));
        out
          .attr
          .insert((org.get(), db.get(), table_oid, column.col_id.get()), oid);
      }
      for (slot, _) in table.policy_li.iter().enumerate() {
        let slot = slot as u32;
        let oid = alloc(&mut used, seed(0x70, table_oid, slot));
        out
          .policy
          .insert((org.get(), db.get(), table_oid, slot), oid);
      }
      for (slot, _) in table.fk_li.iter().enumerate() {
        let slot = slot as u32;
        let oid = alloc(&mut used, seed(0x74, table_oid, slot));
        out
          .trigger
          .insert((org.get(), db.get(), table_oid, slot), oid);
      }
      if let Some(pk) = table
        .meta
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
        && !table.meta.index_li.iter().any(|idx| {
          idx.name.as_str() == pk.name.as_str()
            || (idx.unique && !pk.col_li.is_empty() && idx.key_col_li == pk.col_li)
        })
      {
        let oid = alloc(&mut used, seed(0x69, table_oid, 0));
        out.pk_index.insert((org.get(), db.get(), table_oid), oid);
      }
      table_index += 1;
    }
    // Views own a composite row type and one `_RETURN` rule each. Both are a
    // pure function of the view OID, and their values join the reserved set so
    // no other derived row reuses them.
    let mut view_index = 0;
    while let Some(view) = source.view_at(org, db, view_index) {
      let view_id = view.view_id;
      let rel_type = derived_rel_type(view_id);
      used.insert(rel_type);
      out.rel_type.insert(view_id, rel_type);
      let rule = derived_rule_oid(view_id);
      used.insert(rule);
      out.rule.insert(view_id, rule);
      view_index += 1;
    }
  }
  out
}

/// Returns the derived-OID map of the current catalog epoch.
///
/// Every virtual view of one statement shares the session context, so the
/// first caller builds the map and later views reuse it. A catalog mutation
/// advances the source epoch and invalidates the cached map.
pub(crate) fn cached_oid_map<S: MetaSource>(ctx: &SysContext, source: &S) -> Rc<DerivedOidMap> {
  let key = oid_cache_key(ctx, source);
  if let Some((cached, map)) = ctx.oid_cache.borrow().as_ref()
    && *cached == key
  {
    return Rc::clone(map);
  }
  if let Some(map) = SHARED_OID_CACHE.with(|cell| cell.borrow().get(&key).cloned()) {
    *ctx.oid_cache.borrow_mut() = Some((key, Rc::clone(&map)));
    return map;
  }
  let map = Rc::new(snapshot_oid_map(source, ctx));
  SHARED_OID_CACHE.with(|cell| {
    let mut cache = cell.borrow_mut();
    if cache.len() >= SHARED_OID_CACHE_CAP
      && !cache.contains_key(&key)
      && let Some(oldest) = cache.keys().next().copied()
    {
      cache.remove(&oldest);
    }
    cache.insert(key, Rc::clone(&map));
  });
  *ctx.oid_cache.borrow_mut() = Some((key, Rc::clone(&map)));
  map
}

/// Hashes the visible scopes and their catalog epochs.
fn oid_cache_key<S: MetaSource>(ctx: &SysContext, source: &S) -> u64 {
  let mut key: u64 = 0xcbf2_9ce4_8422_2325;
  for (org, db) in ctx.scope_li(source) {
    key = mix_u64(key, org.get());
    key = mix_u64(key, db.get());
    key = mix_u64(key, source.catalog_epoch(org, db));
  }
  key
}

fn mix_u64(mut key: u64, value: u64) -> u64 {
  for byte in value.to_le_bytes() {
    key ^= u64::from(byte);
    key = key.wrapping_mul(0x0000_0100_0000_01b3);
  }
  key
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

/// Collects every stored catalog OID that a derived value must not reuse.
fn reserve_stored_oid_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[(OrgId, DatabaseId)],
) -> HashSet<u32> {
  let mut used: HashSet<u32> = HashSet::new();
  let mut seen_org: HashSet<OrgId> = HashSet::new();
  for (org, db) in scope_li {
    let org = *org;
    let db = *db;
    // Organization-wide rows are shared by every visible database of one
    // organization, so scan them once instead of once per database.
    if seen_org.insert(org) {
      let mut db_index = 0;
      while let Some(database) = source.database_at(org, db_index) {
        used.insert(database.pg_oid);
        db_index += 1;
      }
      for role in source.role_li(org) {
        used.insert(role.pg_oid);
      }
    }
    let mut schema_index = 0;
    while let Some(schema) = source.schema_at(org, db, schema_index) {
      used.insert(schema_pg_oid(schema.schema_id));
      schema_index += 1;
    }
    let mut table_index = 0;
    while let Some(table) = source.table_at(org, db, table_index) {
      used.insert(table.meta.pg_oid);
      for index in &table.meta.index_li {
        used.insert(index.pg_oid);
      }
      for constraint in &table.meta.constraint_li {
        used.insert(constraint.pg_oid.get());
      }
      table_index += 1;
    }
    let mut sequence_index = 0;
    while let Some(sequence) = source.sequence_at(org, db, sequence_index) {
      used.insert(sequence.pg_oid.get());
      sequence_index += 1;
    }
    let mut view_index = 0;
    while let Some(view) = source.view_at(org, db, view_index) {
      used.insert(view.view_id);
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
  let _ = ctx;
  used
}

fn seed(tag: u32, left: u32, right: u32) -> u32 {
  let mut raw = [0_u8; 12];
  raw[..4].copy_from_slice(&tag.to_le_bytes());
  raw[4..8].copy_from_slice(&left.to_le_bytes());
  raw[8..].copy_from_slice(&right.to_le_bytes());
  fnv1a(&raw)
}

fn fnv1a(raw: &[u8]) -> u32 {
  let mut hash: u32 = 0x811c_9dc5;
  for byte in raw {
    hash ^= u32::from(*byte);
    hash = hash.wrapping_mul(0x0100_0193);
  }
  hash
}

fn alloc(used: &mut HashSet<u32>, mut oid: u32) -> u32 {
  oid = oid.max(OID_START);
  while !used.insert(oid) {
    oid = oid.checked_add(1).unwrap_or(OID_START);
  }
  oid
}
