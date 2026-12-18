//! Bounded dual-limit org authentication cache with domain-separated
//! generation fencing.
//!
//! One unified LRU holds both `_sys` role/membership snapshots and `_pg`
//! single-database authentication entries. Eviction enforces both an entry-count
//! ceiling and a total-byte ceiling so memory per core stays bounded across
//! high org and database counts. `_sys` and `_pg` invalidation generations
//! stay strictly separate so a database DDL never drops the role graph and a
//! role grant never drops unaffected database entries.

use core::mem::size_of;
use std::rc::Rc;

use anydb_base::{BoundedLru, DatabaseId, OrgId, RoleId};
use anydb_catalog::DatabaseMeta;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use super::{OrgSnapshot, TableAclGrant, normalize_db_name};

/// Default maximum entry count retained in one worker core's `org_cache`.
pub const DEFAULT_ORG_CACHE_ENTRY_CAP: usize = 1_024;
/// Default maximum estimated byte footprint of one worker core's `org_cache`.
pub const DEFAULT_ORG_CACHE_BYTE_CAP: usize = 64 * 1024 * 1024;
/// Bound at which sparse per-org generation maps prune to prevent unbounded growth.
const GEN_TRACK_BOUND: usize = 4_096;

/// Observable sizing and eviction metrics of `org_cache`.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct OrgCacheStat {
  /// Total cached entries across both `_sys` and `_pg` domains.
  pub entry_cnt: usize,
  /// Configured entry-count ceiling.
  pub max_entry_cnt: usize,
  /// Current estimated resident byte total.
  pub byte_cnt: usize,
  /// Configured total-byte ceiling.
  pub max_byte_cnt: usize,
  /// Cached `_sys` role/membership snapshot count.
  pub sys_entry_cnt: usize,
  /// Cached `_pg` database and startup-role entry count.
  pub pg_entry_cnt: usize,
  /// Entries evicted due to entry-count or byte-count limits.
  pub evict_cnt: u64,
  /// Global `_sys` clear generation.
  pub sys_clear_gen: u64,
  /// Global `_pg` clear generation.
  pub pg_clear_gen: u64,
}

/// Cached `_pg` single-database descriptor and `CONNECT` privilege set.
#[derive(Debug)]
pub(crate) struct PgDbAuth {
  /// Database metadata row.
  pub meta: DatabaseMeta,
  /// Roles granted `PRIV_DB_CONNECT` explicitly on this database.
  pub connect_role_set: HashSet<RoleId>,
  /// Estimated resident byte size of this entry.
  pub byte_cnt: usize,
}

impl PgDbAuth {
  /// Constructs a single-database auth entry and computes its byte footprint.
  pub(crate) fn new(meta: DatabaseMeta, grant_li: &[TableAclGrant], connect_priv: u16) -> Self {
    let mut connect_role_set = HashSet::default();
    for grant in grant_li {
      if grant.bits & connect_priv != 0 {
        connect_role_set.insert(grant.role_id);
      }
    }
    let byte_cnt = size_of::<Self>()
      + meta.name.len()
      + meta.datlocale.len()
      + meta.collate.len()
      + meta.ctype.len()
      + connect_role_set.len() * size_of::<RoleId>();
    Self {
      meta,
      connect_role_set,
      byte_cnt,
    }
  }
}

/// Cached `_pg` startup `ALTER ROLE ... SET role` resolution for one `(org, role, scope_db)`.
#[derive(Debug)]
pub(crate) struct PgRoleDefault {
  /// Resolved startup target role id and name, or `None` when unset.
  pub target: Option<(RoleId, LocalHipStr<'static>)>,
  /// `PgAclState::role_default_gen` observed when this entry was populated.
  pub acl_default_gen: u64,
  /// Estimated resident byte size of this entry.
  pub byte_cnt: usize,
}

impl PgRoleDefault {
  /// Constructs one startup-role entry and computes its byte footprint.
  pub(crate) fn new(target: Option<(RoleId, LocalHipStr<'static>)>, acl_default_gen: u64) -> Self {
    let str_len = target.as_ref().map_or(0, |(_, name)| name.len());
    Self {
      target,
      acl_default_gen,
      byte_cnt: size_of::<Self>() + str_len,
    }
  }
}

/// Captured `_sys` invalidation generation before an async control-plane read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SysObserved {
  pub clear_gen: u64,
  pub org_id: OrgId,
  pub org_gen: u64,
}

/// Captured `_pg` invalidation generation before an async catalog read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PgObserved {
  pub clear_gen: u64,
  pub org_id: OrgId,
  pub org_gen: u64,
  pub acl_default_gen: u64,
}

/// Unified key inside `OrgAuthCache`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum OrgCacheKey {
  SysOrg(OrgId),
  PgDb(OrgId, DatabaseId),
  PgRoleDefault(OrgId, RoleId, Option<DatabaseId>),
}

/// Unified value inside `OrgAuthCache`.
#[derive(Clone)]
enum OrgCacheVal {
  SysOrg(Rc<OrgSnapshot>),
  PgDb(Rc<PgDbAuth>),
  PgRoleDefault(Rc<PgRoleDefault>),
}

impl OrgCacheVal {
  #[inline]
  fn byte_cnt(&self) -> usize {
    match self {
      Self::SysOrg(snapshot) => snapshot.byte_cnt(),
      Self::PgDb(db) => db.byte_cnt,
      Self::PgRoleDefault(entry) => entry.byte_cnt,
    }
  }
}

/// Bounded dual-limit cache for `_sys` role graphs and `_pg` single-database auth entries.
pub(crate) struct OrgAuthCache {
  lru: BoundedLru<OrgCacheKey, OrgCacheVal>,
  pg_name_index: HashMap<(OrgId, LocalHipStr<'static>), DatabaseId>,
  max_entry_cnt: usize,
  max_byte_cnt: usize,
  byte_cnt: usize,
  sys_entry_cnt: usize,
  pg_entry_cnt: usize,
  evict_cnt: u64,
  sys_clear_gen: u64,
  pg_clear_gen: u64,
  sys_gen_map: HashMap<OrgId, u64>,
  pg_gen_map: HashMap<OrgId, u64>,
}

impl Default for OrgAuthCache {
  fn default() -> Self {
    Self::new(DEFAULT_ORG_CACHE_ENTRY_CAP, DEFAULT_ORG_CACHE_BYTE_CAP)
  }
}

impl OrgAuthCache {
  /// Builds an empty cache bounded by both entry count and total resident bytes.
  pub(crate) fn new(max_entry_cnt: usize, max_byte_cnt: usize) -> Self {
    Self {
      lru: BoundedLru::with_capacity_clamped(max_entry_cnt.max(1)),
      pg_name_index: HashMap::default(),
      max_entry_cnt,
      max_byte_cnt,
      byte_cnt: 0,
      sys_entry_cnt: 0,
      pg_entry_cnt: 0,
      evict_cnt: 0,
      sys_clear_gen: 0,
      pg_clear_gen: 0,
      sys_gen_map: HashMap::default(),
      pg_gen_map: HashMap::default(),
    }
  }

  /// Updates the entry-count and total-byte ceilings and evicts excess tail entries.
  #[cfg(test)]
  pub(crate) fn set_limit(&mut self, max_entry_cnt: usize, max_byte_cnt: usize) {
    self.max_entry_cnt = max_entry_cnt;
    self.max_byte_cnt = max_byte_cnt;
    if max_entry_cnt > self.lru.capacity() {
      let mut pair_li = Vec::with_capacity(self.lru.len());
      self
        .lru
        .for_each(|k, v| pair_li.push((k.clone(), v.clone())));
      let next_lru = BoundedLru::with_capacity_clamped(max_entry_cnt.max(1));
      for (k, v) in pair_li.into_iter().rev() {
        let _ = next_lru.insert(k, v);
      }
      self.lru = next_lru;
    }
    self.evict_to_fit(0, 0);
  }

  /// Returns current cache sizing, domain counts and generation counters.
  #[cfg(test)]
  pub(crate) fn stat(&self) -> OrgCacheStat {
    OrgCacheStat {
      entry_cnt: self.lru.len(),
      max_entry_cnt: self.max_entry_cnt,
      byte_cnt: self.byte_cnt,
      max_byte_cnt: self.max_byte_cnt,
      sys_entry_cnt: self.sys_entry_cnt,
      pg_entry_cnt: self.pg_entry_cnt,
      evict_cnt: self.evict_cnt,
      sys_clear_gen: self.sys_clear_gen,
      pg_clear_gen: self.pg_clear_gen,
    }
  }

  /// Captures the `_sys` generation of `org_id` prior to an async load.
  #[inline]
  pub(crate) fn observe_sys(&self, org_id: OrgId) -> SysObserved {
    SysObserved {
      clear_gen: self.sys_clear_gen,
      org_id,
      org_gen: self.sys_gen_map.get(&org_id).copied().unwrap_or(0),
    }
  }

  /// Captures the `_pg` generation of `org_id` prior to an async load.
  #[inline]
  pub(crate) fn observe_pg(&self, org_id: OrgId, acl_default_gen: u64) -> PgObserved {
    PgObserved {
      clear_gen: self.pg_clear_gen,
      org_id,
      org_gen: self.pg_gen_map.get(&org_id).copied().unwrap_or(0),
      acl_default_gen,
    }
  }

  /// Whether no `_sys` invalidation arrived since `observed`.
  #[inline]
  pub(crate) fn is_sys_fresh(&self, observed: SysObserved) -> bool {
    self.sys_clear_gen == observed.clear_gen
      && self.sys_gen_map.get(&observed.org_id).copied().unwrap_or(0) == observed.org_gen
  }

  /// Whether no `_pg` database/ACL invalidation arrived since `observed`.
  #[inline]
  pub(crate) fn is_pg_db_fresh(&self, observed: PgObserved) -> bool {
    self.pg_clear_gen == observed.clear_gen
      && self.pg_gen_map.get(&observed.org_id).copied().unwrap_or(0) == observed.org_gen
  }

  /// Whether no `_pg` or local startup-role invalidation arrived since `observed`.
  #[inline]
  pub(crate) fn is_pg_default_fresh(&self, observed: PgObserved, cur_acl_default_gen: u64) -> bool {
    self.is_pg_db_fresh(observed) && cur_acl_default_gen == observed.acl_default_gen
  }

  /// Reads a resident `_sys` snapshot and refreshes LRU recency.
  pub(crate) fn get_sys(&self, org_id: OrgId) -> Option<Rc<OrgSnapshot>> {
    match self.lru.get(&OrgCacheKey::SysOrg(org_id))? {
      OrgCacheVal::SysOrg(snapshot) => Some(snapshot),
      _ => None,
    }
  }

  /// Peeks a resident `_sys` snapshot without mutating LRU recency.
  pub(crate) fn peek_sys(&self, org_id: OrgId) -> Option<Rc<OrgSnapshot>> {
    match self.lru.peek(&OrgCacheKey::SysOrg(org_id))? {
      OrgCacheVal::SysOrg(snapshot) => Some(snapshot),
      _ => None,
    }
  }

  /// Reads a resident `_pg` single-database entry by identifier and refreshes recency.
  pub(crate) fn get_pg_db_by_id(&self, org_id: OrgId, db_id: DatabaseId) -> Option<Rc<PgDbAuth>> {
    match self.lru.get(&OrgCacheKey::PgDb(org_id, db_id))? {
      OrgCacheVal::PgDb(entry) => Some(entry),
      _ => None,
    }
  }

  /// Reads a resident `_pg` single-database entry by normalized name and refreshes recency.
  pub(crate) fn get_pg_db_by_name(
    &mut self,
    org_id: OrgId,
    normalized_name: &str,
  ) -> Option<Rc<PgDbAuth>> {
    let key = (org_id, LocalHipStr::from(normalized_name));
    let db_id = *self.pg_name_index.get(&key)?;
    match self.get_pg_db_by_id(org_id, db_id) {
      Some(entry) if normalize_db_name(entry.meta.name.as_str()) == normalized_name => Some(entry),
      _ => {
        self.pg_name_index.remove(&key);
        None
      }
    }
  }

  /// Reads a resident `_pg` startup role default when `acl_default_gen` still matches.
  pub(crate) fn get_pg_role_default(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    scope_db: Option<DatabaseId>,
    cur_acl_default_gen: u64,
  ) -> Option<Rc<PgRoleDefault>> {
    let key = OrgCacheKey::PgRoleDefault(org_id, role_id, scope_db);
    let entry = match self.lru.get(&key)? {
      OrgCacheVal::PgRoleDefault(entry) => entry,
      _ => return None,
    };
    (entry.acl_default_gen == cur_acl_default_gen).then_some(entry)
  }

  /// Installs a `_sys` snapshot if its pre-read observation is still current.
  pub(crate) fn insert_sys_if_fresh(
    &mut self,
    org_id: OrgId,
    snapshot: Rc<OrgSnapshot>,
    observed: SysObserved,
  ) -> bool {
    if !self.is_sys_fresh(observed) {
      return false;
    }
    self.insert_entry(OrgCacheKey::SysOrg(org_id), OrgCacheVal::SysOrg(snapshot));
    true
  }

  /// Installs a `_pg` database entry if its pre-read observation is still current.
  pub(crate) fn insert_pg_db_if_fresh(
    &mut self,
    org_id: OrgId,
    entry: Rc<PgDbAuth>,
    observed: PgObserved,
  ) -> bool {
    if !self.is_pg_db_fresh(observed) {
      return false;
    }
    let db_id = entry.meta.db_id;
    self.insert_entry(OrgCacheKey::PgDb(org_id, db_id), OrgCacheVal::PgDb(entry));
    true
  }

  /// Installs a `_pg` startup-role entry if its pre-read observation is still current.
  pub(crate) fn insert_pg_role_default_if_fresh(
    &mut self,
    role_id: RoleId,
    scope_db: Option<DatabaseId>,
    entry: Rc<PgRoleDefault>,
    observed: PgObserved,
    cur_acl_default_gen: u64,
  ) -> bool {
    if !self.is_pg_default_fresh(observed, cur_acl_default_gen) {
      return false;
    }
    self.insert_entry(
      OrgCacheKey::PgRoleDefault(observed.org_id, role_id, scope_db),
      OrgCacheVal::PgRoleDefault(entry),
    );
    true
  }

  /// Invalidates only the `_sys` domain of `org_id`, leaving `_pg` entries intact.
  pub(crate) fn invalidate_sys_org(&mut self, org_id: OrgId) {
    Self::bump_gen_map(&mut self.sys_gen_map, &mut self.sys_clear_gen, org_id);
    self.remove_key(&OrgCacheKey::SysOrg(org_id));
  }

  /// Invalidates only one `_pg` database of `org_id`, leaving `_sys` intact.
  pub(crate) fn invalidate_pg_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    Self::bump_gen_map(&mut self.pg_gen_map, &mut self.pg_clear_gen, org_id);
    self.remove_key(&OrgCacheKey::PgDb(org_id, db_id));
  }

  /// Invalidates all `_pg` entries of `org_id`, leaving `_sys` intact.
  pub(crate) fn invalidate_pg_org(&mut self, org_id: OrgId) {
    Self::bump_gen_map(&mut self.pg_gen_map, &mut self.pg_clear_gen, org_id);
    let removed_li = self.lru.remove_where(|key, _| {
      matches!(
        key,
        OrgCacheKey::PgDb(tid, _) | OrgCacheKey::PgRoleDefault(tid, _, _) if *tid == org_id
      )
    });
    for (key, val) in removed_li {
      self.unlink_entry(&key, &val, false);
    }
  }

  /// Drops every entry across both domains and advances both clear generations.
  pub(crate) fn clear_all(&mut self) {
    self.sys_clear_gen = self.sys_clear_gen.saturating_add(1);
    self.pg_clear_gen = self.pg_clear_gen.saturating_add(1);
    self.sys_gen_map.clear();
    self.pg_gen_map.clear();
    self.lru.clear();
    self.pg_name_index.clear();
    self.byte_cnt = 0;
    self.sys_entry_cnt = 0;
    self.pg_entry_cnt = 0;
  }

  /// Advances one domain's per-org generation, pruning the map when bounded.
  fn bump_gen_map(map: &mut HashMap<OrgId, u64>, clear_gen: &mut u64, org_id: OrgId) {
    if map.len() >= GEN_TRACK_BOUND && !map.contains_key(&org_id) {
      map.clear();
      *clear_gen = clear_gen.saturating_add(1);
    }
    let epoch = map.entry(org_id).or_default();
    *epoch = epoch.saturating_add(1);
  }

  /// Inserts one entry while enforcing both `max_entry_cnt` and `max_byte_cnt`.
  fn insert_entry(&mut self, key: OrgCacheKey, val: OrgCacheVal) {
    self.remove_key(&key);
    if let (OrgCacheKey::PgDb(org_id, db_id), OrgCacheVal::PgDb(db)) = (&key, &val) {
      let norm = LocalHipStr::from(normalize_db_name(db.meta.name.as_str()));
      if let Some(&old_db_id) = self.pg_name_index.get(&(*org_id, norm))
        && old_db_id != *db_id
      {
        self.remove_key(&OrgCacheKey::PgDb(*org_id, old_db_id));
      }
    }
    let add_bytes = val.byte_cnt();
    if self.max_entry_cnt == 0 || add_bytes > self.max_byte_cnt {
      return;
    }
    self.evict_to_fit(1, add_bytes);
    if let Some((evicted_key, evicted_val)) = self.lru.insert(key.clone(), val.clone()) {
      self.unlink_entry(&evicted_key, &evicted_val, true);
    }
    self.byte_cnt = self.byte_cnt.saturating_add(add_bytes);
    match (&key, &val) {
      (OrgCacheKey::SysOrg(_), _) => {
        self.sys_entry_cnt = self.sys_entry_cnt.saturating_add(1);
      }
      (OrgCacheKey::PgDb(org_id, db_id), OrgCacheVal::PgDb(db)) => {
        self.pg_entry_cnt = self.pg_entry_cnt.saturating_add(1);
        let norm = LocalHipStr::from(normalize_db_name(db.meta.name.as_str()));
        self.pg_name_index.insert((*org_id, norm), *db_id);
      }
      (OrgCacheKey::PgRoleDefault(..), _) => {
        self.pg_entry_cnt = self.pg_entry_cnt.saturating_add(1);
      }
      _ => {}
    }
  }

  /// Evicts LRU tail entries until adding `(add_entry, add_bytes)` fits both limits.
  fn evict_to_fit(&mut self, add_entry: usize, add_bytes: usize) {
    while self.lru.len().saturating_add(add_entry) > self.max_entry_cnt
      || self.byte_cnt.saturating_add(add_bytes) > self.max_byte_cnt
    {
      let Some((evicted_key, evicted_val)) = self.lru.pop_tail() else {
        break;
      };
      self.unlink_entry(&evicted_key, &evicted_val, true);
    }
  }

  /// Removes one explicit key without counting it as a capacity eviction.
  fn remove_key(&mut self, key: &OrgCacheKey) {
    if let Some(val) = self.lru.remove(key) {
      self.unlink_entry(key, &val, false);
    }
  }

  /// Reconciles byte counters, domain counts and name index after entry removal.
  fn unlink_entry(&mut self, key: &OrgCacheKey, val: &OrgCacheVal, count_evict: bool) {
    self.byte_cnt = self.byte_cnt.saturating_sub(val.byte_cnt());
    if count_evict {
      self.evict_cnt = self.evict_cnt.saturating_add(1);
    }
    match (key, val) {
      (OrgCacheKey::SysOrg(_), _) => {
        self.sys_entry_cnt = self.sys_entry_cnt.saturating_sub(1);
      }
      (OrgCacheKey::PgDb(org_id, db_id), OrgCacheVal::PgDb(db)) => {
        self.pg_entry_cnt = self.pg_entry_cnt.saturating_sub(1);
        let name_key = (
          *org_id,
          LocalHipStr::from(normalize_db_name(db.meta.name.as_str())),
        );
        if self.pg_name_index.get(&name_key) == Some(db_id) {
          self.pg_name_index.remove(&name_key);
        }
      }
      (OrgCacheKey::PgRoleDefault(..), _) => {
        self.pg_entry_cnt = self.pg_entry_cnt.saturating_sub(1);
      }
      _ => {}
    }
  }
}
