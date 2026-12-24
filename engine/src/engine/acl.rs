//! In-memory PostgreSQL object ACLs, object owners, default privileges, and startup role defaults.

use core::hash::Hasher;

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId};
use anydb_plan::resolve_role_member;
use anydb_spi_kv::KvStore;
use hipstr::LocalHipStr;
use ihash::{HashMap, IHasher};

use super::{EngineCtx, acl_types::*, catalog_view::EmbedCatalog};

mod default_priv;

/// `(grantee, grantor) -> (bits, grant_option_bits)`.
type GrantMap = HashMap<(RoleId, RoleId), (u16, u16)>;
/// `(owner, schema, object kind, grantee) -> bits`.
type DefaultAclMap = HashMap<(RoleId, SchemaId, u8, RoleId), u16>;
/// `(role, database scope) -> (target role, target name)`.
type RoleDefaultMap = HashMap<(RoleId, Option<DatabaseId>), (RoleId, LocalHipStr<'static>)>;

/// Explicit grants and marker of one non-table object.
#[derive(Debug, Default)]
struct ObjAclEntry {
  grants: GrantMap,
  explicit: bool,
}

/// ACL state belonging to exactly one `(OrgId, DatabaseId)` domain.
#[derive(Debug, Default)]
struct DbAclDomain {
  strict: bool,
  table_acl: HashMap<TableId, GrantMap>,
  obj_acl: HashMap<(ObjAclKind, u64), ObjAclEntry>,
  obj_owner: HashMap<(ObjAclKind, u64), RoleId>,
  default_acl: DefaultAclMap,
}

impl DbAclDomain {
  /// Builds one grant map from persisted grants, keeping only non-zero bits.
  fn grant_map_of(grant_li: &[TableAclGrant]) -> GrantMap {
    let mut map = GrantMap::default();
    for grant in grant_li {
      if grant.bits != 0 {
        map.insert(
          (grant.role_id, grant.grantor),
          (grant.bits, grant.grant_option_bits & grant.bits),
        );
      }
    }
    map
  }

  /// Builds one grant list from a stored grant map.
  fn grant_li_of(grants: &GrantMap) -> Vec<TableAclGrant> {
    grants
      .iter()
      .filter(|(_, (bits, _))| *bits != 0)
      .map(
        |((role_id, grantor), &(bits, grant_option_bits))| TableAclGrant {
          role_id: *role_id,
          bits,
          grant_option_bits,
          grantor: *grantor,
        },
      )
      .collect()
  }

  /// Returns the stored grants of one non-table object.
  fn obj_entry(&self, kind: ObjAclKind, obj_id: u64) -> Option<&ObjAclEntry> {
    self.obj_acl.get(&(kind, obj_id))
  }
}

/// Content fingerprint of the role and membership graph in one catalog snapshot.
///
/// Both lists are count-prefixed and every name is length-prefixed, so neither
/// a list boundary nor a name boundary can collide with another one.
fn role_graph_sig(catalog: &EmbedCatalog) -> u64 {
  let mut hasher = IHasher::new();
  hasher.write_usize(catalog.role_li.len());
  for role in &catalog.role_li {
    hasher.write_u64(role.role_id.get());
    hash_name(&mut hasher, role.name.as_bytes());
  }
  hasher.write_usize(catalog.role_member_li.len());
  for (granted, member) in &catalog.role_member_li {
    hash_name(&mut hasher, granted.as_bytes());
    hash_name(&mut hasher, member.as_bytes());
  }
  hasher.finish()
}

/// Feeds one variable-length name with its length prefix.
fn hash_name(hasher: &mut IHasher, name: &[u8]) {
  hasher.write_usize(name.len());
  hasher.write(name);
}

/// Per-core ACL, object-owner, default-privilege, and default-role table.
#[derive(Debug, Default)]
pub struct PgAclState {
  domain_map: HashMap<(OrgId, DatabaseId), DbAclDomain>,
  role_default_role: HashMap<OrgId, RoleDefaultMap>,
  role_default_gen: HashMap<OrgId, u64>,
  role_closure: HashMap<(OrgId, RoleId), Vec<RoleId>>,
  role_closure_sig: HashMap<OrgId, u64>,
  epoch: u64,
}

impl PgAclState {
  /// Monotonic per-core generation bumped on any ACL, owner, or default-privilege change.
  #[inline]
  pub(crate) fn epoch(&self) -> u64 {
    self.epoch
  }

  /// Advances the ACL generation so derived sysview snapshots invalidate.
  #[inline]
  pub(super) fn bump_epoch(&mut self) {
    self.epoch = self.epoch.wrapping_add(1);
  }

  /// Returns the ACL domain of one `(org_id, db_id)`, creating it on demand.
  fn domain_mut(&mut self, org_id: OrgId, db_id: DatabaseId) -> &mut DbAclDomain {
    self.domain_map.entry((org_id, db_id)).or_default()
  }

  /// Returns the ACL domain of one `(org_id, db_id)` if present.
  fn domain(&self, org_id: OrgId, db_id: DatabaseId) -> Option<&DbAclDomain> {
    self.domain_map.get(&(org_id, db_id))
  }

  /// Returns whether explicit ACL enforcement is active for `(org_id, db_id)`.
  pub(crate) fn is_db_acl_strict(&self, org_id: OrgId, db_id: DatabaseId) -> bool {
    self
      .domain(org_id, db_id)
      .is_some_and(|domain| domain.strict)
  }

  /// Enables strict table ACL enforcement for `(org_id, db_id)`.
  pub(crate) fn mark_db_strict(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self.bump_epoch();
    self.domain_mut(org_id, db_id).strict = true;
  }

  /// Replaces the full grant list for `table_id`.
  pub(crate) fn set_table_acl(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
    grant_li: &[TableAclGrant],
  ) {
    self.bump_epoch();
    let grants = DbAclDomain::grant_map_of(grant_li);
    let domain = self.domain_mut(org_id, db_id);
    if grants.is_empty() {
      domain.table_acl.remove(&table_id);
    } else {
      domain.table_acl.insert(table_id, grants);
    }
  }

  /// Returns all privilege bits granted on `table_id` to `role_id`.
  pub(crate) fn table_priv_bits(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
  ) -> u16 {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.table_acl.get(&table_id))
      .map_or(0, |grants| {
        grants
          .iter()
          .filter(|((grantee, _), _)| *grantee == role_id)
          .fold(0_u16, |acc, (_, (bits, _))| acc | *bits)
      })
  }

  /// Returns all grant-option bits granted on `table_id` to `role_id`.
  pub(crate) fn table_grant_option_bits(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
  ) -> u16 {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.table_acl.get(&table_id))
      .map_or(0, |grants| {
        grants
          .iter()
          .filter(|((grantee, _), _)| *grantee == role_id)
          .fold(0_u16, |acc, (_, (_, opt))| acc | *opt)
      })
  }

  /// Returns aggregated `(role_id, bits)` entries for `table_id` inside one database.
  pub(crate) fn table_acl_entry_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Vec<(RoleId, u16)> {
    let Some(grants) = self
      .domain(org_id, db_id)
      .and_then(|domain| domain.table_acl.get(&table_id))
    else {
      return Vec::new();
    };
    let mut bit_by_role: HashMap<RoleId, u16> = HashMap::default();
    for ((role_id, _), &(bits, _)) in grants {
      if bits != 0 {
        *bit_by_role.entry(*role_id).or_default() |= bits;
      }
    }
    bit_by_role.into_iter().collect()
  }

  /// Returns every full `(grantee, bits, grant_option_bits, grantor)` grant of `table_id`.
  pub(crate) fn table_acl_grant_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Vec<TableAclGrant> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.table_acl.get(&table_id))
      .map_or_else(Vec::new, DbAclDomain::grant_li_of)
  }

  /// Drops every ACL entry attached to `table_id`.
  pub(crate) fn drop_table_acl(&mut self, org_id: OrgId, db_id: DatabaseId, table_id: TableId) {
    self.bump_epoch();
    if let Some(domain) = self.domain_map.get_mut(&(org_id, db_id)) {
      domain.table_acl.remove(&table_id);
    }
  }

  /// Replaces the full grant list for non-table object `target`.
  pub(crate) fn set_obj_acl(
    &mut self,
    target: ObjAclTarget,
    grant_li: &[TableAclGrant],
    explicit: bool,
  ) {
    self.bump_epoch();
    let ObjAclTarget {
      org_id,
      db_id,
      kind,
      obj_id,
    } = target;
    let domain = self.domain_mut(org_id, db_id);
    if !explicit && grant_li.is_empty() {
      domain.obj_acl.remove(&(kind, obj_id));
      return;
    }
    domain.obj_acl.insert(
      (kind, obj_id),
      ObjAclEntry {
        grants: DbAclDomain::grant_map_of(grant_li),
        explicit: true,
      },
    );
  }

  /// Drops all ACL entries and explicit markers of `(kind, obj_id)`.
  pub(crate) fn drop_obj_acl(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) {
    self.bump_epoch();
    if let Some(domain) = self.domain_map.get_mut(&(org_id, db_id)) {
      domain.obj_acl.remove(&(kind, obj_id));
    }
  }

  /// Whether an explicit ACL record exists for `(kind, obj_id)`.
  pub(crate) fn has_obj_acl(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) -> bool {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.obj_entry(kind, obj_id))
      .is_some_and(|entry| entry.explicit)
  }

  /// Returns granted bits for `role_id` on non-table object `(kind, obj_id)`.
  pub(crate) fn obj_priv_bits(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
    role_id: RoleId,
  ) -> u16 {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.obj_entry(kind, obj_id))
      .map_or(0, |entry| {
        entry
          .grants
          .iter()
          .filter(|((grantee, _), _)| *grantee == role_id)
          .fold(0_u16, |acc, (_, (bits, _))| acc | *bits)
      })
  }

  /// Returns grant-option bits for `role_id` on non-table object `(kind, obj_id)`.
  pub(crate) fn obj_grant_option_bits(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
    role_id: RoleId,
  ) -> u16 {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.obj_entry(kind, obj_id))
      .map_or(0, |entry| {
        entry
          .grants
          .iter()
          .filter(|((grantee, _), _)| *grantee == role_id)
          .fold(0_u16, |acc, (_, (_, opt))| acc | *opt)
      })
  }

  /// Returns every full grant of non-table object `(kind, obj_id)`.
  pub(crate) fn obj_acl_grant_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) -> Vec<TableAclGrant> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.obj_entry(kind, obj_id))
      .map_or_else(Vec::new, |entry| DbAclDomain::grant_li_of(&entry.grants))
  }

  /// Returns every non-table object ACL payload of one database (excluding `Database` entries).
  pub(crate) fn db_obj_acl_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<ObjAclPayload> {
    let Some(domain) = self.domain(org_id, db_id) else {
      return Vec::new();
    };
    domain
      .obj_acl
      .iter()
      .filter(|((kind, _), entry)| *kind != ObjAclKind::Database && entry.explicit)
      .map(|((kind, obj_id), entry)| ObjAclPayload {
        kind: *kind,
        obj_id: *obj_id,
        grant_li: DbAclDomain::grant_li_of(&entry.grants),
      })
      .collect()
  }

  /// Records the owner of non-table object `(kind, obj_id)`.
  pub(crate) fn set_obj_owner(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
    owner: RoleId,
  ) {
    self.bump_epoch();
    self
      .domain_mut(org_id, db_id)
      .obj_owner
      .insert((kind, obj_id), owner);
  }

  /// Drops the explicit owner of non-table object `(kind, obj_id)`.
  pub(crate) fn drop_obj_owner(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) {
    self.bump_epoch();
    if let Some(domain) = self.domain_map.get_mut(&(org_id, db_id)) {
      domain.obj_owner.remove(&(kind, obj_id));
    }
  }

  /// Returns the explicit owner of non-table object `(kind, obj_id)`, if recorded.
  pub(crate) fn obj_owner(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) -> Option<RoleId> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.obj_owner.get(&(kind, obj_id)))
      .copied()
  }

  /// Returns every explicit object owner recorded in `db_id`.
  pub(crate) fn db_obj_owner_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<ObjOwnerPayload> {
    let Some(domain) = self.domain(org_id, db_id) else {
      return Vec::new();
    };
    domain
      .obj_owner
      .iter()
      .map(|((kind, obj_id), &owner_role_id)| ObjOwnerPayload {
        kind: *kind,
        obj_id: *obj_id,
        owner_role_id,
      })
      .collect()
  }

  /// Builds one database ACL domain from persisted rows of exactly `(org_id, db_id)`.
  fn build_db_domain(org_id: OrgId, db_id: DatabaseId, loaded: &LoadedAclState) -> DbAclDomain {
    let mut domain = DbAclDomain {
      strict: loaded.strict_db_li.contains(&(org_id, db_id)),
      ..DbAclDomain::default()
    };
    for (tid, db, item) in &loaded.table_acl_li {
      if *tid == org_id && *db == db_id {
        let grants = DbAclDomain::grant_map_of(&item.grant_li);
        if !grants.is_empty() {
          domain.table_acl.insert(item.table_id, grants);
        }
      }
    }
    for (tid, db, item) in &loaded.obj_acl_li {
      if *tid == org_id && *db == db_id && item.kind != ObjAclKind::Database {
        domain.obj_acl.insert(
          (item.kind, item.obj_id),
          ObjAclEntry {
            grants: DbAclDomain::grant_map_of(&item.grant_li),
            explicit: true,
          },
        );
      }
    }
    for (tid, db, item) in &loaded.obj_owner_li {
      if *tid == org_id && *db == db_id {
        domain
          .obj_owner
          .insert((item.kind, item.obj_id), item.owner_role_id);
      }
    }
    for (tid, db, item) in &loaded.default_acl_li {
      if *tid == org_id && *db == db_id && item.bits != 0 {
        domain.default_acl.insert(
          (
            item.owner_id,
            item.schema_id,
            item.obj_kind,
            item.grantee_id,
          ),
          item.bits,
        );
      }
    }
    domain
  }

  /// Applies the database ACL objects stored under the reserved org namespace.
  fn apply_org_db_acl_loaded(&mut self, org_id: OrgId, loaded: &LoadedAclState) {
    for ((org, _), domain) in &mut self.domain_map {
      if *org == org_id {
        domain
          .obj_acl
          .retain(|(kind, _), _| *kind != ObjAclKind::Database);
      }
    }
    for (tid, db, item) in &loaded.obj_acl_li {
      if *tid == org_id && item.kind == ObjAclKind::Database {
        let scope_db = *db;
        self.domain_mut(org_id, scope_db).obj_acl.insert(
          (ObjAclKind::Database, item.obj_id),
          ObjAclEntry {
            grants: DbAclDomain::grant_map_of(&item.grant_li),
            explicit: true,
          },
        );
      }
    }
  }

  /// Applies the org-level role defaults loaded from storage.
  fn apply_org_role_defaults_loaded(&mut self, org_id: OrgId, loaded: &LoadedAclState) {
    let mut map = RoleDefaultMap::default();
    for (tid, item) in &loaded.role_default_li {
      if *tid == org_id {
        map.insert(
          (item.role_id, item.db_id),
          (
            item.target_role_id,
            LocalHipStr::from(item.target_name.as_str()),
          ),
        );
      }
    }
    if map.is_empty() {
      self.role_default_role.remove(&org_id);
    } else {
      self.role_default_role.insert(org_id, map);
    }
    self.bump_role_default_gen(org_id);
  }

  /// Replaces one database's ACL state from a scoped lazy load.
  pub(crate) fn apply_db_loaded(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    loaded: &LoadedAclState,
  ) {
    self.bump_epoch();
    let domain = Self::build_db_domain(org_id, db_id, loaded);
    self.domain_map.insert((org_id, db_id), domain);
    self.apply_org_db_acl_loaded(org_id, loaded);
    self.apply_org_role_defaults_loaded(org_id, loaded);
    self.invalidate_role_closure(org_id);
  }

  /// Replaces one database's ACL objects from a schema-zero incremental refresh.
  ///
  /// Org-level database ACLs and startup role defaults live in the reserved
  /// `(org_id, 0, 0)` namespace and are preserved by this database-scoped refresh.
  pub(crate) fn apply_db_acl_schema_loaded(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    loaded: &LoadedAclState,
  ) {
    self.bump_epoch();
    let mut domain = Self::build_db_domain(org_id, db_id, loaded);
    if let Some(old) = self.domain_map.get(&(org_id, db_id)) {
      for ((kind, obj_id), entry) in &old.obj_acl {
        if *kind == ObjAclKind::Database {
          domain.obj_acl.insert(
            (*kind, *obj_id),
            ObjAclEntry {
              grants: entry.grants.clone(),
              explicit: entry.explicit,
            },
          );
        }
      }
    }
    self.domain_map.insert((org_id, db_id), domain);
  }

  /// Replaces org-level database ACLs and startup role defaults from the
  /// reserved `(org_id, 0, 0)` namespace.
  pub(crate) fn apply_org_acl_loaded(&mut self, org_id: OrgId, loaded: &LoadedAclState) {
    self.bump_epoch();
    self.apply_org_db_acl_loaded(org_id, loaded);
    self.apply_org_role_defaults_loaded(org_id, loaded);
  }

  /// Returns the effective role closure of one caller.
  ///
  /// The closure contains the login role, every transitively inherited role
  /// from the catalog snapshot, and `PUBLIC`. Results are cached per org and
  /// role until an org or ACL invalidation drops them.
  pub(crate) fn effective_role_li(
    &mut self,
    org_id: OrgId,
    role_id: RoleId,
    role_name: &str,
    catalog: Option<&EmbedCatalog>,
  ) -> Vec<RoleId> {
    let Some(catalog) = catalog else {
      return vec![role_id, PUBLIC_ROLE_ID];
    };
    let sig = role_graph_sig(catalog);
    if self.role_closure_sig.get(&org_id).copied() != Some(sig) {
      self.role_closure.retain(|(org, _), _| *org != org_id);
      self.role_closure_sig.insert(org_id, sig);
    }
    if let Some(cached) = self.role_closure.get(&(org_id, role_id)) {
      return cached.clone();
    }
    let mut out = Vec::with_capacity(4);
    out.push(role_id);
    for role in &catalog.role_li {
      if role.role_id != role_id
        && resolve_role_member(&catalog.role_member_li, role_name, role.name.as_str())
      {
        out.push(role.role_id);
      }
    }
    out.push(PUBLIC_ROLE_ID);
    self.role_closure.insert((org_id, role_id), out.clone());
    out
  }

  /// Drops every cached role closure of one org.
  pub(crate) fn invalidate_role_closure(&mut self, org_id: OrgId) {
    self.role_closure.retain(|(org, _), _| *org != org_id);
    self.role_closure_sig.remove(&org_id);
  }

  /// Drops every cached ACL domain, role default and role closure owned by `org_id`.
  pub(crate) fn clear_org(&mut self, org_id: OrgId) {
    self.bump_epoch();
    self.domain_map.retain(|(org, _), _| *org != org_id);
    self.clear_org_role_default(org_id);
    self.invalidate_role_closure(org_id);
  }

  /// Drops every cached role closure after a full invalidation.
  pub(crate) fn clear_role_closure(&mut self) {
    self.role_closure.clear();
    self.role_closure_sig.clear();
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Whether explicit table ACL enforcement is active for one database.
  #[inline]
  pub(crate) fn db_acl_strict(&self, org_id: OrgId, db_id: DatabaseId) -> bool {
    self.catalog.acl.borrow().is_db_acl_strict(org_id, db_id)
  }
}
