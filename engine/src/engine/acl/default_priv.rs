use super::*;

impl PgAclState {
  /// Returns stored default privilege bits for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn default_priv_bits(&self, req: DefaultAclKey) -> u16 {
    self
      .domain(req.org_id, req.db_id)
      .and_then(|domain| {
        domain
          .default_acl
          .get(&(req.owner_id, req.schema_id, req.obj_kind, req.grantee_id))
      })
      .copied()
      .unwrap_or(0)
  }

  /// Grants default privileges for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn grant_default_priv(&mut self, req: DefaultAclKey, bits: u16) -> u16 {
    self.bump_epoch();
    let key = (req.owner_id, req.schema_id, req.obj_kind, req.grantee_id);
    let entry = self
      .domain_mut(req.org_id, req.db_id)
      .default_acl
      .entry(key)
      .or_insert(0);
    *entry |= bits;
    *entry
  }

  /// Revokes default privileges for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn revoke_default_priv(&mut self, req: DefaultAclKey, bits: u16) -> u16 {
    self.bump_epoch();
    let key = (req.owner_id, req.schema_id, req.obj_kind, req.grantee_id);
    let Some(domain) = self.domain_map.get_mut(&(req.org_id, req.db_id)) else {
      return 0;
    };
    let Some(entry) = domain.default_acl.get_mut(&key) else {
      return 0;
    };
    *entry &= !bits;
    let remaining = *entry;
    if remaining == 0 {
      domain.default_acl.remove(&key);
    }
    remaining
  }

  /// Returns matching default `(grantee_id, bits)` entries for `obj_kind` (`0` = table, `1` = seq).
  pub(crate) fn matching_default_grantee_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    owner_id: RoleId,
    schema_id: SchemaId,
    obj_kind: u8,
  ) -> Vec<(RoleId, u16)> {
    let Some(domain) = self.domain(org_id, db_id) else {
      return Vec::new();
    };
    domain
      .default_acl
      .iter()
      .filter(|((owner, schema, kind, _), bits)| {
        *owner == owner_id && *schema == schema_id && *kind == obj_kind && **bits != 0
      })
      .map(|((_, _, _, grantee), bits)| (*grantee, *bits))
      .collect()
  }

  /// Returns matching default table `(grantee_id, bits)` entries for newly created tables.
  pub(crate) fn matching_default_table_grantee_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    owner_id: RoleId,
    schema_id: SchemaId,
  ) -> Vec<(RoleId, u16)> {
    self.matching_default_grantee_li(org_id, db_id, owner_id, schema_id, 0)
  }

  /// Returns every default ACL entry configured inside `db_id`.
  pub(crate) fn default_acl_entry_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Vec<DefaultAclPayload> {
    let Some(domain) = self.domain(org_id, db_id) else {
      return Vec::new();
    };
    domain
      .default_acl
      .iter()
      .filter(|(_, bits)| **bits != 0)
      .map(
        |((owner_id, schema_id, obj_kind, grantee_id), bits)| DefaultAclPayload {
          owner_id: *owner_id,
          schema_id: *schema_id,
          obj_kind: *obj_kind,
          grantee_id: *grantee_id,
          bits: *bits,
        },
      )
      .collect()
  }

  /// Advances the local startup-role generation of `org_id`.
  pub(super) fn bump_role_default_gen(&mut self, org_id: OrgId) {
    let epoch = self.role_default_gen.entry(org_id).or_default();
    *epoch = epoch.saturating_add(1);
  }

  /// Current local startup-role generation of `org_id`.
  pub(crate) fn role_default_gen(&self, org_id: OrgId) -> u64 {
    self.role_default_gen.get(&org_id).copied().unwrap_or(0)
  }

  /// Sets the persisted startup `SET role` target of `role_id`.
  pub(crate) fn set_role_default_role(
    &mut self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: Option<DatabaseId>,
    target_role_id: RoleId,
    target_name: impl Into<LocalHipStr<'static>>,
  ) {
    self.bump_role_default_gen(org_id);
    self
      .role_default_role
      .entry(org_id)
      .or_default()
      .insert((role_id, db_id), (target_role_id, target_name.into()));
  }

  /// Clears the persisted startup `SET role` target of `role_id`.
  pub(crate) fn clear_role_default_role(
    &mut self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: Option<DatabaseId>,
  ) {
    self.bump_role_default_gen(org_id);
    if let Some(map) = self.role_default_role.get_mut(&org_id) {
      map.remove(&(role_id, db_id));
    }
  }

  /// Synchronizes one startup `SET role` entry loaded from storage without
  /// bumping the local DDL mutation generation.
  pub(crate) fn sync_role_default_role(
    &mut self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: Option<DatabaseId>,
    target: Option<(RoleId, LocalHipStr<'static>)>,
  ) {
    let map = self.role_default_role.entry(org_id).or_default();
    match target {
      Some(val) => {
        map.insert((role_id, db_id), val);
      }
      None => {
        map.remove(&(role_id, db_id));
      }
    }
  }

  /// Drops every cached startup `SET role` entry of `org_id`.
  pub(crate) fn clear_org_role_default(&mut self, org_id: OrgId) {
    self.bump_role_default_gen(org_id);
    self.role_default_role.remove(&org_id);
  }

  /// Returns the persisted startup `SET role` target of `role_id` in `db_id`.
  pub(crate) fn role_default_role(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: DatabaseId,
  ) -> Option<(RoleId, LocalHipStr<'static>)> {
    let map = self.role_default_role.get(&org_id)?;
    map
      .get(&(role_id, Some(db_id)))
      .or_else(|| map.get(&(role_id, None)))
      .map(|(id, name)| (*id, name.clone()))
  }

  /// Drops all ACL and default-privilege entries belonging to one database.
  pub(crate) fn clear_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self.bump_epoch();
    self.domain_map.remove(&(org_id, db_id));
    if let Some(map) = self.role_default_role.get_mut(&org_id) {
      map.retain(|(_, scope_db), _| *scope_db != Some(db_id));
    }
    self.bump_role_default_gen(org_id);
  }
}
