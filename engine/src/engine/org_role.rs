//! Principal, PG-extension role, grant, credential, and membership CRUD over `KvRelEngine`.

use anydb_base::{OrgId, RoleId, TimeoutBudget, TimeoutCeiling, now_ms};
use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GrantRow, GrantRowKey, PrincipalMemberRow,
  PrincipalMemberRowKey, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow, PrincipalRowKey,
  ResourceRow, ResourceRowKey,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, EngineId, SchemaId, TenantId};

use super::{org::scan_shard, *};

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Looks up one PG role record by identifier inside `org_id`.
  pub async fn get_role(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Option<PgRoleRecord>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(snap.pg_role_of(role_id).cloned())
  }

  /// Looks up one PG role record by case-folded name inside `org_id`.
  pub async fn get_role_by_name(
    &self,
    org_id: OrgId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<PgRoleRecord>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(
      snap
        .role_li
        .iter()
        .find(|role| role.name.eq_ignore_ascii_case(name))
        .cloned(),
    )
  }

  /// Lists all PG role records belonging to `org_id`.
  pub async fn list_role_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<PgRoleRecord>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(snap.role_li.clone())
  }

  /// Lists all role membership edges belonging to `org_id`.
  pub async fn list_role_member_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<PgRoleMember>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(snap.role_member_li.clone())
  }

  /// Creates one PG role row in `principal`, `principal_pg`, `grant`, and `credential`.
  pub async fn register_role(&self, meta: &PgRoleRecord) -> Result<()> {
    let Some(tenant_id) = TenantId::new(meta.org_id.get()) else {
      return Err(Error::Config(Box::new(String::from(
        "tenant id must not be zero",
      ))));
    };
    let now = now_ms();
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    PrincipalRow::put(&mut txn, &meta.to_principal_row(now)).await?;
    PrincipalPgRow::put(&mut txn, &meta.to_principal_pg_row()).await?;
    if meta.cap_mask.raw() != 0 {
      GrantRow::put(
        &mut txn,
        &GrantRow {
          tenant_id: meta.org_id.get(),
          resource_id: 0,
          principal_id: meta.role_id.get(),
          cap_mask: meta.cap_mask.raw(),
          grantor_id: meta.role_id.get(),
          created_ms: now,
          expires_ms: None,
        },
      )
      .await?;
    }
    if let Some(allowed_db_id) = meta.allowed_db_id {
      GrantRow::put(
        &mut txn,
        &GrantRow {
          tenant_id: meta.org_id.get(),
          resource_id: allowed_db_id.get(),
          principal_id: meta.role_id.get(),
          cap_mask: u64::MAX,
          grantor_id: meta.role_id.get(),
          created_ms: now,
          expires_ms: None,
        },
      )
      .await?;
    }
    if let Some(verifier) = &meta.scram_verifier {
      let cred_id = self.tenant_plane().alloc_global_u8(3).await?;
      CredentialRow::put(
        &mut txn,
        &CredentialRow {
          credential_id: cred_id,
          tenant_id: meta.org_id.get(),
          principal_id: meta.role_id.get(),
          engine_id: EngineId::PG.get(),
          kind: 1,
          cred_key: meta.name.clone(),
          verifier: verifier.clone(),
          created_ms: now,
          expires_ms: None,
          last_used_ms: None,
          disabled: false,
        },
      )
      .await?;
    }
    txn.commit().await?;
    self.invalidate_sys_org_cache(meta.org_id);
    self.forward_org_invalidation(meta.org_id);
    Ok(())
  }

  /// Replaces one role row and updates its credential when supplied.
  pub async fn alter_role(&self, meta: &PgRoleRecord) -> Result<()> {
    self.alter_role_budget(meta, TimeoutBudget::empty()).await
  }

  /// Replaces one role under an explicit statement budget.
  pub async fn alter_role_budget(&self, meta: &PgRoleRecord, _budget: TimeoutBudget) -> Result<()> {
    let Some(tenant_id) = TenantId::new(meta.org_id.get()) else {
      return Err(Error::Config(Box::new(String::from(
        "tenant id must not be zero",
      ))));
    };
    let now = now_ms();
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    PrincipalRow::put(&mut txn, &meta.to_principal_row(now)).await?;
    PrincipalPgRow::put(&mut txn, &meta.to_principal_pg_row()).await?;
    let existing_grants = scan_shard::<GrantRow, _>(&txn, tenant_id).await?;
    for grant in existing_grants {
      if grant.principal_id == meta.role_id.get()
        && grant.resource_id != 0
        && meta
          .allowed_db_id
          .is_none_or(|id| id.get() != grant.resource_id)
      {
        GrantRow::remove(
          &mut txn,
          &GrantRowKey {
            tenant_id: tenant_id.get(),
            resource_id: grant.resource_id,
            principal_id: meta.role_id.get(),
          },
        )
        .await?;
      }
    }
    if let Some(allowed_db_id) = meta.allowed_db_id {
      GrantRow::put(
        &mut txn,
        &GrantRow {
          tenant_id: tenant_id.get(),
          resource_id: allowed_db_id.get(),
          principal_id: meta.role_id.get(),
          cap_mask: u64::MAX,
          grantor_id: meta.role_id.get(),
          created_ms: now,
          expires_ms: None,
        },
      )
      .await?;
    }
    let existing_creds = scan_shard::<CredentialRow, _>(&txn, tenant_id).await?;
    for cred in existing_creds {
      if cred.principal_id == meta.role_id.get() && cred.engine_id == EngineId::PG.get() {
        CredentialRow::remove(
          &mut txn,
          &CredentialRowKey {
            tenant_id: tenant_id.get(),
            credential_id: cred.credential_id,
          },
        )
        .await?;
      }
    }
    if let Some(verifier) = &meta.scram_verifier {
      let cred_id = self.tenant_plane().alloc_global_u8(3).await?;
      CredentialRow::put(
        &mut txn,
        &CredentialRow {
          credential_id: cred_id,
          tenant_id: meta.org_id.get(),
          principal_id: meta.role_id.get(),
          engine_id: EngineId::PG.get(),
          kind: 1,
          cred_key: meta.name.clone(),
          verifier: verifier.clone(),
          created_ms: now,
          expires_ms: None,
          last_used_ms: None,
          disabled: false,
        },
      )
      .await?;
    }
    txn.commit().await?;
    self.invalidate_sys_org_cache(meta.org_id);
    self.forward_org_invalidation(meta.org_id);
    Ok(())
  }

  /// Drops one role and its associated PG, grant, credential, and membership rows.
  pub async fn drop_role(&self, org_id: OrgId, role_id: RoleId) -> Result<()> {
    self
      .drop_role_budget(org_id, role_id, TimeoutBudget::empty())
      .await
  }

  /// Drops one role under an explicit statement budget.
  pub async fn drop_role_budget(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(());
    };
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    PrincipalPgRow::remove(
      &mut txn,
      &PrincipalPgRowKey {
        tenant_id: tenant_id.get(),
        principal_id: role_id.get(),
      },
    )
    .await?;
    for member in scan_shard::<PrincipalMemberRow, _>(&txn, tenant_id).await? {
      if member.role_id == role_id.get() || member.member_id == role_id.get() {
        PrincipalMemberRow::remove(
          &mut txn,
          &PrincipalMemberRowKey {
            tenant_id: tenant_id.get(),
            role_id: member.role_id,
            member_id: member.member_id,
          },
        )
        .await?;
      }
    }
    let mut has_cross_engine = false;
    for cred in scan_shard::<CredentialRow, _>(&txn, tenant_id).await? {
      if cred.principal_id == role_id.get() {
        if cred.engine_id == EngineId::PG.get() {
          CredentialRow::remove(
            &mut txn,
            &CredentialRowKey {
              tenant_id: tenant_id.get(),
              credential_id: cred.credential_id,
            },
          )
          .await?;
        } else {
          has_cross_engine = true;
        }
      }
    }
    let mut cap_grant_li = Vec::new();
    for grant in scan_shard::<GrantRow, _>(&txn, tenant_id).await? {
      if grant.principal_id != role_id.get() {
        continue;
      }
      if grant.resource_id == 0 {
        cap_grant_li.push(grant);
        continue;
      }
      let resource = ResourceRow::get(
        &txn,
        &ResourceRowKey {
          tenant_id: tenant_id.get(),
          resource_id: grant.resource_id,
        },
      )
      .await?;
      if resource.is_some_and(|res| res.engine_id != EngineId::PG.get()) {
        has_cross_engine = true;
      } else {
        GrantRow::remove(
          &mut txn,
          &GrantRowKey {
            tenant_id: tenant_id.get(),
            resource_id: grant.resource_id,
            principal_id: grant.principal_id,
          },
        )
        .await?;
      }
    }
    if !has_cross_engine {
      for grant in cap_grant_li {
        GrantRow::remove(
          &mut txn,
          &GrantRowKey {
            tenant_id: tenant_id.get(),
            resource_id: grant.resource_id,
            principal_id: grant.principal_id,
          },
        )
        .await?;
      }
      PrincipalRow::remove(
        &mut txn,
        &PrincipalRowKey {
          tenant_id: tenant_id.get(),
          principal_id: role_id.get(),
        },
      )
      .await?;
    }
    txn.commit().await?;
    self.invalidate_sys_org_cache(org_id);
    self.forward_org_invalidation(org_id);
    Ok(())
  }

  /// Grants one role to a member inside `principal_member`.
  pub async fn grant_role_member(
    &self,
    member: &PgRoleMember,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(tenant_id) = TenantId::new(member.org_id.get()) else {
      return Err(Error::Config(Box::new(String::from(
        "tenant id must not be zero",
      ))));
    };
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalMemberRow::TABLE,
      )
      .await?;
    PrincipalMemberRow::put(
      &mut txn,
      &PrincipalMemberRow {
        tenant_id: tenant_id.get(),
        role_id: member.role_id.get(),
        member_id: member.member_id.get(),
        grantor_id: member.grantor_id.get(),
        created_ms: now_ms(),
      },
    )
    .await?;
    txn.commit().await?;
    self.invalidate_sys_org_cache(member.org_id);
    self.forward_org_invalidation(member.org_id);
    Ok(())
  }

  /// Revokes one role membership edge.
  pub async fn revoke_role_member(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    member_id: RoleId,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(());
    };
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalMemberRow::TABLE,
      )
      .await?;
    PrincipalMemberRow::remove(
      &mut txn,
      &PrincipalMemberRowKey {
        tenant_id: tenant_id.get(),
        role_id: role_id.get(),
        member_id: member_id.get(),
      },
    )
    .await?;
    txn.commit().await?;
    self.invalidate_sys_org_cache(org_id);
    self.forward_org_invalidation(org_id);
    Ok(())
  }

  /// Creates one login role.
  pub async fn create_role(&self, spec: CreateRoleSpec<'_>) -> Result<PgRoleRecord> {
    self.create_role_budget(spec, TimeoutBudget::empty()).await
  }

  /// Creates one role with a preallocated [`RoleId`].
  pub(crate) async fn create_role_with_id(
    &self,
    spec: CreateRoleSpec<'_>,
    role_id: RoleId,
  ) -> Result<PgRoleRecord> {
    self
      .create_role_budget_inner(spec, Some(role_id), TimeoutBudget::empty())
      .await
  }

  /// Creates one login role under an explicit statement budget.
  pub async fn create_role_budget(
    &self,
    spec: CreateRoleSpec<'_>,
    budget: TimeoutBudget,
  ) -> Result<PgRoleRecord> {
    self.create_role_budget_inner(spec, None, budget).await
  }

  async fn create_role_budget_inner(
    &self,
    spec: CreateRoleSpec<'_>,
    preset_id: Option<RoleId>,
    budget: TimeoutBudget,
  ) -> Result<PgRoleRecord> {
    let CreateRoleSpec {
      org_id,
      allowed_db_id,
      name,
      superuser,
      cap_mask,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      scram_verifier,
    } = spec;
    let role_id = if let Some(existing) = self.get_role_by_name(org_id, name, budget).await? {
      existing.role_id
    } else if let Some(id) = preset_id {
      id
    } else {
      let id = self.tenant_plane().alloc_global_u8(2).await?;
      RoleId::new(id)
    };
    let now = now_ms();
    let meta = PgRoleRecord {
      role_id,
      org_id,
      pg_oid: seed_oid(name),
      name: name.to_owned(),
      superuser,
      cap_mask: if superuser { CapMask::ALL } else { cap_mask },
      allowed_db_id,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
      disabled: false,
      frozen: false,
      scram_verifier,
      created_ms: now,
      updated_ms: now,
    };
    self.register_role(&meta).await?;
    Ok(meta)
  }
}
