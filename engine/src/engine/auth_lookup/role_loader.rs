//! Index-targeted single-role and name-lookup helpers for `_sys` authentication.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GrantRow, GrantRowKey, PrincipalMemberRow,
  PrincipalMemberRowKey, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow, PrincipalRowKey,
  TenantRow, TenantRowKey,
};
use anydb_spi_kv::{KeyRange as KvKeyRange, KvStore};
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, Datum, EngineId, IndexId, SchemaId, TableId, TenantId,
};
use anydb_store::{KvRelEngine, encode_spi_key_col};
use ihash::{HashMap, HashSet};
use ordkey::prefix_end;

use super::{
  cache::{scan_tenant_table, tenant_meta_from_row},
  snapshot::{OrgSnapshot, PgDbGrant, PgRoleMember, PgRoleRecord},
};
use crate::{
  Error as RuntimeError, Result as RuntimeResult,
  engine::{EngineCtx, seed_oid},
};

const ROLE_SCAN_LIMIT: usize = 4_096;

fn sys_shard_index_prefix(tenant_id: TenantId, table: TableId, index: IndexId, tag: u8) -> Vec<u8> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut buf = Vec::with_capacity(2 + shard.as_slice().len() + 8 + 1 + 8 + 1);
  buf.push(b's');
  buf.push(u8::try_from(shard.as_slice().len()).unwrap_or(8));
  buf.extend_from_slice(shard.as_slice());
  buf.extend_from_slice(&table.get().to_be_bytes());
  buf.push(b'i');
  buf.extend_from_slice(&index.get().to_be_bytes());
  buf.push(tag);
  buf
}

fn sys_unique_index_key(
  tenant_id: TenantId,
  table: TableId,
  index: IndexId,
  col_li: &[Datum<'_>],
) -> Vec<u8> {
  let mut buf = sys_shard_index_prefix(tenant_id, table, index, b'u');
  encode_spi_key_col(col_li, &mut buf);
  buf
}

fn sys_non_unique_index_prefix(
  tenant_id: TenantId,
  table: TableId,
  index: IndexId,
  col_li: &[Datum<'_>],
) -> Vec<u8> {
  let mut buf = sys_shard_index_prefix(tenant_id, table, index, b'n');
  encode_spi_key_col(col_li, &mut buf);
  buf.push(0);
  buf
}

fn extract_non_unique_handle(prefix_len: usize, key: &[u8]) -> Option<&[u8]> {
  let tail = key.get(prefix_len..)?;
  let split = tail.len().checked_sub(4)?;
  let len_raw: [u8; 4] = tail.get(split..)?.try_into().ok()?;
  let handle_len = u32::from_be_bytes(len_raw) as usize;
  let handle = tail.get(..split)?;
  (handle.len() == handle_len).then_some(handle)
}

async fn scan_sys_non_unique_handles<B: KvStore + Clone + 'static>(
  backend: &B,
  prefix: Vec<u8>,
  read_ts: anydb_spi_type::Tso,
  budget: TimeoutBudget,
) -> RuntimeResult<Vec<Vec<u8>>> {
  let Some(end) = prefix_end(&prefix) else {
    return Ok(Vec::new());
  };
  let prefix_len = prefix.len();
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let pair_li = backend
    .scan(
      &KvKeyRange::forward(prefix, end, ROLE_SCAN_LIMIT),
      Some(read_ts.get()),
      deadline,
    )
    .await?;
  let mut out = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    if let Some(handle) = extract_non_unique_handle(prefix_len, &pair.key) {
      out.push(handle.to_vec());
    }
  }
  Ok(out)
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Resolves one principal identifier by login name without scanning unrelated roles.
  pub(crate) async fn resolve_role_id_by_name(
    &self,
    org_id: OrgId,
    name: &str,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<RoleId>> {
    {
      let cache = self.inval.org_cache.borrow();
      if let Some(role_id) = cache.get_role_id_by_name(org_id, name) {
        return Ok(Some(role_id));
      }
      if let Some(snap) = cache.peek_sys(org_id)
        && let Some(role) = snap
          .role_li
          .iter()
          .find(|r| r.org_id == org_id && r.name.eq_ignore_ascii_case(name))
      {
        return Ok(Some(role.role_id));
      }
    }
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(None);
    };
    let _interest = self.begin_org_load(org_id).await?;
    let observed = self.inval.org_cache.borrow().observe_sys(org_id);
    let ukey = sys_unique_index_key(
      tenant_id,
      PrincipalRow::TABLE,
      IndexId::new(1),
      &[Datum::Uint8(tenant_id.get()), Datum::Text(name)],
    );
    let deadline = budget.effective_deadline_ms(Instant::now())?;
    let handle_opt = self
      .store
      .sys_backend
      .get(&ukey, None, deadline)
      .await?;
    if let Some(handle) = handle_opt {
      let pk = PrincipalRowKey::decode(&handle)
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
      let role_id = RoleId::new(pk.principal_id);
      self
        .inval
        .org_cache
        .borrow_mut()
        .insert_role_id_if_fresh(org_id, name, role_id, observed);
      return Ok(Some(role_id));
    }
    // Fallback for case-folded lookup when stored casing differs from login input.
    let rel: &KvRelEngine<B> = self.tenant_plane().rel();
    let txn = rel
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
    let principal_li = scan_tenant_table::<PrincipalRow, _>(&txn, tenant_id).await?;
    let _ = txn.rollback().await;
    let role_id_opt = principal_li
      .into_iter()
      .find(|p| p.name.eq_ignore_ascii_case(name))
      .map(|p| RoleId::new(p.principal_id));
    if let Some(role_id) = role_id_opt {
      self
        .inval
        .org_cache
        .borrow_mut()
        .insert_role_id_if_fresh(org_id, name, role_id, observed);
    }
    Ok(role_id_opt)
  }

  /// Loads only the rows needed to authorize one PG role and its transitive closure.
  pub(super) async fn load_pg_role_snapshot_once(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<OrgSnapshot>> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(None);
    };
    let observed_frozen_gen = self.inval.org_cache.borrow().frozen_gen();
    let plane = self.tenant_plane();
    let rel: &KvRelEngine<B> = plane.rel();
    let txn = rel
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
    let read_hlc = txn.start_ts();
    let read_tso = anydb_cdc::hlc_to_tso(read_hlc.get()).unwrap_or(Tso::ZERO);
    let dirty = self.inval.org_cache.borrow().is_tenant_meta_dirty(org_id);
    let org_meta = if !dirty && let Some(cached) = plane.cached_tenant(tenant_id) {
      Some(cached)
    } else {
      let loaded = TenantRow::get(
        &txn,
        &TenantRowKey {
          tenant_id: tenant_id.get(),
        },
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
      .map(tenant_meta_from_row);
      self
        .inval
        .org_cache
        .borrow_mut()
        .mark_tenant_meta_clean(org_id);
      loaded
    };
    let Some(login_principal) = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: tenant_id.get(),
        principal_id: role_id.get(),
      },
    )
    .await
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
    else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    {
      let cache = self.inval.org_cache.borrow();
      let cur_gen = cache.frozen_gen();
      let _ = cache.insert_frozen_if_fresh(
        org_id,
        &login_principal.name,
        login_principal.frozen || login_principal.disabled,
        observed_frozen_gen,
        cur_gen,
      );
    }
    let login_pg = PrincipalPgRow::get(
      &txn,
      &PrincipalPgRowKey {
        tenant_id: tenant_id.get(),
        principal_id: role_id.get(),
      },
    )
    .await
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;

    // Load credentials for `role_id` via `idx_credential_principal_engine` (index 1).
    let cred_prefix = sys_non_unique_index_prefix(
      tenant_id,
      CredentialRow::TABLE,
      IndexId::new(1),
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint8(role_id.get()),
        Datum::Uint2(EngineId::PG.get()),
      ],
    );
    let mut scram_verifier = None;
    for handle in
      scan_sys_non_unique_handles(&self.store.sys_backend, cred_prefix, read_hlc, budget).await?
    {
      let mut ckey = CredentialRowKey::decode(&handle)
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
      ckey.tenant_id = tenant_id.get();
      if let Some(cred) = CredentialRow::get(&txn, &ckey)
        .await
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
        && cred.engine_id == EngineId::PG.get()
        && !cred.disabled
        && !cred.verifier.is_empty()
      {
        scram_verifier = Some(cred.verifier);
        break;
      }
    }

    // BFS transitive reverse membership closure via `idx_principal_member_by_member` (index 1).
    let mut visited = HashSet::default();
    let mut queue = vec![role_id];
    visited.insert(role_id);
    let mut role_member_li = Vec::new();
    while let Some(member_id) = queue.pop() {
      let member_prefix = sys_non_unique_index_prefix(
        tenant_id,
        PrincipalMemberRow::TABLE,
        IndexId::new(1),
        &[Datum::Uint8(tenant_id.get()), Datum::Uint8(member_id.get())],
      );
      for handle in
        scan_sys_non_unique_handles(&self.store.sys_backend, member_prefix, read_hlc, budget)
          .await?
      {
        let mut mkey = PrincipalMemberRowKey::decode(&handle)
          .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
        mkey.tenant_id = tenant_id.get();
        let granted_id = RoleId::new(mkey.role_id);
        let grantor_id = PrincipalMemberRow::get(&txn, &mkey)
          .await
          .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
          .map_or(granted_id, |edge| RoleId::new(edge.grantor_id));
        role_member_li.push(PgRoleMember {
          org_id,
          role_id: granted_id,
          member_id,
          grantor_id,
          admin_option: false,
        });
        if visited.insert(granted_id) {
          queue.push(granted_id);
        }
      }
    }

    let mut ordered_id_li: Vec<RoleId> = visited.iter().copied().collect();
    ordered_id_li.sort_unstable();
    let mut principal_map = HashMap::default();
    principal_map.insert(role_id, (login_principal, login_pg));
    for extra_id in ordered_id_li.iter().copied() {
      if extra_id == role_id {
        continue;
      }
      if let Some(p) = PrincipalRow::get(
        &txn,
        &PrincipalRowKey {
          tenant_id: tenant_id.get(),
          principal_id: extra_id.get(),
        },
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
      {
        let pg = PrincipalPgRow::get(
          &txn,
          &PrincipalPgRowKey {
            tenant_id: tenant_id.get(),
            principal_id: extra_id.get(),
          },
        )
        .await
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
        principal_map.insert(extra_id, (p, pg));
      }
    }

    // Load grants for each role in closure via `idx_grant_tenant_principal` (index 1).
    let mut cap_map: HashMap<u64, u64> = HashMap::default();
    let mut dedicated_db_map: HashMap<u64, Vec<DatabaseId>> = HashMap::default();
    let mut grant_li = Vec::new();
    for pid in &ordered_id_li {
      let grant_prefix = sys_non_unique_index_prefix(
        tenant_id,
        GrantRow::TABLE,
        IndexId::new(1),
        &[Datum::Uint8(tenant_id.get()), Datum::Uint8(pid.get())],
      );
      for handle in
        scan_sys_non_unique_handles(&self.store.sys_backend, grant_prefix, read_hlc, budget).await?
      {
        let mut gkey = GrantRowKey::decode(&handle)
          .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
        gkey.tenant_id = tenant_id.get();
        if gkey.resource_id == 0 {
          if let Some(grant) = GrantRow::get(&txn, &gkey)
            .await
            .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
          {
            cap_map
              .entry(grant.principal_id)
              .and_modify(|mask| *mask |= grant.cap_mask)
              .or_insert(grant.cap_mask);
          }
        } else {
          let db_id = DatabaseId::new(gkey.resource_id);
          grant_li.push(PgDbGrant {
            org_id,
            db_id,
            role_id: RoleId::new(gkey.principal_id),
          });
          dedicated_db_map
            .entry(gkey.principal_id)
            .or_default()
            .push(db_id);
        }
      }
    }
    let _ = txn.rollback().await;

    let tenant_timeout = org_meta
      .as_ref()
      .map(|meta| {
        let mut ceiling = TimeoutCeiling::default();
        if meta.timeout_ceiling != 0 {
          ceiling.statement_ms = meta.timeout_ceiling;
        }
        ceiling
      })
      .unwrap_or_default();

    let mut role_li = Vec::with_capacity(principal_map.len());
    for pid in ordered_id_li {
      let Some((principal, pg)) = principal_map.remove(&pid) else {
        continue;
      };
      let cap_mask = CapMask::from_raw(cap_map.get(&principal.principal_id).copied().unwrap_or(0));
      let allowed_db_id = dedicated_db_map
        .get(&principal.principal_id)
        .filter(|li| li.len() == 1 && !pg.as_ref().is_some_and(|p| p.superuser))
        .map(|li| li[0]);
      role_li.push(PgRoleRecord {
        role_id: RoleId::new(principal.principal_id),
        org_id,
        pg_oid: pg
          .as_ref()
          .map_or_else(|| seed_oid(&principal.name), |p| p.pg_oid),
        name: principal.name,
        superuser: pg.as_ref().is_some_and(|p| p.superuser),
        cap_mask,
        allowed_db_id,
        can_login: pg.as_ref().is_some_and(|p| p.can_login),
        can_create_db: pg.as_ref().is_some_and(|p| p.can_create_db),
        can_create_role: pg.as_ref().is_some_and(|p| p.can_create_role),
        bypass_rls: pg.as_ref().is_some_and(|p| p.bypass_rls),
        can_replicate: pg.as_ref().is_some_and(|p| p.can_replicate),
        conn_limit: pg.as_ref().map_or(-1, |p| p.conn_limit),
        valid_until_us: pg.as_ref().and_then(|p| p.valid_until_us),
        timeout_ceiling: tenant_timeout,
        disabled: principal.disabled,
        frozen: principal.frozen,
        scram_verifier: if pid == role_id {
          scram_verifier.take()
        } else {
          None
        },
        created_ms: principal.created_ms,
        updated_ms: principal.updated_ms,
      });
    }

    Ok(Some(OrgSnapshot::from_sys(
      org_meta,
      read_tso,
      role_li,
      role_member_li,
      grant_li,
    )))
  }
}
