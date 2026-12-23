//! Targeted `_sys` role-graph and `_pg` single-database authentication lookups.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_rel_sys::{
  CredentialRow, GrantRow, PrincipalPgRow, PrincipalRow, PrincipalRowKey, TenantRow, TenantRowKey,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec,
};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, EngineId, RowCodec, RowRef, RowScratch, SchemaId, TenantId,
};
use anydb_store::KvRelEngine;
use anydb_tenant::TenantMeta;
use hipstr::LocalHipStr;
use ihash::HashMap;

use super::{
  payload::{
    db_obj_acl_meta_key, decode_db_obj_acl_payload, decode_role_default_payload,
    role_default_meta_key,
  },
  snapshot::{OrgSnapshot, PgDbGrant, PgRoleMember, PgRoleRecord},
};
use crate::{
  Error as RuntimeError, Result as RuntimeResult,
  engine::{
    EngineCtx, PRIV_DB_CONNECT,
    org_cache::{PgDbAuth, PgRoleDefault},
    seed_oid,
  },
};

const AUTH_SCAN_LIMIT: usize = 4_096;
const AUTH_RELOAD_RETRY: usize = 4;

pub(crate) fn tenant_meta_from_row(row: TenantRow) -> TenantMeta {
  TenantMeta {
    tenant_id: row.tenant_id,
    parent_id: row.parent_id,
    ancestor_li: row.ancestor_path,
    name: row.name,
    route_slug: row.route_slug,
    suspended: row.suspended,
    require_tls: row.require_tls,
    quota_exceeded: row.quota_exceeded,
    engine_mask: row.engine_mask,
    timeout_ceiling: row.timeout_ceiling,
    child_limit: row.child_limit,
    resource_limit: row.resource_limit,
    epoch: row.epoch,
    has_local_rule_mask: row.has_local_rule_mask,
    has_subtree_sys_rule: row.has_subtree_sys_rule,
    created_ms: row.created_ms,
    updated_ms: row.updated_ms,
  }
}

/// Selector passed to [`EngineCtx::resolve_pg_db_auth`].
#[derive(Clone, Copy)]
pub(crate) enum DbLookupKey<'a> {
  Name(&'a str),
  Id(DatabaseId),
}

fn decode_static_row<R: RelRow>(raw: &[u8]) -> RuntimeResult<R> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .map_err(|_| RuntimeError::Config(Box::new(String::from("static row decode failed"))))?;
  let mut col_id_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    col_id_li.push(col_id);
    datum_li.push(datum);
  }
  let row_ref = RowRef::new(&col_id_li, &datum_li);
  R::decode(&row_ref)
    .map_err(|_| RuntimeError::Config(Box::new(String::from("typed static row decode failed"))))
}

pub(super) async fn scan_tenant_table<R: RelStaticTable, T: RelTxn>(
  txn: &T,
  tenant_id: TenantId,
) -> RuntimeResult<Vec<R>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let range = RowRange::all_in_shard(shard, usize::MAX);
  let mut scan = txn
    .scan(R::TABLE, &range)
    .await
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  while scan
    .next_batch(&mut batch, AUTH_SCAN_LIMIT)
    .await
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
    > 0
  {
    for raw in batch.iter() {
      out.push(decode_static_row::<R>(raw.val)?);
    }
  }
  Ok(out)
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Returns the cached `_sys` role and membership snapshot of one tenant.
  ///
  /// # Errors
  ///
  /// Returns the first `_sys` control-plane read failure.
  pub(crate) async fn org_snapshot(
    &self,
    org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> RuntimeResult<Rc<OrgSnapshot>> {
    if let Some(snapshot) = self.inval.org_cache.borrow_mut().get_sys(org_id) {
      return Ok(snapshot);
    }
    let _interest = self.begin_org_load(org_id).await?;
    let flight = Rc::clone(&self.inval.org_cache.borrow().sys_flight);
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      if let Some(snapshot) = self.inval.org_cache.borrow_mut().get_sys(org_id) {
        return Ok(snapshot);
      }
      let Some(lead) = flight.enter(org_id) else {
        flight.wait(&org_id).await;
        if let Some(snapshot) = self.inval.org_cache.borrow_mut().get_sys(org_id) {
          return Ok(snapshot);
        }
        continue;
      };
      let observed = self.inval.org_cache.borrow().observe_sys(org_id);
      let loaded = self.load_org_snapshot_once(org_id).await;
      let snapshot = match loaded {
        Ok(snap) => Rc::new(snap),
        Err(err) => {
          drop(lead);
          return Err(err);
        }
      };
      let installed = self.inval.org_cache.borrow_mut().insert_sys_if_fresh(
        org_id,
        Rc::clone(&snapshot),
        observed,
      );
      drop(lead);
      if installed {
        return Ok(snapshot);
      }
      latest = Some(snapshot);
    }
    match latest {
      Some(snapshot) => Ok(snapshot),
      None => Ok(Rc::new(self.load_org_snapshot_once(org_id).await?)),
    }
  }

  async fn load_org_snapshot_once(&self, org_id: OrgId) -> RuntimeResult<OrgSnapshot> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(OrgSnapshot::from_sys(
        None,
        Tso::ZERO,
        Vec::new(),
        Vec::new(),
        Vec::new(),
      ));
    };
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
    let read_tso = anydb_cdc::hlc_to_tso(txn.start_ts().get()).unwrap_or(Tso::ZERO);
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
    let principal_li = scan_tenant_table::<PrincipalRow, _>(&txn, tenant_id).await?;
    let pg_li = scan_tenant_table::<PrincipalPgRow, _>(&txn, tenant_id).await?;
    let raw_member_li =
      scan_tenant_table::<anydb_rel_sys::PrincipalMemberRow, _>(&txn, tenant_id).await?;
    let raw_grant_li = scan_tenant_table::<GrantRow, _>(&txn, tenant_id).await?;
    let cred_li = scan_tenant_table::<CredentialRow, _>(&txn, tenant_id).await?;
    let _ = txn.rollback().await;

    let pg_map: HashMap<u64, &PrincipalPgRow> =
      pg_li.iter().map(|row| (row.principal_id, row)).collect();
    let mut cap_map: HashMap<u64, u64> = HashMap::default();
    let mut dedicated_db_map: HashMap<u64, Vec<DatabaseId>> = HashMap::default();
    let mut grant_li = Vec::new();
    for grant in &raw_grant_li {
      if grant.resource_id == 0 {
        cap_map
          .entry(grant.principal_id)
          .and_modify(|mask| *mask |= grant.cap_mask)
          .or_insert(grant.cap_mask);
      } else {
        let db_id = DatabaseId::new(grant.resource_id);
        let role_id = RoleId::new(grant.principal_id);
        grant_li.push(PgDbGrant {
          org_id,
          db_id,
          role_id,
        });
        dedicated_db_map
          .entry(grant.principal_id)
          .or_default()
          .push(db_id);
      }
    }

    let mut cred_map: HashMap<u64, Vec<u8>> = HashMap::default();
    for cred in &cred_li {
      if cred.engine_id == EngineId::PG.get() && !cred.disabled && !cred.verifier.is_empty() {
        cred_map
          .entry(cred.principal_id)
          .or_insert_with(|| cred.verifier.clone());
      }
    }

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

    let mut role_li = Vec::with_capacity(principal_li.len());
    for principal in principal_li {
      let pg = pg_map.get(&principal.principal_id).copied();
      let cap_mask = CapMask::from_raw(cap_map.get(&principal.principal_id).copied().unwrap_or(0));
      let allowed_db_id = dedicated_db_map
        .get(&principal.principal_id)
        .filter(|li| li.len() == 1 && !pg.is_some_and(|p| p.superuser))
        .map(|li| li[0]);
      role_li.push(PgRoleRecord {
        role_id: RoleId::new(principal.principal_id),
        org_id,
        pg_oid: pg.map_or_else(|| seed_oid(&principal.name), |p| p.pg_oid),
        name: principal.name,
        superuser: pg.is_some_and(|p| p.superuser),
        cap_mask,
        allowed_db_id,
        can_login: pg.is_some_and(|p| p.can_login),
        can_create_db: pg.is_some_and(|p| p.can_create_db),
        can_create_role: pg.is_some_and(|p| p.can_create_role),
        bypass_rls: pg.is_some_and(|p| p.bypass_rls),
        can_replicate: pg.is_some_and(|p| p.can_replicate),
        conn_limit: pg.map_or(-1, |p| p.conn_limit),
        valid_until_us: pg.and_then(|p| p.valid_until_us),
        timeout_ceiling: tenant_timeout,
        disabled: principal.disabled,
        frozen: principal.frozen,
        scram_verifier: cred_map.remove(&principal.principal_id),
        created_ms: principal.created_ms,
        updated_ms: principal.updated_ms,
      });
    }

    let role_member_li: Vec<PgRoleMember> = raw_member_li
      .into_iter()
      .map(|edge| PgRoleMember {
        org_id,
        role_id: RoleId::new(edge.role_id),
        member_id: RoleId::new(edge.member_id),
        grantor_id: RoleId::new(edge.grantor_id),
        admin_option: false,
      })
      .collect();

    Ok(OrgSnapshot::from_sys(
      org_meta,
      read_tso,
      role_li,
      role_member_li,
      grant_li,
    ))
  }

  /// Loads or reuses the scoped `_sys` snapshot of one PG role.
  pub(crate) async fn pg_role_snapshot(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<Rc<OrgSnapshot>>> {
    if let Some(snapshot) = self.cached_pg_role_snapshot(org_id, role_id) {
      return Ok(Some(snapshot));
    }
    if let Some(snapshot) = self.inval.org_cache.borrow().get_sys(org_id) {
      return Ok(Some(snapshot));
    }
    let _interest = self.begin_org_load(org_id).await?;
    let flight = Rc::clone(&self.inval.org_cache.borrow().role_flight);
    let flight_key = (org_id, role_id);
    let mut latest: Option<Rc<OrgSnapshot>> = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      if let Some(snapshot) = self.cached_pg_role_snapshot(org_id, role_id) {
        return Ok(Some(snapshot));
      }
      if let Some(snapshot) = self.inval.org_cache.borrow().get_sys(org_id) {
        return Ok(Some(snapshot));
      }
      let observed = self.inval.org_cache.borrow().observe_sys(org_id);
      let Some(lead) = flight.enter(flight_key) else {
        flight.wait(&flight_key).await;
        continue;
      };
      let loaded = self
        .load_pg_role_snapshot_once(org_id, role_id, budget)
        .await;
      let snapshot = match loaded {
        Ok(Some(snapshot)) => snapshot,
        Ok(None) => {
          drop(lead);
          return Ok(None);
        }
        Err(err) => {
          drop(lead);
          return Err(err);
        }
      };
      drop(lead);
      let snapshot = Rc::new(snapshot);
      if !self.store_pg_role_snapshot(org_id, role_id, Rc::clone(&snapshot), observed) {
        latest = Some(snapshot);
        continue;
      }
      return Ok(Some(snapshot));
    }
    match latest {
      Some(snapshot) => Ok(Some(snapshot)),
      None => Ok(
        self
          .load_pg_role_snapshot_once(org_id, role_id, budget)
          .await?
          .map(Rc::new),
      ),
    }
  }

  /// Returns the resident `_sys` org snapshot without hitting storage.
  pub(crate) fn cached_org_snapshot(&self, org_id: OrgId) -> Option<Rc<OrgSnapshot>> {
    self.inval.org_cache.borrow().peek_sys(org_id)
  }

  /// Resolves one `_pg` database descriptor and its `CONNECT` ACL by point reads.
  pub(crate) async fn resolve_pg_db_auth(
    &self,
    org_id: OrgId,
    target: DbLookupKey<'_>,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<Rc<PgDbAuth>>> {
    {
      let mut cache = self.inval.org_cache.borrow_mut();
      let hit = match target {
        DbLookupKey::Name(name) => cache.get_pg_db_by_name(org_id, name),
        DbLookupKey::Id(db_id) => cache.get_pg_db_by_id(org_id, db_id),
      };
      if let Some(entry) = hit {
        return Ok(Some(entry));
      }
    }
    let _interest = self.begin_org_load(org_id).await?;
    let mut latest: Option<Rc<PgDbAuth>> = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let observed = self.inval.org_cache.borrow().observe_pg(org_id, 0);
      let (meta_opt, read_ts) = match target {
        DbLookupKey::Name(name) => {
          self
            .catalog
            .kv
            .get_database_by_name_with_ts(org_id, name, budget)
            .await?
        }
        DbLookupKey::Id(db_id) => {
          self
            .catalog
            .kv
            .get_database_with_ts(org_id, db_id, budget)
            .await?
        }
      };
      let Some(meta) = meta_opt else {
        if self.inval.org_cache.borrow().is_pg_db_fresh(observed) {
          return Ok(None);
        }
        latest = None;
        continue;
      };
      if self.is_db_dropped_at_or_after(org_id, meta.db_id, read_ts) {
        latest = None;
        continue;
      }
      let acl_key = db_obj_acl_meta_key(org_id, meta.db_id);
      let grant_li = match self.catalog.kv.get_meta_object(acl_key, budget).await? {
        Some(obj) => decode_db_obj_acl_payload(&obj)?,
        None => Vec::new(),
      };
      let entry = Rc::new(PgDbAuth::new(meta.clone(), &grant_li, PRIV_DB_CONNECT));
      if self.inval.org_cache.borrow_mut().insert_pg_db_if_fresh(
        org_id,
        Rc::clone(&entry),
        observed,
      ) {
        self.record_db_created(org_id, meta.db_id, read_ts);
        return Ok(Some(entry));
      }
      latest = Some(entry);
    }
    Ok(latest)
  }

  /// Resolves one role's startup `ALTER ROLE ... SET role` target by point reads.
  pub(crate) async fn resolve_pg_role_default(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<(RoleId, LocalHipStr<'static>)>> {
    if let Some(target) = self
      .resolve_one_role_default(org_id, role_id, Some(db_id), budget)
      .await?
    {
      return Ok(Some(target));
    }
    self
      .resolve_one_role_default(org_id, role_id, None, budget)
      .await
  }

  /// Resolves one `(org_id, role_id, scope_db)` startup-role slot and syncs `catalog.acl`.
  async fn resolve_one_role_default(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    scope_db: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<(RoleId, LocalHipStr<'static>)>> {
    let cur_gen = self.catalog.acl.borrow().role_default_gen(org_id);
    if let Some(cached) = self
      .inval
      .org_cache
      .borrow_mut()
      .get_pg_role_default(org_id, role_id, scope_db, cur_gen)
    {
      self.catalog.acl.borrow_mut().sync_role_default_role(
        org_id,
        role_id,
        scope_db,
        cached.target.clone(),
      );
      return Ok(cached.target.clone());
    }
    let _interest = self.begin_org_load(org_id).await?;
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let acl_gen = self.catalog.acl.borrow().role_default_gen(org_id);
      let observed = self.inval.org_cache.borrow().observe_pg(org_id, acl_gen);
      let key = role_default_meta_key(org_id, role_id, scope_db);
      let target = match self.catalog.kv.get_meta_object(key, budget).await? {
        Some(obj) => Some(decode_role_default_payload(&obj)?),
        None => None,
      };
      let after_gen = self.catalog.acl.borrow().role_default_gen(org_id);
      let entry = Rc::new(PgRoleDefault::new(target.clone(), after_gen));
      if self
        .inval
        .org_cache
        .borrow_mut()
        .insert_pg_role_default_if_fresh(role_id, scope_db, entry, observed, after_gen)
      {
        self.catalog.acl.borrow_mut().sync_role_default_role(
          org_id,
          role_id,
          scope_db,
          target.clone(),
        );
        return Ok(target);
      }
      latest = target;
    }
    Ok(latest)
  }

  /// Drops `_pg` cached database auth entries and the database-list residency
  /// mark of one org after a database DDL or database-level ACL change.
  pub fn invalidate_org_cache(&self, org_id: OrgId) {
    self.invalidate_pg_org_cache(org_id);
    self.inval.org_cache.borrow().invalidate_frozen_org(org_id);
  }

  /// Drops only the `_sys` role and membership snapshot of `org_id`.
  pub(crate) fn invalidate_sys_org_cache(&self, org_id: OrgId) {
    self.inval.org_cache.borrow_mut().invalidate_sys_org(org_id);
    self.catalog.catalog_snap_cache.evict_org(org_id);
  }

  /// Drops one `_pg` database auth entry of `org_id` without touching `_sys`.
  pub(crate) fn invalidate_pg_db_cache(&self, org_id: OrgId, db_id: DatabaseId) {
    self
      .inval
      .org_cache
      .borrow_mut()
      .invalidate_pg_db(org_id, db_id);
    self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
  }

  /// Drops every `_pg` auth entry and complete-list mark of `org_id`.
  pub(crate) fn invalidate_pg_org_cache(&self, org_id: OrgId) {
    self.inval.org_cache.borrow_mut().invalidate_pg_org(org_id);
    self.catalog.dir.borrow_mut().clear_org_dbs_loaded(org_id);
    self.catalog.catalog_snap_cache.evict_org(org_id);
  }

  /// Checks `_sys` storage directly for whether `principal_id` still exists.
  pub(crate) async fn pg_role_exists(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    _budget: TimeoutBudget,
  ) -> RuntimeResult<bool> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(false);
    };
    let txn = self
      .tenant_plane()
      .rel()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
    let row = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: tenant_id.get(),
        principal_id: role_id.get(),
      },
    )
    .await
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
    let _ = txn.rollback().await;
    Ok(row.is_some())
  }
}
