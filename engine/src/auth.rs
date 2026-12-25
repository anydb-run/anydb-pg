//! Per-core tenant-plane login routing and connection admission.
//!
//! [`PgOrgAuth`] binds one [`TenantPlane`] to the PostgreSQL database
//! namespace of one worker core.

use core::num::NonZeroU64;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  AuthCredential, DatabaseId as AnydbBaseDatabaseId, Error as BaseError, OrgId, PgDiag, RoleId,
  TimeoutBudget, Tso, now_ms,
};
use anydb_catalog::{DatabaseMeta, Error as CatalogError};
use anydb_pg_err::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
  SQLSTATE_INVALID_CATALOG_NAME, SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
  SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_pg_proto::{AuthLookup, pg_error};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{
  ConnLease, EngineAuthSpi, EngineLoginReq, Error as TenantErr, LeasePlaneHost,
  Result as TenantResult, SessionIdentity, TenantGate,
};
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, DeadlineMs, EngineId, PrincipalId, TenantId,
};
use anydb_tenant::{EngineAuthLookup, Error, PrincipalRecord, TenantMeta, TenantPlane};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::HashSet;

pub(crate) use crate::engine::role_member_pair_li;
use crate::{
  Error as RuntimeError,
  engine::{
    DbLookupKey, EngineCtx, ObjAclKind, PRIV_DB_CONNECT, PgRoleRecord, StartupRoleReject,
    normalize_db_name, role_can_access_db, startup_role_diag, validate_startup_role,
  },
  sql::exec_bridge::engine_diag,
};

/// PostgreSQL authentication adapter over one worker core's tenant plane.
#[derive(Clone)]
pub struct PgOrgAuth<B: KvStore> {
  plane: Rc<TenantPlane<B>>,
  engine: Rc<EngineCtx<B>>,
  default_org: Option<LocalHipStr<'static>>,
}

impl<B: KvStore + Clone + 'static> PgOrgAuth<B> {
  /// Builds one worker core's auth adapter bound to `engine.tenant_plane()`.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>, default_org: Option<&str>) -> Self {
    let plane = Rc::clone(engine.tenant_plane());
    Self {
      plane,
      engine,
      default_org: default_org.map(LocalHipStr::from),
    }
  }

  /// Control-plane tenant plane owned by this worker core.
  #[inline]
  pub fn plane(&self) -> &TenantPlane<B> {
    self.plane.as_ref()
  }

  /// Number of quota scopes currently holding at least one connection.
  #[inline]
  pub fn active_lease_cnt(&self) -> usize {
    use anydb_spi_tenant::LeaseRenewSpi;
    self.plane.lease_cnt()
  }

  /// Number of quota scopes waiting for a disconnect-grace release.
  #[inline]
  pub fn pending_grace_cnt(&self) -> usize {
    0
  }

  /// Releases every idle slice whose disconnect grace has elapsed.
  pub async fn flush_disconnect_grace(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<usize> {
    use anydb_spi_tenant::LeaseRenewSpi;
    self.plane.flush_grace(deadline, abort).await
  }

  /// Flushes any remaining connection lease state on shutdown.
  pub async fn stop(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<usize> {
    use anydb_spi_tenant::LeaseRenewSpi;
    self.plane.flush_grace(deadline, abort).await
  }

  /// Fills the deployment default tenant into the routing request.
  #[inline]
  fn effective_req<'a>(&'a self, req: &'a EngineLoginReq<'a>) -> EngineLoginReq<'a> {
    EngineLoginReq {
      default_tenant: req.default_tenant.or(self.default_org.as_deref()),
      ..*req
    }
  }
}

impl<B: KvStore + Clone + 'static> LeasePlaneHost for PgOrgAuth<B> {
  type Plane = TenantPlane<B>;

  #[inline]
  fn lease_plane(&self) -> &Self::Plane {
    self.plane.as_ref()
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Validates connection, database access, membership, and optional replication privilege.
  pub async fn validate_session_access(
    &self,
    auth: &SessionIdentity,
    require_repl: bool,
    budget: TimeoutBudget,
  ) -> anydb_pg_proto::PgResult<Tso> {
    let org_id = OrgId::new(auth.tenant_id.get());
    let db_id = AnydbBaseDatabaseId::new(auth.db_id.get());
    let role_id = RoleId::new(auth.principal_id.get());
    self
      .ensure_db_loaded(org_id, db_id, budget)
      .await
      .map_err(engine_diag)?;
    let database = self
      .catalog
      .dir
      .borrow()
      .database_meta(org_id, db_id)
      .cloned()
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_CATALOG_NAME,
          format!("database \"{}\" does not exist", auth.db_name),
        )
      })?;
    let snapshot = self
      .pg_role_snapshot(org_id, role_id, budget)
      .await
      .map_err(engine_diag)?
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("role \"{}\" does not exist", auth.principal_name),
        )
      })?;
    let role = snapshot
      .pg_role_of(role_id)
      .filter(|r| r.org_id == org_id)
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("role \"{}\" does not exist", auth.principal_name),
        )
      })?;
    if !role.can_login {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        format!(
          "role \"{}\" is not permitted to log in",
          auth.principal_name
        ),
      ));
    }
    if self
      .is_account_frozen(org_id, auth.principal_name.as_ref(), budget)
      .await
      .map_err(engine_diag)?
    {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "account is frozen",
      ));
    }
    if !database.allow_connections {
      return Err(pg_error(
        SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
        format!(
          "database \"{}\" is not currently accepting connections",
          database.name
        ),
      ));
    }
    if !self.db_acl_strict(org_id, db_id) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied for database \"{}\"", auth.db_name),
      ));
    }
    let grant_li =
      self
        .catalog
        .acl
        .borrow()
        .obj_acl_grant_li(org_id, db_id, ObjAclKind::Database, db_id.get());
    let mut connect_role_set = HashSet::default();
    for grant in &grant_li {
      if grant.bits & PRIV_DB_CONNECT != 0 {
        connect_role_set.insert(grant.role_id);
      }
    }
    if !role_can_access_db(role, &database, &snapshot, &connect_role_set) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "permission denied for database",
      ));
    }
    if require_repl && !role.superuser && !role.can_replicate {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "must be superuser or replication role to start replication",
      ));
    }
    let startup_role = self
      .resolve_pg_role_default(org_id, role_id, db_id, budget)
      .await
      .map_err(engine_diag)?;
    match validate_startup_role(
      role,
      db_id,
      &snapshot,
      startup_role.as_ref().map(|(id, name)| (*id, name.as_str())),
    ) {
      Ok(()) => {}
      Err(StartupRoleReject::Missing(name)) => {
        let target_exists = match startup_role.as_ref() {
          Some((target_id, _)) => self
            .pg_role_exists(org_id, *target_id, budget)
            .await
            .map_err(engine_diag)?,
          None => false,
        };
        let reject = if target_exists {
          StartupRoleReject::NotGranted
        } else {
          StartupRoleReject::Missing(name)
        };
        return Err(startup_role_diag(reject, auth.db_name.as_ref()));
      }
      Err(reject) => {
        return Err(startup_role_diag(reject, auth.db_name.as_ref()));
      }
    }
    let admitted = snapshot.read_ts;
    if snapshot
      .org_meta
      .as_ref()
      .is_none_or(|meta| meta.gate().blocks_engine(EngineId::PG))
      || !self.admission_allowed(org_id, admitted)
    {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "organization access denied",
      ));
    }
    Ok(admitted)
  }
}

/// Maps one runtime read failure onto the authentication error contract.
pub fn resolve_auth_error(err: RuntimeError) -> TenantErr {
  match err {
    RuntimeError::Catalog(err) => match *err {
      CatalogError::DatabaseNotFound { .. } => TenantErr::NotFound,
      other => TenantErr::Backend(other.to_string().into_boxed_str()),
    },
    RuntimeError::Kv(err) => match anydb_base::kv_err_to_base(*err) {
      BaseError::Canceled => TenantErr::Cancelled,
      BaseError::Timeout(_) => TenantErr::Timeout,
      other => TenantErr::Backend(other.to_string().into_boxed_str()),
    },
    other => TenantErr::Backend(other.to_string().into_boxed_str()),
  }
}

fn deadline_to_budget(deadline: Option<DeadlineMs>) -> TimeoutBudget {
  match deadline {
    Some(dl) => {
      let now = now_ms();
      let rem = Duration::from_millis(dl.get().saturating_sub(now));
      TimeoutBudget::new(Instant::now().checked_add(rem), None, None)
    }
    None => TimeoutBudget::empty(),
  }
}

impl<B: KvStore + Clone + 'static> EngineAuthSpi for PgOrgAuth<B> {
  type Lookup = AuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    if abort.is_aborted() {
      return Err(TenantErr::Cancelled);
    }
    let effective = self.effective_req(req);
    let resolved = effective.resolve();
    let tenant_id = match resolved.tenant_name {
      Some(hint) => {
        if let Some(org_id) = self.engine.catalog.dir.borrow().org(hint)
          && let Some(tid) = TenantId::new(org_id.get())
        {
          tid
        } else {
          let tid = self
            .engine
            .resolve_tenant_id(hint)
            .await
            .map_err(resolve_auth_error)?
            .ok_or(TenantErr::InvalidCredential)?;
          self
            .engine
            .catalog
            .dir
            .borrow_mut()
            .insert_org(hint, OrgId::new(tid.get()));
          tid
        }
      }
      None => TenantId::ROOT,
    };
    if !self.engine.cdc_gap_open()
      && !self.engine.continuous_cdc_loop()
      && self.plane.gate_is_stale()
    {
      let _ = self.plane.apply_cdc(&[]).await;
    }
    let gate = if !self
      .engine
      .inval
      .org_cache
      .borrow()
      .is_tenant_meta_dirty(OrgId::new(tenant_id.get()))
      && self.plane.cached_tenant(tenant_id).is_some()
      && !self.plane.gate_is_stale()
      && self.plane.cached_gate_if_present(tenant_id).is_some()
    {
      self.plane.check_gate_fresh(tenant_id)
    } else {
      if self.plane.cached_tenant(tenant_id).is_some() {
        match self.plane.load_tenant(tenant_id).await {
          Ok(Some(_)) => {
            self
              .engine
              .inval
              .org_cache
              .borrow_mut()
              .mark_tenant_meta_clean(OrgId::new(tenant_id.get()));
          }
          Ok(None) => return Err(TenantErr::InvalidCredential),
          Err(err) => return Err(TenantErr::Backend(err.to_string().into_boxed_str())),
        }
      }
      match self.plane.load_gate(tenant_id).await {
        Ok(_) => {
          if !self.engine.cdc_gap_open()
            && !self.engine.continuous_cdc_loop()
            && self.plane.gate_is_stale()
          {
            let _ = self.plane.apply_cdc(&[]).await;
          }
          self.plane.check_gate_fresh(tenant_id)
        }
        Err(Error::NotFound) => return Err(TenantErr::InvalidCredential),
        Err(Error::GateBlocked) => return Err(TenantErr::GateBlocked),
        Err(err) => return Err(TenantErr::Backend(err.to_string().into_boxed_str())),
      }
    }
    .map_err(|_| TenantErr::GateBlocked)?;
    if gate.blocks_engine(effective.engine_id) || (gate.require_tls && !effective.is_tls) {
      return Err(TenantErr::GateBlocked);
    }

    let org_id = OrgId::new(tenant_id.get());
    let budget = deadline_to_budget(deadline);
    let (_interest, newly_activated) = self
      .engine
      .begin_org_load_cold(org_id)
      .await
      .map_err(resolve_auth_error)?;
    if newly_activated {
      self.engine.invalidate_sys_org_cache(org_id);
    }
    let role_id = self
      .engine
      .resolve_role_id_by_name(org_id, resolved.principal_name, budget)
      .await
      .map_err(resolve_auth_error)?
      .ok_or(TenantErr::InvalidCredential)?;
    let snapshot = self
      .engine
      .pg_role_snapshot(org_id, role_id, budget)
      .await
      .map_err(resolve_auth_error)?
      .ok_or(TenantErr::InvalidCredential)?;
    if self
      .engine
      .is_account_frozen_by_id(org_id, role_id, resolved.principal_name, budget)
      .await
      .map_err(resolve_auth_error)?
    {
      return Err(TenantErr::InvalidCredential);
    }
    let tenant = snapshot
      .org_meta
      .as_ref()
      .ok_or(TenantErr::InvalidCredential)?;
    let role = snapshot
      .pg_role_of(role_id)
      .filter(|r| r.org_id == org_id)
      .ok_or(TenantErr::InvalidCredential)?;
    if role.disabled || role.frozen || !role.can_login {
      return Err(TenantErr::InvalidCredential);
    }
    if let Some(valid_until) = role.valid_until_us
      && i64::try_from(now_ms().saturating_mul(1_000)).unwrap_or(i64::MAX) >= valid_until
    {
      return Err(TenantErr::InvalidCredential);
    }
    let db_auth = if req.database_name.is_empty() {
      let db_id = role.allowed_db_id.ok_or(TenantErr::InvalidCredential)?;
      self
        .engine
        .resolve_pg_db_auth(org_id, DbLookupKey::Id(db_id), budget)
        .await
        .map_err(resolve_auth_error)?
    } else {
      let norm = normalize_db_name(req.database_name);
      self
        .engine
        .resolve_pg_db_auth(org_id, DbLookupKey::Name(norm), budget)
        .await
        .map_err(resolve_auth_error)?
    }
    .ok_or(TenantErr::NotFound)?;
    let database = &db_auth.meta;
    if !database.allow_connections {
      return Err(TenantErr::PermissionDenied);
    }
    if !role_can_access_db(role, database, &snapshot, &db_auth.connect_role_set) {
      return Err(TenantErr::InvalidCredential);
    }
    {
      let mut dir = self.engine.catalog.dir.borrow_mut();
      if dir.database_meta(org_id, database.db_id) != Some(database) {
        dir.insert_database_meta(org_id, database.clone());
      }
    }
    let startup_role = self
      .engine
      .resolve_pg_role_default(org_id, role.role_id, database.db_id, budget)
      .await
      .map_err(resolve_auth_error)?;
    validate_startup_role(
      role,
      database.db_id,
      &snapshot,
      startup_role.as_ref().map(|(id, name)| (*id, name.as_str())),
    )
    .map_err(|_| TenantErr::PermissionDenied)?;

    let role_cap = role_cap_from_conn_limit(role.conn_limit);
    let credential = role
      .scram_verifier
      .as_ref()
      .map(|raw| AuthCredential::ScramSha256(raw.clone()))
      .unwrap_or(AuthCredential::None);
    let valid_until_us = role.valid_until_us.and_then(|v| u64::try_from(v).ok());
    let identity = try_session_identity(tenant, database, role)?;
    Ok(AuthLookup {
      identity,
      valid_until_us,
      credential,
      bypass_rls: role.bypass_rls,
      org_cap: tenant.resource_limit,
      engine_cap: 0,
      db_cap: database.max_conn,
      role_cap,
    })
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<ConnLease> {
    if abort.is_aborted() {
      return Err(TenantErr::Cancelled);
    }
    if let Some(dl) = deadline
      && now_ms() >= dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    if lookup.role_cap == Some(0) {
      return Err(TenantErr::QuotaExceeded);
    }
    let principal_id = lookup.identity.principal_id.get();
    let tenant_id = lookup.identity.tenant_id.get();
    if lookup.org_cap > 0 {
      let active = self
        .engine
        .cluster
        .conn_slot_map
        .borrow()
        .get(&tenant_id)
        .copied()
        .unwrap_or(0);
      if active >= lookup.org_cap as usize {
        return Err(TenantErr::QuotaExceeded);
      }
    }
    let plane_lookup = EngineAuthLookup {
      engine_id: EngineId::PG,
      tenant: TenantMeta {
        tenant_id,
        name: lookup.identity.tenant_name.to_string(),
        require_tls: lookup.identity.require_tls,
        timeout_ceiling: lookup.identity.timeout_ceiling_ms,
        resource_limit: lookup.org_cap,
        ..TenantMeta::default()
      },
      gate: TenantGate::default(),
      principal: PrincipalRecord {
        principal_id,
        tenant_id,
        name: lookup.identity.principal_name.to_string(),
        cap_mask: u64::MAX,
        enabled: true,
        created_ms: 0,
        updated_ms: 0,
      },
      pg: None,
      cred_li: Vec::new(),
      database_name: lookup.identity.db_name.clone(),
    };
    if !self.engine.cdc_gap_open()
      && !self.engine.continuous_cdc_loop()
      && self.plane.gate_is_stale()
    {
      let _ = self.plane.apply_cdc(&[]).await;
    }
    let lease = match self
      .plane
      .acquire_conn_lease(&plane_lookup, deadline, abort)
      .await
    {
      Ok(lease) => lease,
      Err(TenantErr::GateBlocked)
        if !self.engine.cdc_gap_open()
          && !self.engine.continuous_cdc_loop()
          && self.plane.gate_is_stale() =>
      {
        let _ = self.plane.apply_cdc(&[]).await;
        self
          .plane
          .acquire_conn_lease(&plane_lookup, deadline, abort)
          .await?
      }
      Err(err) => return Err(err),
    };
    let mut slots = self.engine.cluster.conn_slot_map.borrow_mut();
    *slots.entry(tenant_id).or_insert(0) += 1;
    Ok(lease)
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> TenantResult<()> {
    let tid = lease.tenant_id().get();
    self.plane.release_conn_lease(lease).await?;
    let mut slots = self.engine.cluster.conn_slot_map.borrow_mut();
    if let Some(cnt) = slots.get_mut(&tid) {
      *cnt = cnt.saturating_sub(1);
      if *cnt == 0 {
        slots.remove(&tid);
      }
    }
    Ok(())
  }
}

/// Normalizes one `pg_authid.rolconnlimit` value.
#[inline]
fn role_cap_from_conn_limit(conn_limit: i32) -> Option<u32> {
  match conn_limit {
    0 => Some(0),
    limit if limit > 0 => Some(u32::try_from(limit).unwrap_or(u32::MAX)),
    _ => None,
  }
}

/// Default fallback principal identifier (`1`) for system and internal sessions.
pub(crate) const SYSTEM_PRINCIPAL_ID: PrincipalId = PrincipalId::from_nonzero(NonZeroU64::MIN);

/// Builds the shared identity of one catalog role, rejecting zero tenant or role identifiers.
pub fn try_session_identity(
  tenant: &TenantMeta,
  database: &DatabaseMeta,
  role: &PgRoleRecord,
) -> TenantResult<SessionIdentity> {
  let tenant_id = TenantId::new(tenant.tenant_id).ok_or(TenantErr::InvalidCredential)?;
  let principal_id = PrincipalId::new(role.role_id.get()).ok_or(TenantErr::InvalidCredential)?;
  let ceiling_ms =
    if role.timeout_ceiling.statement_ms != 0 && role.timeout_ceiling.statement_ms != u64::MAX {
      role.timeout_ceiling.statement_ms
    } else if database.timeout_ceiling.statement_ms != 0
      && database.timeout_ceiling.statement_ms != u64::MAX
    {
      database.timeout_ceiling.statement_ms
    } else if tenant.timeout_ceiling != 0 {
      tenant.timeout_ceiling
    } else {
      0
    };
  Ok(SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id,
    tenant_name: Box::from(tenant.name.as_str()),
    db_id: AnydbSpiTypeDatabaseId::new(database.db_id.get()),
    db_name: Box::from(database.name.as_str()),
    principal_id,
    principal_name: Box::from(role.name.as_str()),
    is_superuser: role.superuser,
    is_system: false,
    can_replicate: role.can_replicate,
    require_tls: tenant.require_tls,
    timeout_ceiling_ms: ceiling_ms,
  })
}

/// Builds the shared identity of one catalog role.
///
/// Panics if `tenant.tenant_id == 0` or `role.role_id == 0`.
#[must_use]
pub fn session_identity(
  tenant: &TenantMeta,
  database: &DatabaseMeta,
  role: &PgRoleRecord,
) -> SessionIdentity {
  try_session_identity(tenant, database, role)
    .expect("session_identity requires non-zero tenant_id and role_id")
}

/// Builds one resolved login from catalog descriptors, rejecting zero tenant or role identifiers.
pub fn try_auth_lookup(
  tenant: TenantMeta,
  database: DatabaseMeta,
  role: PgRoleRecord,
) -> TenantResult<AuthLookup> {
  let identity = try_session_identity(&tenant, &database, &role)?;
  let credential = role.scram_verifier().map_or(AuthCredential::None, |raw| {
    AuthCredential::ScramSha256(raw.to_vec())
  });
  let valid_until_us = role.valid_until_us.and_then(|v| u64::try_from(v).ok());
  Ok(AuthLookup {
    identity,
    valid_until_us,
    credential,
    bypass_rls: role.bypass_rls,
    org_cap: tenant.resource_limit,
    engine_cap: 0,
    db_cap: database.max_conn,
    role_cap: role_cap_from_conn_limit(role.conn_limit),
  })
}

/// Builds one resolved login from catalog descriptors.
///
/// Panics if `tenant.tenant_id == 0` or `role.role_id == 0`.
#[must_use]
pub fn auth_lookup(tenant: TenantMeta, database: DatabaseMeta, role: PgRoleRecord) -> AuthLookup {
  try_auth_lookup(tenant, database, role)
    .expect("auth_lookup requires non-zero tenant_id and role_id")
}

/// Converts one protocol-neutral login error back into a wire diagnostic.
pub fn auth_diag(err: BaseError) -> Box<PgDiag> {
  match err {
    BaseError::Catalog(_) => pg_error(SQLSTATE_INVALID_CATALOG_NAME, "database does not exist"),
    other => Box::new(other.to_diag()),
  }
}
