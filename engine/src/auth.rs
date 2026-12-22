//! Per-core org-plane login routing and connection admission.
//!
//! [`PgOrgAuth`] binds one [`OrgPlane`] to the PostgreSQL database
//! namespace of one worker core. The plane owns org routing, negative
//! caching, TLS policy, engine allocation, login privilege, credential
//! verification and the durable `SYS_CONN_LEASE` quotas; this module resolves
//! the targeted PostgreSQL database row, its `CONNECT` ACL, and the `_sys` role
//! membership graph without enumerating every database of the org.

use std::{io, rc::Rc};

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, LeaseOwnerId, MetaUsageCtx, PgDiag, RoleScope,
  TimeoutBudget, Tso,
};
use anydb_catalog::{DatabaseMeta, Error as CatalogError};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_spi_kv::KvStore;
use anydb_org::{
  AuthLookup as OrgAuthLookup, Error as OrgError, OrgInvalidation, OrgMeta, OrgPlane, OrgRole,
  OrgStore,
};
use anydb_pg_err::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
  SQLSTATE_INVALID_CATALOG_NAME, SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
  SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_pg_proto::{AuthLookup, pg_error};
use anydb_runtime::Error as RuntimeError;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::HashSet;

pub(crate) use crate::engine::role_member_pair_li;
use crate::{
  engine::{
    DbLookupKey, EngineCtx, ObjAclKind, PRIV_DB_CONNECT, PendingKvStore, StartupRoleReject,
    normalize_db_name, role_can_access_db, startup_role_diag, validate_startup_role,
  },
  sql::exec_bridge::engine_diag,
};

/// Org snapshots one worker core keeps resident in the org plane.
const DEFAULT_ORG_CACHE_CAP: usize = 16_384;

/// Per-core org control-plane store sharing the engine core's metadata context.
pub type EmbedOrgStore<B = PendingKvStore> = OrgStore<B, MetaUsageCtx>;

/// Per-core org plane over the shared KV-backed `<prefix>_sys` store.
pub type EmbedOrgPlane<B = PendingKvStore> = OrgPlane<EmbedOrgStore<B>, EmbedOrgStore<B>>;

/// PostgreSQL authentication adapter over one worker core's org plane.
#[derive(Clone)]
pub struct PgOrgAuth<B: KvStore = PendingKvStore> {
  plane: Rc<EmbedOrgPlane<B>>,
  engine: Rc<EngineCtx<B>>,
  default_org: Option<LocalHipStr<'static>>,
}

impl<B: KvStore + Clone + 'static> PgOrgAuth<B> {
  /// Builds one worker core's org plane and registers it for invalidation.
  ///
  /// Every worker core must pass its own `core_id`; two cores sharing an
  /// identity would overwrite each other's `SYS_CONN_LEASE` slice.
  ///
  /// # Errors
  ///
  /// Returns a worker identity or org cache construction failure.
  pub fn new(
    engine: Rc<EngineCtx<B>>,
    core_id: u32,
    default_org: Option<&str>,
  ) -> anydb_runtime::Result<Self> {
    let plane = Rc::new(OrgPlane::with_node(
      DEFAULT_ORG_CACHE_CAP,
      engine.org_store()?,
      engine.org_store()?,
      engine.node_id_wire(),
      core_id,
      LeaseOwnerId::generate().map_err(|err| RuntimeError::Runtime(Box::new(err.to_string())))?,
    )?);
    engine.register_org_plane(&plane);
    Ok(Self {
      plane,
      engine,
      default_org: default_org.map(LocalHipStr::from),
    })
  }

  /// Org plane owned by this worker core.
  #[inline]
  pub fn plane(&self) -> &EmbedOrgPlane<B> {
    self.plane.as_ref()
  }

  /// Number of quota scopes currently holding at least one connection.
  #[inline]
  pub fn active_lease_cnt(&self) -> usize {
    self.plane.active_lease_cnt()
  }

  /// Number of quota scopes waiting for a disconnect-grace release.
  #[inline]
  pub fn pending_grace_cnt(&self) -> usize {
    self.plane.pending_grace_cnt()
  }

  /// Releases every idle slice whose disconnect grace has elapsed.
  ///
  /// # Errors
  ///
  /// Returns the `SYS_CONN_LEASE` release failure.
  pub async fn flush_disconnect_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_org::Result<usize> {
    self.plane.flush_disconnect_grace(budget, abort).await
  }

  /// Stops the underlying org plane and returns every held durable slice.
  ///
  /// # Errors
  ///
  /// Returns the first `SYS_CONN_LEASE` release failure after attempting all
  /// resident scopes.
  pub async fn stop(&self, budget: TimeoutBudget, abort: &AbortToken) -> anydb_org::Result<usize> {
    self.plane.stop(budget, abort).await
  }

  /// Fills the deployment default org into the routing request.
  #[inline]
  fn effective_req<'a>(&'a self, req: &'a EngineLoginReq<'a>) -> EngineLoginReq<'a> {
    EngineLoginReq {
      default_org: req.default_org.or(self.default_org.as_deref()),
      ..*req
    }
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Validates connection, database access, membership, and optional replication privilege.
  ///
  /// Every failure keeps its own SQLSTATE: a KV read fault keeps the storage
  /// layer's recovery class instead of collapsing into an internal error, a
  /// missing database is `3D000`, a disabled login is `28000` and a database
  /// refusing connections is `55000`.
  pub async fn validate_session_access(
    &self,
    auth: &SessionIdentity,
    require_repl: bool,
    budget: TimeoutBudget,
  ) -> anydb_pg_proto::PgResult<Tso> {
    self
      .ensure_db_loaded(auth.org_id, auth.db_id, budget)
      .await
      .map_err(engine_diag)?;
    let database = self
      .catalog
      .dir
      .borrow()
      .database_meta(auth.org_id, auth.db_id)
      .cloned()
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_CATALOG_NAME,
          format!("database \"{}\" does not exist", auth.db_name),
        )
      })?;
    let snapshot = self
      .pg_role_snapshot(auth.org_id, auth.role_id, budget)
      .await
      .map_err(engine_diag)?
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("role \"{}\" does not exist", auth.role_name),
        )
      })?;
    let role = snapshot
      .pg_role_of(auth.role_id)
      .filter(|r| r.org_id == auth.org_id)
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("role \"{}\" does not exist", auth.role_name),
        )
      })?;
    if !role.can_login {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        format!("role \"{}\" is not permitted to log in", auth.role_name),
      ));
    }
    if self
      .is_account_frozen(auth.org_id, auth.role_name.as_str(), budget)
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
    if !self.db_acl_strict(auth.org_id, auth.db_id) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied for database \"{}\"", auth.db_name),
      ));
    }
    let grant_li = self.catalog.acl.borrow().obj_acl_grant_li(
      auth.org_id,
      auth.db_id,
      ObjAclKind::Database,
      auth.db_id.get(),
    );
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
    if require_repl && role.scope != RoleScope::ClusterSuperuser && !role.can_replicate {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "must be superuser or replication role to start replication",
      ));
    }
    let startup_role = self
      .resolve_pg_role_default(auth.org_id, auth.role_id, auth.db_id, budget)
      .await
      .map_err(engine_diag)?;
    match validate_startup_role(
      role,
      auth.db_id,
      &snapshot,
      startup_role.as_ref().map(|(id, name)| (*id, name.as_str())),
    ) {
      Ok(()) => {}
      Err(StartupRoleReject::Missing(name)) => {
        let target_exists = match startup_role.as_ref() {
          Some((target_id, _)) => self
            .pg_role_exists(auth.org_id, *target_id, budget)
            .await
            .map_err(engine_diag)?,
          None => false,
        };
        let reject = if target_exists {
          StartupRoleReject::NotGranted
        } else {
          StartupRoleReject::Missing(name)
        };
        return Err(startup_role_diag(reject, auth.db_name.as_str()));
      }
      Err(reject) => {
        return Err(startup_role_diag(reject, auth.db_name.as_str()));
      }
    }
    // Verify org engine access and revocation floor against the cached snapshot
    // timestamp; CDC invalidation evicts `org_cache` before any revocation takes effect.
    let admitted = snapshot.read_ts;
    if snapshot
      .org_meta
      .as_ref()
      .is_none_or(|meta| meta.check_engine(EngineKind::Pg).is_err())
      || !self.admission_allowed(auth.org_id, admitted)
    {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "organization access denied",
      ));
    }
    Ok(admitted)
  }
}

/// Maps one control-plane read failure onto the authentication error contract.
///
/// A failover window must never be reported as a bad password. Only a missing
/// org, role or database maps onto [`BaseError::Auth`]; cancellation,
/// deadlines and storage failures keep their own category so the connection
/// pool reconnects or retries instead of answering `28000`.
pub fn resolve_auth_error(err: RuntimeError) -> BaseError {
  match err {
    RuntimeError::Org(err) => match *err {
      OrgError::UnknownOrg
      | OrgError::EngineDisabled { .. }
      | OrgError::TlsRequired { .. }
      | OrgError::RoleNotAuthorized => BaseError::Auth,
      other => other.to_base(),
    },
    RuntimeError::Catalog(err) => match *err {
      CatalogError::DatabaseNotFound { .. } => BaseError::Auth,
      other => other.into(),
    },
    RuntimeError::Kv(err) => anydb_cdc::kv_err_to_base(*err),
    other => BaseError::Io(io::Error::other(other.to_string())),
  }
}

impl<B: KvStore + Clone + 'static> EngineAuthSpi for PgOrgAuth<B> {
  type Lookup = AuthLookup;

  /// Resolves one login inside the org named by the request.
  ///
  /// A role is authoritative only inside its own org: the org plane
  /// answers an absent or foreign role with [`BaseError::Auth`], which renders
  /// `28000` and never falls back to the deployment default org or an empty
  /// placeholder role. The password path stays separate: a present role with a
  /// verifier proceeds to SCRAM, whose mismatch renders `28P01`.
  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Self::Lookup, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let effective = self.effective_req(req);
    let mut org_lookup = self.plane.resolve_auth(&effective, timeout, abort).await?;
    let org_id = org_lookup.identity.org_id;
    let (_interest, newly_activated) = self
      .engine
      .begin_org_load_cold(org_id)
      .await
      .map_err(resolve_auth_error)?;
    if newly_activated {
      // Drop the pre-registration plane snapshot and reload once after Infra
      // confirms this core's invalidation interest bit.
      self
        .plane
        .apply_invalidation(OrgInvalidation::org(org_id, Tso::ZERO));
      org_lookup = self.plane.resolve_auth(&effective, timeout, abort).await?;
    }
    let org_id = org_lookup.identity.org_id;
    if self
      .engine
      .is_account_frozen(org_id, org_lookup.identity.role_name.as_str(), timeout)
      .await
      .map_err(resolve_auth_error)?
    {
      return Err(BaseError::Auth);
    }
    let snapshot = self
      .engine
      .pg_role_snapshot(org_id, org_lookup.identity.role_id, timeout)
      .await
      .map_err(resolve_auth_error)?
      .ok_or(BaseError::Auth)?;
    // The role row must belong to the resolved org; an identifier owned by
    // another org never authorizes this session.
    let role = snapshot
      .pg_role_of(org_lookup.identity.role_id)
      .filter(|role| role.org_id == org_id)
      .ok_or(BaseError::Auth)?;
    if !role.can_login {
      return Err(BaseError::Auth);
    }
    let db_auth = if req.database_name.is_empty() {
      let db_id = role.allowed_db_id.ok_or(BaseError::Auth)?;
      self
        .engine
        .resolve_pg_db_auth(org_id, DbLookupKey::Id(db_id), timeout)
        .await
        .map_err(resolve_auth_error)?
    } else {
      let norm = normalize_db_name(req.database_name);
      self
        .engine
        .resolve_pg_db_auth(org_id, DbLookupKey::Name(norm), timeout)
        .await
        .map_err(resolve_auth_error)?
    }
    .ok_or(BaseError::Catalog("database"))?;
    let database = &db_auth.meta;
    if !database.allow_connections {
      return Err(BaseError::Auth);
    }
    if !role_can_access_db(role, database, &snapshot, &db_auth.connect_role_set) {
      return Err(BaseError::Auth);
    }
    {
      let mut dir = self.engine.catalog.dir.borrow_mut();
      if dir.database_meta(org_id, database.db_id) != Some(database) {
        dir.insert_database_meta(org_id, database.clone());
      }
    }
    // The database scope is loaded after SCRAM succeeds, inside
    // `validate_session_access`, so an unauthenticated peer cannot trigger
    // catalog reads.
    let startup_role = self
      .engine
      .resolve_pg_role_default(org_id, role.role_id, database.db_id, timeout)
      .await
      .map_err(resolve_auth_error)?;
    validate_startup_role(
      role,
      database.db_id,
      &snapshot,
      startup_role.as_ref().map(|(id, name)| (*id, name.as_str())),
    )
    .map_err(|reject| match reject {
      StartupRoleReject::Missing(_) | StartupRoleReject::NotGranted => BaseError::Permission,
      StartupRoleReject::DatabaseScope => {
        BaseError::InvalidParameter("configured startup role is bound to another database")
      }
    })?;
    let role_cap = org_lookup.role_cap();
    let identity = SessionIdentity {
      db_id: database.db_id,
      db_name: database.name.clone(),
      db_ceiling: database.timeout_ceiling,
      ..org_lookup.identity
    };
    Ok(AuthLookup {
      identity,
      valid_until_us: org_lookup.valid_until_us,
      credential: org_lookup.credential,
      bypass_rls: org_lookup.bypass_rls,
      org_cap: org_lookup.org_cap,
      engine_cap: org_lookup.engine_cap,
      db_cap: database.max_conn,
      role_cap,
    })
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease, BaseError> {
    // The shared plane recomputes every layer from its resident snapshot, so
    // the mapped payload only has to carry the identity and database cap.
    let org_lookup = OrgAuthLookup {
      bound_db: false,
      identity: lookup.identity.clone(),
      valid_until_us: lookup.valid_until_us,
      credential: lookup.credential.clone(),
      bypass_rls: lookup.bypass_rls,
      org_cap: lookup.org_cap,
      engine_cap: lookup.engine_cap,
      db_cap: lookup.db_cap,
      role_conn_limit: role_conn_limit(lookup.role_cap),
      // The lease path only needs identity and caps; ACLs stay on the
      // authenticated wire lookup rather than the quota request.
      acl_li: Vec::new(),
      dedicated_db_id: None,
      grant_db_li: Vec::new(),
    };
    self
      .plane
      .acquire_conn_lease(&org_lookup, timeout, abort)
      .await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> Result<(), BaseError> {
    self.plane.release_conn_lease(lease).await
  }
}

/// Converts the normalized access-layer role cap back into `rolconnlimit`.
///
/// `None` restores the inheriting `-1`, while `Some(0)` stays a denial and must
/// never be widened to the unlimited sentinel.
#[inline]
fn role_conn_limit(role_cap: Option<u32>) -> i32 {
  match role_cap {
    None => -1,
    Some(cap) => i32::try_from(cap).unwrap_or(i32::MAX),
  }
}

/// Normalizes one `pg_authid.rolconnlimit` value.
///
/// A negative value inherits the outer layers, zero forbids every login and a
/// positive value is a hard cap.
#[inline]
fn role_cap_from_conn_limit(conn_limit: i32) -> Option<u32> {
  match conn_limit {
    0 => Some(0),
    limit if limit > 0 => Some(u32::try_from(limit).unwrap_or(u32::MAX)),
    _ => None,
  }
}

/// Builds the shared identity of one catalog role.
///
/// The embedded tests and the seeded instance share this conversion so the
/// identity fields never drift from the catalog descriptors.
#[must_use]
pub fn session_identity(org: &OrgMeta, database: &DatabaseMeta, role: &OrgRole) -> SessionIdentity {
  SessionIdentity {
    user_id: role.user_id,
    engine: EngineKind::Pg,
    org_id: org.org_id,
    org_name: org.name.clone(),
    db_id: database.db_id,
    db_name: database.name.clone(),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope: role.scope,
    is_superuser: role.scope == RoleScope::ClusterSuperuser,
    can_replicate: role.can_replicate,
    require_tls: org.require_tls,
    org_ceiling: org.timeout_ceiling,
    db_ceiling: database.timeout_ceiling,
    role_ceiling: role.timeout_ceiling,
  }
}

/// Builds one resolved login from catalog descriptors.
#[must_use]
pub fn auth_lookup(org: OrgMeta, database: DatabaseMeta, role: OrgRole) -> AuthLookup {
  let identity = session_identity(&org, &database, &role);
  let credential = role.scram_verifier().map_or(AuthCredential::None, |raw| {
    AuthCredential::ScramSha256(raw.to_vec())
  });
  AuthLookup {
    identity,
    valid_until_us: role.valid_until_us,
    credential,
    bypass_rls: role.bypass_rls,
    org_cap: org.max_conn,
    engine_cap: 0,
    db_cap: database.max_conn,
    role_cap: role_cap_from_conn_limit(role.conn_limit),
  }
}

/// Converts one protocol-neutral login error back into a wire diagnostic.
pub fn auth_diag(err: BaseError) -> Box<PgDiag> {
  match err {
    BaseError::Catalog(_) => pg_error(SQLSTATE_INVALID_CATALOG_NAME, "database does not exist"),
    other => Box::new(other.to_diag()),
  }
}
