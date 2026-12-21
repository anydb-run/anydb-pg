//! Deterministic authentication, catalog rows and admission accounting.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, OrgId, RoleId, RoleScope,
  TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::DatabaseMeta;
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_org::{EnabledEngineSet, OrgMeta, OrgRole};
use anydb_pg_proto::{AuthLookup, ServerSecret};
use hio::sync::AbortToken;

use super::{DATABASE, ORG, PASSWORD, SALT, USER};

/// Observations recorded by the authentication mock.
#[derive(Debug, Default)]
pub struct AuthProbe {
  /// Number of catalog lookups.
  pub lookup_cnt: usize,
  /// Number of admission slots acquired.
  pub acquire_cnt: usize,
  /// Number of admission slots released.
  pub release_cnt: usize,
}

/// Deterministic authentication and connection admission.
pub struct MockAuth {
  /// Org row.
  pub org: OrgMeta,
  /// Database row.
  pub database: DatabaseMeta,
  /// Role row.
  pub role: OrgRole,
  /// Live connection count.
  pub live: Cell<u32>,
  /// Unified authentication clock in Unix microseconds.
  pub now_us: Cell<u64>,
  /// Rejection threshold; zero means unlimited.
  pub max_live: u32,
  /// Optional observation sink shared with the test.
  pub probe: Option<Rc<RefCell<AuthProbe>>>,
}

impl MockAuth {
  /// Builds a catalog with one role, database and org.
  pub fn new() -> Self {
    let secret =
      ServerSecret::from_password(PASSWORD.as_bytes(), SALT, 4_096).expect("mock SCRAM secret");
    let org = OrgMeta {
      org_id: OrgId::new(7),
      name: ORG.into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    };
    let database = DatabaseMeta {
      pg_oid: 16_384,
      db_id: DatabaseId::new(9),
      owner_role_id: RoleId::new(3),
      name: DATABASE.into(),
      datlocale: "C".into(),
      datlocprovider: 'c',
      encoding: 6,
      collate: "C".into(),
      ctype: "C".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
      phys_extent_li: Vec::new(),
      phys_alloc_cursor: 0,
    };
    let role = OrgRole {
      user_id: None,
      role_id: RoleId::new(3),
      org_id: OrgId::new(7),
      engine: EngineKind::Pg,
      pg_oid: 16_385,
      name: USER.into(),
      credential: AuthCredential::ScramSha256(secret.encode().into_bytes()),
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(DatabaseId::new(9)),
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: true,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    Self {
      org,
      database,
      role,
      live: Cell::new(0),
      now_us: Cell::new(1_800_000_000_000_000),
      max_live: 0,
      probe: None,
    }
  }

  /// Shares an observation sink with the test.
  pub fn with_probe(mut self, probe: Rc<RefCell<AuthProbe>>) -> Self {
    self.probe = Some(probe);
    self
  }

  /// Sets the org statement ceiling.
  pub fn with_statement_ceiling(mut self, ms: u64) -> Self {
    self.org.timeout_ceiling.statement_ms = ms;
    self
  }

  /// Sets the org TLS requirement.
  pub fn with_require_tls(mut self, require: bool) -> Self {
    self.org.require_tls = require;
    self
  }

  /// Sets the admission threshold.
  pub fn with_max_live(mut self, max: u32) -> Self {
    self.max_live = max;
    self
  }
}

impl Default for MockAuth {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl EngineAuthSpi for MockAuth {
  type Lookup = AuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Self::Lookup, BaseError> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().lookup_cnt += 1;
    }
    let resolved = req.resolve();
    let Some(org) = resolved.org_name else {
      return Err(BaseError::Auth);
    };
    if org != ORG || resolved.role_name != USER {
      return Err(BaseError::Auth);
    }
    if self
      .role
      .valid_until_us
      .is_some_and(|until| until <= self.now_us.get())
    {
      return Err(BaseError::Auth);
    }
    Ok(mock_lookup(&self.org, &self.database, &self.role))
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<ConnLease, BaseError> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().acquire_cnt += 1;
    }
    let live = self.live.get();
    if self.max_live != 0 && live >= self.max_live {
      return Err(BaseError::LimitExceeded("connection"));
    }
    self.live.set(live.saturating_add(1));
    let identity = &lookup.identity;
    Ok(ConnLease::new(
      EngineKind::Pg,
      identity.org_id,
      identity.db_id,
      identity.role_id,
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> Result<(), BaseError> {
    self.live.set(self.live.get().saturating_sub(1));
    if let Some(probe) = &self.probe {
      probe.borrow_mut().release_cnt += 1;
    }
    Ok(())
  }
}

/// Builds the shared identity of one mock catalog row.
pub fn mock_identity(org: &OrgMeta, database: &DatabaseMeta, role: &OrgRole) -> SessionIdentity {
  SessionIdentity {
    user_id: None,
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

/// Builds one resolved login from mock catalog rows.
pub fn mock_lookup(org: &OrgMeta, database: &DatabaseMeta, role: &OrgRole) -> AuthLookup {
  let credential = role.scram_verifier().map_or(AuthCredential::None, |raw| {
    AuthCredential::ScramSha256(raw.to_vec())
  });
  AuthLookup {
    identity: mock_identity(org, database, role),
    valid_until_us: role.valid_until_us,
    credential,
    bypass_rls: role.bypass_rls,
    org_cap: org.max_conn,
    engine_cap: 0,
    db_cap: database.max_conn,
    role_cap: match role.conn_limit {
      0 => Some(0),
      limit if limit > 0 => Some(u32::try_from(limit).unwrap_or(u32::MAX)),
      _ => None,
    },
  }
}
