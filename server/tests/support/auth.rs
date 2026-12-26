//! Deterministic authentication, catalog rows and admission accounting.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{AuthCredential, DatabaseId, OrgId, RoleId, TimeoutCeiling};
use anydb_catalog::DatabaseMeta;
use anydb_pg_proto::{AuthLookup, ServerSecret};
use anydb_spi_tenant::{
  AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity, TenantErr,
  TenantGate, TenantResult,
};
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, DeadlineMs, EngineId, PrincipalId, ResourceId, TenantId,
};
use hio_sync::AbortToken;

use super::{DATABASE, ORG, PASSWORD, SALT, USER};

/// Mock tenant row owned by [`MockAuth`].
#[derive(Debug, Clone)]
pub struct MockOrg {
  pub tenant_id: TenantId,
  pub name: String,
  pub timeout_ceiling: TimeoutCeiling,
  pub max_conn: u32,
  pub require_tls: bool,
}

/// Mock role row owned by [`MockAuth`].
#[derive(Debug, Clone)]
pub struct MockRole {
  pub role_id: RoleId,
  pub name: String,
  pub credential: AuthCredential,
  pub is_superuser: bool,
  pub bypass_rls: bool,
  pub can_replicate: bool,
  pub conn_limit: i32,
  pub valid_until_us: Option<u64>,
  pub timeout_ceiling: TimeoutCeiling,
}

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
  /// Tenant row.
  pub org: MockOrg,
  /// Database row.
  pub database: DatabaseMeta,
  /// Role row.
  pub role: MockRole,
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
    let org = MockOrg {
      tenant_id: TenantId::new(7).expect("tenant"),
      name: String::from(ORG),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
    };
    let _ = OrgId::new(7);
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
    let role = MockRole {
      role_id: RoleId::new(3),
      name: String::from(USER),
      credential: AuthCredential::ScramSha256(secret.encode().into_bytes()),
      is_superuser: false,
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

  fn check_gate(&self, _tenant_id: TenantId) -> TenantGate {
    TenantGate {
      require_tls: self.org.require_tls,
      ..TenantGate::default()
    }
  }

  async fn authorize(
    &self,
    _session: &AuthSession,
    _resource_id: ResourceId,
    _cap: CapMask,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<bool> {
    Ok(true)
  }

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().lookup_cnt += 1;
    }
    let resolved = req.resolve();
    let Some(org) = resolved.tenant_name else {
      return Err(TenantErr::InvalidCredential);
    };
    if org != ORG || resolved.principal_name != USER {
      return Err(TenantErr::InvalidCredential);
    }
    if self
      .role
      .valid_until_us
      .is_some_and(|until| until <= self.now_us.get())
    {
      return Err(TenantErr::InvalidCredential);
    }
    Ok(mock_lookup(&self.org, &self.database, &self.role))
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<ConnLease> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().acquire_cnt += 1;
    }
    let live = self.live.get();
    if self.max_live != 0 && live >= self.max_live {
      return Err(TenantErr::QuotaExceeded);
    }
    self.live.set(live.saturating_add(1));
    let identity = &lookup.identity;
    Ok(ConnLease::new(
      identity.tenant_id,
      identity.principal_id,
      EngineId::PG,
      u64::from(live + 1),
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> TenantResult<()> {
    self.live.set(self.live.get().saturating_sub(1));
    if let Some(probe) = &self.probe {
      probe.borrow_mut().release_cnt += 1;
    }
    Ok(())
  }
}

fn min_nonzero_ms(a: u64, b: u64, c: u64) -> u64 {
  let mut best = u64::MAX;
  for v in [a, b, c] {
    if v != 0 {
      best = best.min(v);
    }
  }
  best
}

/// Builds the shared identity of one mock catalog row.
pub fn mock_identity(org: &MockOrg, database: &DatabaseMeta, role: &MockRole) -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: org.tenant_id,
    tenant_name: org.name.as_str().into(),
    db_id: SpiDatabaseId::new(database.db_id.get()),
    db_name: database.name.as_str().into(),
    principal_id: PrincipalId::new(role.role_id.get()).expect("principal"),
    principal_name: role.name.as_str().into(),
    is_superuser: role.is_superuser,
    is_system: false,
    can_replicate: role.can_replicate,
    require_tls: org.require_tls,
    timeout_ceiling_ms: min_nonzero_ms(
      org.timeout_ceiling.statement_ms,
      database.timeout_ceiling.statement_ms,
      role.timeout_ceiling.statement_ms,
    ),
  }
}

/// Builds one resolved login from mock catalog rows.
pub fn mock_lookup(org: &MockOrg, database: &DatabaseMeta, role: &MockRole) -> AuthLookup {
  AuthLookup {
    identity: mock_identity(org, database, role),
    valid_until_us: role.valid_until_us,
    credential: role.credential.clone(),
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
