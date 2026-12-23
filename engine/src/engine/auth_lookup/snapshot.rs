//! Cached tenant identity snapshot, membership closure and PG access rules.

use core::mem::{size_of, size_of_val};

use anydb_base::{DatabaseId, OrgId, PgDiag, RoleId, TimeoutCeiling, Tso};
use anydb_catalog::DatabaseMeta;
use anydb_pg_err::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_pg_proto::pg_error;
use anydb_pg_sysview::PgRoleMeta;
use anydb_plan::resolve_role_member;
use anydb_rel_sys::{PrincipalPgRow, PrincipalRow};
use anydb_spi_tenant::CapMask;
use anydb_tenant::{CAP_TENANT_ADMIN, TenantMeta};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use crate::engine::{PUBLIC_ROLE_ID, seed_oid};

/// PostgreSQL-enriched principal role record loaded from R03 static tables
/// (`principal`, `principal_pg`, `credential`, and `grant`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgRoleRecord {
  /// Principal/role identifier.
  pub role_id: RoleId,
  /// Owning tenant identifier.
  pub org_id: OrgId,
  /// PostgreSQL catalog OID.
  pub pg_oid: u32,
  /// Role name unique within the tenant.
  pub name: String,
  /// `rolsuper` flag.
  pub superuser: bool,
  /// Unified control-plane capability bitmask.
  pub cap_mask: CapMask,
  /// Optional database restriction derived from dedicated grants.
  pub allowed_db_id: Option<DatabaseId>,
  /// `rolcanlogin` flag.
  pub can_login: bool,
  /// `rolcreatedb` flag.
  pub can_create_db: bool,
  /// `rolcreaterole` flag.
  pub can_create_role: bool,
  /// `rolbypassrls` flag.
  pub bypass_rls: bool,
  /// `rolreplication` flag.
  pub can_replicate: bool,
  /// `rolconnlimit` (`-1` inherits outer caps).
  pub conn_limit: i32,
  /// Password expiration timestamp in microseconds.
  pub valid_until_us: Option<i64>,
  /// Effective per-role timeout ceiling.
  pub timeout_ceiling: TimeoutCeiling,
  /// Administrative disable flag from `principal.disabled`.
  pub disabled: bool,
  /// Frozen account flag from `principal.frozen`.
  pub frozen: bool,
  /// Active SCRAM-SHA-256 verifier bytes if bound.
  pub scram_verifier: Option<Vec<u8>>,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Last update timestamp (epoch ms).
  pub updated_ms: u64,
}

impl PgRoleRecord {
  /// Projects this record onto `anydb_pg_sysview`'s role metadata view.
  #[must_use]
  pub fn to_pg_role_meta(&self) -> PgRoleMeta {
    PgRoleMeta {
      role_id: self.role_id,
      org_id: self.org_id,
      pg_oid: self.pg_oid,
      name: self.name.clone(),
      superuser: self.superuser,
      cap_mask: self.cap_mask,
      allowed_db_id: self.allowed_db_id,
      can_login: self.can_login,
      can_create_db: self.can_create_db,
      can_create_role: self.can_create_role,
      bypass_rls: self.bypass_rls,
      can_replicate: self.can_replicate,
      conn_limit: self.conn_limit,
      valid_until_us: self.valid_until_us,
      timeout_ceiling: self.timeout_ceiling,
    }
  }

  /// SCRAM-SHA-256 verifier bytes when present.
  #[inline]
  #[must_use]
  pub fn scram_verifier(&self) -> Option<&[u8]> {
    self.scram_verifier.as_deref()
  }

  /// Builds the `principal` static table row representing this role.
  #[must_use]
  pub fn to_principal_row(&self, now_ms: u64) -> PrincipalRow {
    PrincipalRow {
      principal_id: self.role_id.get(),
      tenant_id: self.org_id.get(),
      name: self.name.clone(),
      kind: 1,
      disabled: self.disabled,
      frozen: self.frozen,
      created_ms: if self.created_ms == 0 {
        now_ms
      } else {
        self.created_ms
      },
      updated_ms: now_ms,
    }
  }

  /// Builds the `principal_pg` extension row representing this role.
  #[must_use]
  pub fn to_principal_pg_row(&self) -> PrincipalPgRow {
    PrincipalPgRow {
      principal_id: self.role_id.get(),
      tenant_id: self.org_id.get(),
      pg_oid: if self.pg_oid != 0 {
        self.pg_oid
      } else {
        seed_oid(&self.name)
      },
      can_login: self.can_login,
      superuser: self.superuser,
      can_create_db: self.can_create_db,
      can_create_role: self.can_create_role,
      bypass_rls: self.bypass_rls,
      can_replicate: self.can_replicate,
      conn_limit: self.conn_limit,
      valid_until_us: self.valid_until_us,
    }
  }
}

/// Role membership edge (`role_id` granted to `member_id`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgRoleMember {
  /// Owning tenant identifier.
  pub org_id: OrgId,
  /// Granted role identifier.
  pub role_id: RoleId,
  /// Member principal identifier.
  pub member_id: RoleId,
  /// Grantor principal identifier.
  pub grantor_id: RoleId,
  /// Whether `WITH ADMIN OPTION` was granted.
  pub admin_option: bool,
}

/// Explicit database connect grant loaded from `grant` (`resource_id != 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PgDbGrant {
  /// Owning tenant identifier.
  pub org_id: OrgId,
  /// Target database identifier.
  pub db_id: DatabaseId,
  /// Grantee role identifier.
  pub role_id: RoleId,
}

/// Immutable tenant-wide `_sys` snapshot cached per worker core.
///
/// The snapshot comes from one HLC snapshot timestamp across `tenant`,
/// `principal`, `principal_pg`, `principal_member`, `grant`, and `credential`.
#[derive(Debug, Clone)]
pub(crate) struct OrgSnapshot {
  pub org_meta: Option<TenantMeta>,
  pub read_ts: Tso,
  pub role_li: Vec<PgRoleRecord>,
  pub role_idx_map: HashMap<RoleId, usize>,
  pub role_member_li: Vec<PgRoleMember>,
  pub pg_edge_map: HashMap<RoleId, Vec<RoleId>>,
  pub pg_pair_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  pub grant_set: HashSet<(DatabaseId, RoleId)>,
  pub approx_bytes: usize,
}

impl OrgSnapshot {
  pub(crate) fn from_sys(
    org_meta: Option<TenantMeta>,
    read_ts: Tso,
    role_li: Vec<PgRoleRecord>,
    role_member_li: Vec<PgRoleMember>,
    grant_li: Vec<PgDbGrant>,
  ) -> Self {
    let mut role_idx_map = HashMap::default();
    let mut pg_name_map: HashMap<RoleId, &str> = HashMap::default();
    for (idx, role) in role_li.iter().enumerate() {
      role_idx_map.insert(role.role_id, idx);
      pg_name_map.insert(role.role_id, role.name.as_str());
    }
    let mut pg_edge_map: HashMap<RoleId, Vec<RoleId>> = HashMap::default();
    let mut pg_pair_li = Vec::with_capacity(role_member_li.len());
    for member in &role_member_li {
      pg_edge_map
        .entry(member.member_id)
        .or_default()
        .push(member.role_id);
      if let (Some(granted), Some(holder)) = (
        pg_name_map.get(&member.role_id),
        pg_name_map.get(&member.member_id),
      ) {
        pg_pair_li.push((LocalHipStr::from(*granted), LocalHipStr::from(*holder)));
      }
    }
    drop(pg_name_map);
    let mut grant_set = HashSet::default();
    for grant in &grant_li {
      grant_set.insert((grant.db_id, grant.role_id));
    }
    let approx_bytes = snapshot_approx_bytes(
      org_meta.as_ref(),
      &role_li,
      &role_member_li,
      &pg_pair_li,
      &grant_li,
    );
    Self {
      org_meta,
      read_ts,
      role_li,
      role_idx_map,
      role_member_li,
      pg_edge_map,
      pg_pair_li,
      grant_set,
      approx_bytes,
    }
  }

  /// Weight charged to `OrgAuthCache`.
  #[inline]
  pub(crate) const fn approx_bytes(&self) -> usize {
    self.approx_bytes
  }

  #[inline]
  pub(crate) fn role_of(&self, role_id: RoleId) -> Option<&PgRoleRecord> {
    self
      .role_idx_map
      .get(&role_id)
      .and_then(|idx| self.role_li.get(*idx))
  }

  #[inline]
  pub(crate) fn pg_role_of(&self, role_id: RoleId) -> Option<&PgRoleRecord> {
    self.role_of(role_id)
  }

  #[inline]
  pub(crate) fn has_grant(&self, db_id: DatabaseId, role_id: RoleId) -> bool {
    self.grant_set.contains(&(db_id, role_id))
  }
}

fn snapshot_approx_bytes(
  org_meta: Option<&TenantMeta>,
  role_li: &[PgRoleRecord],
  role_member_li: &[PgRoleMember],
  pg_pair_li: &[(LocalHipStr<'static>, LocalHipStr<'static>)],
  grant_li: &[PgDbGrant],
) -> usize {
  let mut total = size_of::<OrgSnapshot>();
  if let Some(meta) = org_meta {
    total += size_of::<TenantMeta>() + meta.name.len();
  }
  for role in role_li {
    total += size_of::<PgRoleRecord>()
      + role.name.len()
      + role.scram_verifier().map_or(0, <[u8]>::len)
      + size_of::<(RoleId, usize)>();
  }
  total += role_member_li.len() * (size_of::<PgRoleMember>() + size_of::<RoleId>());
  for (granted, member) in pg_pair_li {
    total +=
      size_of::<(LocalHipStr<'static>, LocalHipStr<'static>)>() + granted.len() + member.len();
  }
  total += size_of_val(grant_li);
  total
}

/// Rejection reason of a configured `ALTER ROLE ... SET role` target.
pub(crate) enum StartupRoleReject<'a> {
  /// The configured target role no longer exists in the tenant.
  Missing(&'a str),
  /// The login role is no longer a member of the configured target role.
  NotGranted,
  /// The configured target role belongs to another database.
  DatabaseScope,
}

/// `(granted role, member role)` name pairs of one tenant snapshot.
pub(crate) fn role_member_pair_li(
  snapshot: &OrgSnapshot,
) -> &[(LocalHipStr<'static>, LocalHipStr<'static>)] {
  &snapshot.pg_pair_li
}

/// Whether `role` may open `database` through ownership, cap mask, grant, or membership.
pub(crate) fn role_can_access_db(
  role: &PgRoleRecord,
  database: &DatabaseMeta,
  snapshot: &OrgSnapshot,
  connect_role_set: &HashSet<RoleId>,
) -> bool {
  if role.disabled || role.frozen {
    return false;
  }
  if role.superuser
    || (role.cap_mask.raw() & CAP_TENANT_ADMIN) != 0
    || database.owner_role_id == role.role_id
    || role.allowed_db_id == Some(database.db_id)
    || connect_role_set.contains(&role.role_id)
    || connect_role_set.contains(&PUBLIC_ROLE_ID)
    || snapshot.has_grant(database.db_id, role.role_id)
  {
    return true;
  }
  let mut visited: HashSet<RoleId> = HashSet::default();
  let mut queue = vec![role.role_id];
  visited.insert(role.role_id);
  while let Some(cur) = queue.pop() {
    let Some(next_li) = snapshot.pg_edge_map.get(&cur) else {
      continue;
    };
    for &next in next_li {
      if !visited.insert(next) {
        continue;
      }
      if connect_role_set.contains(&next)
        || next == database.owner_role_id
        || snapshot.has_grant(database.db_id, next)
        || snapshot.pg_role_of(next).is_some_and(|granted| {
          granted.superuser
            || (granted.cap_mask.raw() & CAP_TENANT_ADMIN) != 0
            || granted.allowed_db_id == Some(database.db_id)
        })
      {
        return true;
      }
      queue.push(next);
    }
  }
  false
}

/// Rechecks a configured startup role before a session may assume it.
pub(crate) fn validate_startup_role<'a>(
  login: &PgRoleRecord,
  db_id: DatabaseId,
  snapshot: &OrgSnapshot,
  target: Option<(RoleId, &'a str)>,
) -> Result<(), StartupRoleReject<'a>> {
  let Some((target_id, target_name)) = target else {
    return Ok(());
  };
  let role = snapshot
    .pg_role_of(target_id)
    .ok_or(StartupRoleReject::Missing(target_name))?;
  if !login.superuser {
    if role.superuser {
      return Err(StartupRoleReject::NotGranted);
    }
    if !resolve_role_member(
      &snapshot.pg_pair_li,
      login.name.as_str(),
      role.name.as_str(),
    ) {
      return Err(StartupRoleReject::NotGranted);
    }
  }
  if let Some(allowed) = role.allowed_db_id
    && allowed != db_id
    && !role.superuser
  {
    return Err(StartupRoleReject::DatabaseScope);
  }
  Ok(())
}

/// Renders one startup-role rejection with its exact SQLSTATE.
pub(crate) fn startup_role_diag(reject: StartupRoleReject<'_>, db_name: &str) -> Box<PgDiag> {
  match reject {
    StartupRoleReject::Missing(name) => pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("role \"{name}\" configured by ALTER ROLE ... SET role does not exist"),
    ),
    StartupRoleReject::NotGranted => pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied: the configured startup role is no longer granted to this login",
    ),
    StartupRoleReject::DatabaseScope => pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("cannot set the configured startup role in database \"{db_name}\""),
    ),
  }
}
