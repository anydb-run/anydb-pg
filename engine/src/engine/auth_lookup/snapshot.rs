//! Cached `_sys` org snapshots and role access validation.

use core::mem::size_of;

use anydb_base::{DatabaseId, EngineKind, RoleId, RoleScope, Tso, UserId};
use anydb_catalog::DatabaseMeta;
use anydb_org::{DbGrant, OrgMeta, OrgRole, RoleMember, UserRecord};
use anydb_pg_err::{
  PgDiag, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_pg_proto::pg_error;
use anydb_plan::resolve_role_member;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::engine::PUBLIC_ROLE_ID;

/// Cached `_sys` role and membership graph of one org.
///
/// Database descriptors are deliberately excluded so neither cold nor warm
/// logins load or clone all `D` databases of an org; full database listing
/// lives exclusively in [`EngineCtx::ensure_org_dbs_loaded`] for `pg_database`.
#[derive(Debug)]
pub(crate) struct OrgSnapshot {
  /// Organization metadata row observed at `read_ts`.
  pub org_meta: Option<OrgMeta>,
  /// Single PD TSO snapshot timestamp at which this entry was loaded.
  pub read_ts: Tso,
  /// Live roles of the org.
  pub role_li: Vec<OrgRole>,
  /// Role membership edges of the org.
  pub role_member_li: Vec<RoleMember>,
  /// User master records of the org.
  pub user_li: Vec<UserRecord>,
  /// Database admission grants of the org.
  pub grant_li: Vec<DbGrant>,
  /// Position of each role id in `role_li` (first occurrence wins).
  role_pos_by_id: HashMap<RoleId, usize>,
  /// `Pg` membership adjacency; one BFS walk is `O(V + E)` without rebuilds.
  pg_edge_map: HashMap<RoleId, Vec<RoleId>>,
  /// `(granted, member)` name pairs of `Pg` roles, built once at load.
  pg_pair_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// Estimated resident byte size of this snapshot and its indices.
  byte_cnt: usize,
}

impl OrgSnapshot {
  /// Builds one `_sys` role/membership snapshot and computes its byte footprint.
  pub(super) fn from_sys(
    org_meta: Option<OrgMeta>,
    read_ts: Tso,
    role_li: Vec<OrgRole>,
    role_member_li: Vec<RoleMember>,
    user_li: Vec<UserRecord>,
    grant_li: Vec<DbGrant>,
  ) -> Self {
    // Role IDs are local to an engine, even in a shared org snapshot.
    let role_pos_by_id = role_li
      .iter()
      .enumerate()
      .filter(|(_, role)| role.engine == EngineKind::Pg)
      .map(|(index, role)| (role.role_id, index))
      .collect();
    let pg_edge_map = role_member_li.iter().fold(
      HashMap::default(),
      |mut map: HashMap<RoleId, Vec<RoleId>>, member| {
        if member.engine == EngineKind::Pg {
          map
            .entry(member.member_id)
            .or_default()
            .push(member.role_id);
        }
        map
      },
    );
    let mut name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
    for role in role_li.iter().filter(|role| role.engine == EngineKind::Pg) {
      name_by_id.insert(role.role_id, role.name.clone());
    }
    let pg_pair_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)> = role_member_li
      .iter()
      .filter(|edge| edge.engine == EngineKind::Pg)
      .filter_map(|edge| {
        Some((
          name_by_id.get(&edge.role_id)?.clone(),
          name_by_id.get(&edge.member_id)?.clone(),
        ))
      })
      .collect();
    let byte_cnt = snapshot_byte_cnt(
      org_meta.as_ref(),
      &role_li,
      &role_member_li,
      &pg_pair_li,
      &user_li,
      &grant_li,
    );
    Self {
      org_meta,
      read_ts,
      role_li,
      role_member_li,
      user_li,
      grant_li,
      role_pos_by_id,
      pg_edge_map,
      pg_pair_li,
      byte_cnt,
    }
  }

  /// Finds one user master record by identifier.
  pub(crate) fn user(&self, user_id: UserId) -> Option<&UserRecord> {
    self.user_li.iter().find(|user| user.user_id == user_id)
  }

  /// Whether one database grant exists for one user.
  pub(crate) fn has_grant(&self, db_id: DatabaseId, user_id: UserId) -> bool {
    self
      .grant_li
      .iter()
      .any(|grant| grant.db_id == db_id && grant.user_id == user_id)
  }

  /// Estimated resident byte footprint of this snapshot.
  #[inline]
  pub(crate) fn byte_cnt(&self) -> usize {
    self.byte_cnt
  }

  /// Role of one id, resolved through the resident position index.
  pub(crate) fn role_of(&self, role_id: RoleId) -> Option<&OrgRole> {
    self
      .role_pos_by_id
      .get(&role_id)
      .and_then(|pos| self.role_li.get(*pos))
  }

  /// `Pg` role of one id, resolved through the resident position index.
  pub(crate) fn pg_role_of(&self, role_id: RoleId) -> Option<&OrgRole> {
    self
      .role_of(role_id)
      .filter(|role| role.engine == EngineKind::Pg)
  }
}

/// Estimates resident bytes of one `_sys` role/membership snapshot.
fn snapshot_byte_cnt(
  org_meta: Option<&OrgMeta>,
  role_li: &[OrgRole],
  role_member_li: &[RoleMember],
  pg_pair_li: &[(LocalHipStr<'static>, LocalHipStr<'static>)],
  user_li: &[UserRecord],
  grant_li: &[DbGrant],
) -> usize {
  let mut total = size_of::<OrgSnapshot>();
  if let Some(meta) = org_meta {
    total += size_of::<OrgMeta>() + meta.name.len();
  }
  for role in role_li {
    total += size_of::<OrgRole>()
      + role.name.len()
      + role.scram_verifier().map_or(0, <[u8]>::len)
      + size_of::<(RoleId, usize)>();
  }
  total += role_member_li.len() * (size_of::<RoleMember>() + size_of::<RoleId>());
  for (granted, member) in pg_pair_li {
    total +=
      size_of::<(LocalHipStr<'static>, LocalHipStr<'static>)>() + granted.len() + member.len();
  }
  for user in user_li {
    total += size_of::<UserRecord>() + user.name.len();
  }
  total += size_of_val(grant_li);
  total
}
/// Rejection reason of a configured `ALTER ROLE ... SET role` target.
pub(crate) enum StartupRoleReject<'a> {
  /// The configured target role no longer exists in the org.
  Missing(&'a str),
  /// The login role is no longer a member of the configured target role.
  NotGranted,
  /// The configured target role belongs to another database.
  DatabaseScope,
}

/// `(granted role, member role)` name pairs of one org snapshot.
pub(crate) fn role_member_pair_li(
  snapshot: &OrgSnapshot,
) -> &[(LocalHipStr<'static>, LocalHipStr<'static>)] {
  &snapshot.pg_pair_li
}

/// Whether `role` may open `database` through ownership or membership.
pub(crate) fn role_can_access_db(
  role: &OrgRole,
  database: &DatabaseMeta,
  snapshot: &OrgSnapshot,
  connect_role_set: &HashSet<RoleId>,
) -> bool {
  // A login explicitly bound to a user record is admitted by the directory:
  // a default user only into its dedicated database, and an ordinary user only
  // into databases carrying an explicit grant. Schema and object privileges
  // remain separate engine checks.
  if let Some(user_id) = role.user_id {
    let Some(user) = snapshot
      .user(user_id)
      .filter(|user| user.org_id == role.org_id)
    else {
      return false;
    };
    if user.disabled {
      return false;
    }
    if let Some(dedicated) = user.dedicated_db_id {
      return dedicated == database.db_id;
    }
    return snapshot.has_grant(database.db_id, user_id);
  }
  if matches!(
    role.scope,
    RoleScope::ClusterSuperuser | RoleScope::OrgAdmin
  ) || database.owner_role_id == role.role_id
    || role.allowed_db_id == Some(database.db_id)
    || connect_role_set.contains(&role.role_id)
    || connect_role_set.contains(&PUBLIC_ROLE_ID)
  {
    return true;
  }
  let mut visited: HashSet<RoleId> = HashSet::new();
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
        || snapshot
          .pg_role_of(next)
          .is_some_and(|granted| granted.allowed_db_id == Some(database.db_id))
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
  login: &OrgRole,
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
  if login.scope != RoleScope::ClusterSuperuser {
    if role.scope == RoleScope::ClusterSuperuser {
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
    && role.scope != RoleScope::ClusterSuperuser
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
