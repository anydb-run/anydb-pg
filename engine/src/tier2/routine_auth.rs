//! Routine ownership checks and `SECURITY DEFINER` identity resolution.

use anydb_base::{EngineKind, RoleId, RoleScope, TimeoutBudget};
use anydb_engine_spi::SessionIdentity;
use anydb_spi_kv::KvStore;
use anydb_org::OrgRole;
use anydb_pg_err::{SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_UNDEFINED_OBJECT};
use anydb_pg_proto::{PgResult, pg_error};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{engine::EngineCtx, sql::exec_bridge::store_diag};

/// Requires caller ownership of one existing routine.
///
/// A missing persisted owner is rejected instead of silently authorizing the
/// caller: an ownerless row is a corrupt definition, and letting a
/// non-superuser use it would grant a routine it never owned.
pub(crate) async fn require_routine_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
  owner_role_id: Option<RoleId>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser {
    return Ok(());
  }
  let Some(owner_id) = owner_role_id else {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("function {sig_text} has no recorded owner"),
    ));
  };
  if owner_id == auth.role_id || role_inherits_owner(engine, auth, owner_id, budget).await? {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("must be owner of function {sig_text}"),
  ))
}

pub(crate) async fn role_inherits_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  owner_id: RoleId,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  let snapshot = engine
    .org_snapshot(auth.org_id, budget)
    .await
    .map_err(store_diag)?;
  let Some(owner_name) = snapshot.role_of(owner_id).map(|role| role.name.clone()) else {
    return Ok(false);
  };
  let mut name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
  for role in &snapshot.role_li {
    name_by_id.insert(role.role_id, role.name.clone());
  }
  let member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)> = snapshot
    .role_member_li
    .iter()
    .filter_map(|edge| {
      Some((
        name_by_id.get(&edge.role_id)?.clone(),
        name_by_id.get(&edge.member_id)?.clone(),
      ))
    })
    .collect();
  Ok(anydb_plan::resolve_role_member(
    &member_li,
    auth.role_name.as_str(),
    owner_name.as_str(),
  ))
}

/// Resolves the execution identity of one `SECURITY DEFINER` routine.
///
/// The identity is always the persisted creator role. A disappeared or
/// out-of-scope owner is rejected instead of falling back to the invoker,
/// which would downgrade the definer guarantee. A non-superuser owner must be
/// allowed on the current database and must not have expired.
pub(crate) async fn definer_identity<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
  now_micro: i64,
  budget: TimeoutBudget,
) -> PgResult<(SessionIdentity, bool)> {
  let owner = engine
    .tier2
    .routine_owner_of(auth.org_id, auth.db_id, sig_text);
  let role = match owner {
    Some(owner) => engine
      .org_store()
      .map_err(store_diag)?
      .get_role(auth.org_id, EngineKind::Pg, owner, budget)
      .await
      .map_err(store_diag)?,
    None => None,
  };
  definer_identity_in(auth, sig_text, owner, role.as_ref(), now_micro)
}

/// Materializes a definer identity from an already resolved owner role.
///
/// The synchronous SQL-routine evaluator resolves the owner from the resident
/// org snapshot, so it shares the exact validation and diagnostics of the
/// asynchronous path instead of duplicating the fail-closed rules.
pub(crate) fn definer_identity_in(
  auth: &SessionIdentity,
  sig_text: &str,
  owner: Option<RoleId>,
  role: Option<&OrgRole>,
  now_micro: i64,
) -> PgResult<(SessionIdentity, bool)> {
  let Some(owner) = owner else {
    return Err(pg_error(
      "55000",
      format!("SECURITY DEFINER function \"{sig_text}\" has no recorded owner role"),
    ));
  };
  let Some(role) = role else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!(
        "owner role {} of SECURITY DEFINER function \"{sig_text}\" does not exist",
        owner.get()
      ),
    ));
  };
  if role.scope != RoleScope::ClusterSuperuser {
    if let Some(allowed) = role.allowed_db_id
      && allowed != auth.db_id
    {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!(
          "owner role \"{}\" of SECURITY DEFINER function \"{sig_text}\" is not allowed on this database",
          role.name.as_str()
        ),
      ));
    }
    if let Some(until) = role.valid_until_us
      && i64::try_from(until).unwrap_or(i64::MAX) <= now_micro
    {
      return Err(pg_error(
        "28000",
        format!(
          "owner role \"{}\" of SECURITY DEFINER function \"{sig_text}\" has expired",
          role.name.as_str()
        ),
      ));
    }
  }
  let mut identity = auth.clone();
  identity.role_id = role.role_id;
  identity.role_name = role.name.clone();
  identity.scope = role.scope;
  identity.is_superuser = role.scope == RoleScope::ClusterSuperuser;
  identity.can_replicate = role.can_replicate;
  identity.role_ceiling = role.timeout_ceiling;
  let bypass = role.bypass_rls || identity.is_superuser;
  Ok((identity, bypass))
}
