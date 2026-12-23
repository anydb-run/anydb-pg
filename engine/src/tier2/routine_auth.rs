//! Routine ownership checks and `SECURITY DEFINER` identity resolution.

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget};
use anydb_pg_err::{SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_UNDEFINED_OBJECT};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::PrincipalId;
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  engine::{EngineCtx, PgRoleRecord},
  sql::exec_bridge::store_diag,
};

/// Requires caller ownership of one existing routine.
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
  if owner_id == RoleId::new(auth.principal_id.get())
    || role_inherits_owner(engine, auth, owner_id, budget).await?
  {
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
  let org_id = OrgId::new(auth.tenant_id.get());
  let snapshot = engine
    .org_snapshot(org_id, budget)
    .await
    .map_err(store_diag)?;
  let Some(owner_name) = snapshot.role_of(owner_id).map(|role| role.name.clone()) else {
    return Ok(false);
  };
  let mut name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
  for role in &snapshot.role_li {
    name_by_id.insert(role.role_id, LocalHipStr::from(role.name.as_str()));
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
    auth.principal_name.as_ref(),
    owner_name.as_str(),
  ))
}

/// Resolves the execution identity of one `SECURITY DEFINER` routine.
pub(crate) async fn definer_identity<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
  now_micro: i64,
  budget: TimeoutBudget,
) -> PgResult<(SessionIdentity, bool)> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let owner = engine
    .tier2
    .routine_owner_of(org_id, DatabaseId::new(auth.db_id.get()), sig_text);
  let role = match owner {
    Some(owner) => engine
      .get_role(org_id, owner, budget)
      .await
      .map_err(store_diag)?,
    None => None,
  };
  definer_identity_in(auth, sig_text, owner, role.as_ref(), now_micro)
}

/// Materializes a definer identity from an already resolved owner role.
pub(crate) fn definer_identity_in(
  auth: &SessionIdentity,
  sig_text: &str,
  owner: Option<RoleId>,
  role: Option<&PgRoleRecord>,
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
  if !role.superuser {
    if let Some(allowed) = role.allowed_db_id
      && allowed != DatabaseId::new(auth.db_id.get())
    {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!(
          "owner role \"{}\" of SECURITY DEFINER function \"{sig_text}\" is not allowed on this database",
          role.name
        ),
      ));
    }
    if let Some(until) = role.valid_until_us
      && until <= now_micro
    {
      return Err(pg_error(
        "28000",
        format!(
          "owner role \"{}\" of SECURITY DEFINER function \"{sig_text}\" has expired",
          role.name
        ),
      ));
    }
  }
  let mut identity = auth.clone();
  if let Some(pid) = PrincipalId::new(role.role_id.get()) {
    identity.principal_id = pid;
  }
  identity.principal_name = Box::from(role.name.as_str());
  identity.is_superuser = role.superuser;
  identity.can_replicate = role.can_replicate;
  if role.timeout_ceiling.statement_ms != 0 && role.timeout_ceiling.statement_ms != u64::MAX {
    identity.timeout_ceiling_ms = role.timeout_ceiling.statement_ms;
  }
  let bypass = role.bypass_rls || identity.is_superuser;
  Ok((identity, bypass))
}
