//! Database and role DDL.

mod org_drop;
mod rollback;
mod usage_owner;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_catalog::{Error as CatalogError, OrgPolicy};
use anydb_net::pid_is_broadcast;
use anydb_pg_proto::{ServerSecret, random_salt};
use anydb_pg_sysview::{BackendSignal, BackendSignalKind};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_tenant::CAP_TENANT_ADMIN;
use hio::{Either, select};
pub use org_drop::PgTenantDestroy;
pub(super) use org_drop::{drop_database_by_id, exec_drop_org};
use rollback::rollback_created_database;
use usage_owner::{
  register_database_usage_owner, resolve_role_owner_user, sync_database_owner_usage,
};

use super::{
  acl_owner::resolve_owner_target,
  context::{DdlCtx, node_id_part_li},
  db_clone::{clone_database_from_template, resolve_database_id, resolve_role_by_name},
  default_acl::{RoleDefaultSyncReq, sync_role_default_guc},
  parse_util::{node_list_name, node_name},
  prelude::*,
  role_sql::{
    parse_db_bool_opt, parse_db_ident_opt, parse_role_def_opt, parse_timeout_set_li,
    sql_has_with_force,
  },
};
use crate::{Error as EmbedError, engine::normalize_db_name};

const ROLE_PASSWORD_ITER: u32 = 4_096;
/// Upper bound of the wait for terminated local sessions to unregister.
const DB_SESSION_DRAIN_MS: u64 = 500;

/// Rejects a cluster-wide administrative command issued by a non-superuser.
pub(super) fn require_superuser(auth: &SessionIdentity, action: &str) -> PgResult<()> {
  if auth.is_superuser || auth.is_system {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to {action}"),
    ))
  }
}

/// Allows superusers and roles holding `CAP_TENANT_ADMIN`.
pub(super) async fn require_tenant_admin<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  action: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser || auth.is_system {
    return Ok(());
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  if let Some(role) = engine
    .get_role(org_id, role_id, budget)
    .await
    .map_err(engine_diag)?
    && role.cap_mask.contains(CapMask::from_raw(CAP_TENANT_ADMIN))
  {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied to {action}"),
  ))
}

/// Rejects a policy or row-security change by a role that does not own `table`.
pub(super) fn require_table_owner(
  auth: &SessionIdentity,
  owner: RoleId,
  table: &str,
  action: &str,
) -> PgResult<()> {
  if auth.is_superuser || auth.is_system || owner == RoleId::new(auth.principal_id.get()) {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of table {table} to {action}"),
    ))
  }
}

pub(super) async fn exec_create_database<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &anydb_pg_parser::DatabaseDef,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let raw_name = node_list_name(arena, def.name)?;
  let name = normalize_db_name(&raw_name).to_owned();
  if resolve_database_id(engine, org_id, &name, budget)
    .await?
    .is_some()
  {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_DATABASE,
      format!("database \"{name}\" already exists"),
    ));
  }
  let (template_name, owner_name) = parse_create_db_opt(sql);
  let owner_role = match owner_name.as_deref() {
    Some(owner) if !owner.eq_ignore_ascii_case("default") => {
      Some(resolve_role_by_name(engine, org_id, owner, budget).await?)
    }
    _ => None,
  };
  let owner_role_id = owner_role.as_ref().map_or(role_id, |role| role.role_id);

  let template_db_id = match template_name.as_deref() {
    Some(tpl) => {
      let cached = resolve_database_id(engine, org_id, tpl, budget).await?;
      if cached.is_none()
        && !tpl.eq_ignore_ascii_case("template0")
        && !tpl.eq_ignore_ascii_case("template1")
      {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("template database \"{tpl}\" does not exist"),
        ));
      }
      cached
    }
    None => None,
  };

  let owner_user_id = Some(UserId::new(owner_role_id.get()));
  let created = pinned(|| engine.create_database_budget(org_id, &name, owner_role_id, budget))
    .await
    .map_err(|err| map_database_err(err, &name))?;
  if let Some(src_db_id) = template_db_id
    && let Err(err) = Box::pin(clone_database_from_template(
      engine,
      auth,
      src_db_id,
      created.db_id,
      owner_role_id,
      budget,
    ))
    .await
  {
    rollback_created_database(engine, auth, created.db_id, budget).await;
    return Err(err);
  }
  if let Some(owner_user_id) = owner_user_id
    && owner_user_id.get() != 0
    && let Err(err) =
      register_database_usage_owner(engine, org_id, created.db_id, owner_user_id, budget).await
  {
    rollback_created_database(engine, auth, created.db_id, budget).await;
    return Err(err);
  }
  Ok(())
}

pub(super) async fn exec_alter_database<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &anydb_pg_parser::DatabaseDef,
  raw_name: &str,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    budget,
    ..
  } = *ctx;
  let org_id = OrgId::new(auth.tenant_id.get());
  require_tenant_admin(engine, auth, "alter database", budget).await?;
  let name = normalize_db_name(raw_name);
  let Some(db_id) = resolve_database_id(engine, org_id, name, budget).await? else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  if let Some(raw_target) = parse_alter_db_rename(arena, def.option_li) {
    let target = normalize_db_name(&raw_target);
    if db_id == DatabaseId::new(auth.db_id.get()) {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot rename the currently open database",
      ));
    }
    if target != name
      && resolve_database_id(engine, org_id, target, budget)
        .await?
        .is_some()
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_DATABASE,
        format!("database \"{target}\" already exists"),
      ));
    }
    engine
      .rename_database_budget(org_id, db_id, target, budget)
      .await
      .map_err(|err| map_database_err(err, target))?;
    return Ok(());
  }
  let Some(mut db_meta) = engine
    .catalog
    .kv
    .get_database(org_id, db_id, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  let old_owner_role_id = db_meta.owner_role_id;
  let mut new_owner_user_id = None;
  if let Some(owner_li) = def.owner {
    let owner_name = node_list_name(arena, owner_li)?;
    let new_owner = resolve_owner_target(engine, auth, &owner_name, budget).await?;
    let fallback = Some(UserId::new(new_owner.get()));
    new_owner_user_id =
      Some(resolve_role_owner_user(engine, org_id, new_owner, fallback, budget).await?);
    db_meta.owner_role_id = new_owner;
  }
  if let Some(val) = parse_db_bool_opt(sql, "is_template") {
    db_meta.is_template = val;
  }
  if let Some(val) = parse_db_bool_opt(sql, "allow_connections") {
    db_meta.allow_connections = val;
  }
  apply_timeout_set(&parse_timeout_set_li(sql), &mut db_meta.timeout_ceiling);
  let org_policy = engine
    .get_org(org_id, budget)
    .await
    .map_err(engine_diag)?
    .map(|org| {
      let mut ceiling = TimeoutCeiling::default();
      if org.timeout_ceiling != 0 {
        ceiling.statement_ms = org.timeout_ceiling;
      }
      OrgPolicy::new(ceiling, 0)
    });
  engine
    .catalog
    .kv
    .update_database(org_id, &db_meta, org_policy, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?;
  engine
    .sync_database_ext_row(auth.tenant_id, &db_meta)
    .await
    .map_err(engine_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_database_meta(org_id, db_meta.clone());
  if db_meta.owner_role_id != old_owner_role_id
    && let Some(new_owner_user_id) = new_owner_user_id
  {
    sync_database_owner_usage(engine, org_id, db_meta.db_id, new_owner_user_id, budget).await?;
  }
  engine.bump_catalog_epoch(org_id, db_meta.db_id, None);
  engine.invalidate_org_cache(org_id);
  Ok(())
}

pub(super) async fn exec_alter_role<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &RoleDef,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let name = node_list_name(arena, def.name)?;
  let opts = parse_role_def_opt(arena, def, sql)?;
  let self_target = name.eq_ignore_ascii_case(auth.principal_name.as_ref());
  if !auth.is_superuser && !self_target {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to alter role \"{name}\""),
    ));
  }
  if !auth.is_superuser
    && (opts.superuser.is_some() || opts.bypass_rls.is_some() || opts.touches_role_attr())
  {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to alter role attributes",
    ));
  }
  if !opts.timeout_li.is_empty() && !auth.is_superuser {
    require_tenant_admin(engine, auth, "alter role timeout", budget).await?;
  }
  let Some(mut role) = engine
    .get_role_by_name(org_id, &name, budget)
    .await
    .map_err(engine_diag)?
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("role \"{name}\" does not exist"),
    ));
  };
  if let Some(can_login) = opts.can_login {
    role.can_login = can_login;
  }
  if let Some(can_create_db) = opts.can_create_db {
    role.can_create_db = can_create_db;
  }
  if let Some(can_create_role) = opts.can_create_role {
    role.can_create_role = can_create_role;
  }
  if let Some(can_replicate) = opts.can_replicate {
    role.can_replicate = can_replicate;
  }
  if let Some(pw_opt) = opts.password {
    role.scram_verifier = match pw_opt {
      Some(pw) => Some(password_verifier(pw.as_bytes())?),
      None => None,
    };
  }
  if let Some(target_role) = opts.set_role {
    let db_id = match opts.in_database {
      Some(db_name) => Some(
        resolve_database_id(engine, org_id, &db_name, budget)
          .await?
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_UNDEFINED_DATABASE,
              format!("database \"{db_name}\" does not exist"),
            )
          })?,
      ),
      None => None,
    };
    let req = RoleDefaultSyncReq {
      role: &role,
      db_id,
      target_role: &target_role,
    };
    sync_role_default_guc(engine, auth, req, budget).await?;
  }
  if let Some(bypass_rls) = opts.bypass_rls {
    role.bypass_rls = bypass_rls;
  }
  if let Some(superuser) = opts.superuser {
    role.superuser = superuser;
    if superuser {
      role.cap_mask = CapMask::ALL;
    }
  }
  apply_timeout_set(&opts.timeout_li, &mut role.timeout_ceiling);
  engine
    .alter_role_budget(&role, budget)
    .await
    .map_err(engine_diag)?;
  Ok(())
}

pub(super) fn apply_timeout_set(timeout_li: &[(TimeoutKind, u64)], ceiling: &mut TimeoutCeiling) {
  for &(kind, ms) in timeout_li {
    match kind {
      TimeoutKind::Statement => ceiling.statement_ms = ms,
      TimeoutKind::Transaction => ceiling.transaction_ms = ms,
      TimeoutKind::Lock => ceiling.lock_ms = ms,
      _ => {}
    }
  }
}

/// Drops every table, subscription, schema and catalog row of one database.
///
/// PostgreSQL refuses to drop the database the session is connected to, so the
/// wire connection keeps a stable namespace. Physical row ranges are queued for
/// the GC worker after the directory forgets them.
#[inline(never)]
pub(super) async fn exec_drop_database<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  require_tenant_admin(engine, auth, "drop database", budget).await?;
  let force = drop.force || sql_has_with_force(sql);
  for &node_id in arena.list_slice(drop.name_li) {
    let parts = node_id_part_li(arena, node_id);
    let Some(raw_name) = parts.last().cloned() else {
      continue;
    };
    let name = normalize_db_name(&raw_name);
    let db_id = resolve_database_id(engine, org_id, name, budget)
      .await?
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{name}\" does not exist"),
        )
      });
    let db_id = match db_id {
      Ok(db_id) => db_id,
      Err(_) if drop.if_exists => continue,
      Err(diag) => return Err(diag.into()),
    };
    if db_id == DatabaseId::new(auth.db_id.get()) {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot drop the currently open database",
      ));
    }
    if !force && active_db_session_cnt(engine, org_id, db_id, budget).await > 0 {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        format!("database \"{name}\" is being accessed by other users"),
      ));
    }
    if force {
      terminate_db_session_li(engine, org_id, db_id, budget).await;
      drain_db_session_li(engine, org_id, db_id, budget).await;
    }

    drop_database_by_id(engine, auth, db_id, budget).await?;
  }
  Ok(())
}

/// Drops org roles; role names are not schema-qualified.
pub(super) async fn exec_drop_role<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  require_tenant_admin(engine, auth, "drop role", budget).await?;
  for id in arena.list_slice(drop.name_li) {
    let part_li = node_id_part_li(arena, *id);
    let Some(name) = part_li.last().cloned() else {
      continue;
    };
    let Some(role) = engine
      .get_role_by_name(org_id, &name, budget)
      .await
      .map_err(engine_diag)?
    else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{name}\" does not exist"),
      ));
    };
    if role.superuser && !auth.is_superuser {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied to drop role \"{name}\""),
      ));
    }
    engine
      .drop_role_budget(org_id, role.role_id, budget)
      .await
      .map_err(engine_diag)?;
  }
  Ok(())
}

/// Creates one database-scoped or cluster-superuser role.
pub(super) async fn exec_create_role<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &RoleDef,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  require_tenant_admin(engine, auth, "create role", budget).await?;
  if !auth.is_superuser {
    let creator = engine
      .get_role(org_id, role_id, budget)
      .await
      .map_err(engine_diag)?;
    if !creator.is_some_and(|role| role.can_create_role) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "permission denied to create role",
      ));
    }
  }
  let opts = parse_role_def_opt(arena, def, sql)?;
  let superuser = opts.superuser.unwrap_or(false);
  let bypass_rls = opts.bypass_rls.unwrap_or(false);
  if (superuser || bypass_rls) && !auth.is_superuser {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to create superuser role",
    ));
  }
  let cap_mask = if superuser {
    CapMask::ALL
  } else {
    CapMask::from_raw(0)
  };
  let can_login = opts.can_login.unwrap_or(opts.is_user);
  let can_create_db = superuser || opts.can_create_db.unwrap_or(false);
  let can_create_role = superuser || opts.can_create_role.unwrap_or(false);
  let can_replicate = opts.can_replicate.unwrap_or(false);
  let scram_verifier = match opts.password.flatten() {
    Some(pw) => Some(password_verifier(pw.as_bytes())?),
    None => None,
  };
  let name = node_list_name(arena, def.name)?;
  pinned(|| {
    engine.create_role_budget(
      CreateRoleSpec {
        org_id,
        allowed_db_id: None,
        name: &name,
        superuser,
        cap_mask,
        can_login,
        can_create_db,
        can_create_role,
        bypass_rls,
        can_replicate,
        scram_verifier,
      },
      budget,
    )
  })
  .await
  .map_err(engine_diag)?;
  Ok(())
}

/// Counts active and parked sessions on this core and sibling worker cores.
async fn active_db_session_cnt<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> usize {
  engine.local_db_session_cnt(org_id, db_id)
    + engine.peer_db_session_cnt(org_id, db_id, budget).await
}

/// Delivers termination signals to local, sibling-core, and remote sessions of `db_id`.
async fn terminate_db_session_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  engine.terminate_local_db_sessions(org_id, db_id);
  engine
    .terminate_peer_db_sessions(org_id, db_id, budget)
    .await;
  // The scoped view only returns real business sessions of `(org, db)`, so
  // a compute-node broadcast row can never be turned into a termination signal.
  let remote_li = engine.cluster_activity_li(org_id, db_id);
  let mut staged = false;
  for item in remote_li {
    let Ok(pid) = u32::try_from(item.pid) else {
      continue;
    };
    if item.org_id == org_id && item.db_id == db_id && pid != 0 && !pid_is_broadcast(pid) {
      engine.cluster.signal_li.borrow_mut().push(BackendSignal {
        org_id,
        db_id,
        pid: item.pid,
        kind: BackendSignalKind::Terminate,
      });
      staged = true;
    }
  }
  if staged && let Err(err) = engine.flush_cancel_signal_li(budget).await {
    // The drop already stopped every local session; a failed durable signal
    // only leaves remote peers to expire their rows with the shared TTL, so it
    // is reported instead of being silently discarded.
    log::warn!("anydb: failed to persist database termination signals: {err}");
  }
}

/// Briefly waits for terminated local sessions to disappear.
///
/// The wait is bounded by the statement budget and a short local cap, and wakes
/// as soon as a backend unregisters instead of polling a fixed retry count. A
/// session that cannot observe its abort token therefore never hangs the drop.
async fn drain_db_session_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  let cap = Duration::from_millis(DB_SESSION_DRAIN_MS);
  let deadline = match budget.remaining_dur(Instant::now()) {
    Some(remaining) => Instant::now() + remaining.min(cap),
    None => Instant::now() + cap,
  };
  loop {
    if engine.local_db_session_cnt(org_id, db_id) == 0 {
      return;
    }
    let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
      return;
    };
    if remaining.is_zero() {
      return;
    }
    match select(
      engine.cluster.session_drop_wake.notified(),
      sleep(remaining),
    )
    .await
    {
      Either::Left(()) => {}
      Either::Right(()) => return,
    }
  }
}

fn parse_create_db_opt(sql: &str) -> (Option<String>, Option<String>) {
  (
    parse_db_ident_opt(sql, "template"),
    parse_db_ident_opt(sql, "owner"),
  )
}

/// Extracts `new_name` from `ALTER DATABASE name RENAME TO new_name`.
fn parse_alter_db_rename(arena: &AstArena<'_>, option_li: NodeList) -> Option<String> {
  let id_li = arena.list_slice(option_li);
  if id_li.len() >= 3
    && node_name(arena, id_li[0]).is_some_and(|w| w.eq_ignore_ascii_case("rename"))
    && node_name(arena, id_li[1]).is_some_and(|w| w.eq_ignore_ascii_case("to"))
  {
    return node_name(arena, id_li[2]);
  }
  None
}

/// Maps database-level catalog conflicts onto native PostgreSQL SQLSTATEs.
fn map_database_err(err: EmbedError, name: &str) -> Box<PgDiag> {
  if let EmbedError::Catalog(ref cat) = err {
    match cat.as_ref() {
      CatalogError::DatabaseExists { .. } => {
        return pg_error(
          SQLSTATE_DUPLICATE_DATABASE,
          format!("database \"{name}\" already exists"),
        );
      }
      CatalogError::DatabaseNotFound { .. } => {
        return pg_error(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{name}\" does not exist"),
        );
      }
      _ => {}
    }
  }
  engine_diag(err)
}

/// Derives the SCRAM verifier of one role password with a fresh random salt.
fn password_verifier(raw: &[u8]) -> PgResult<Vec<u8>> {
  let salt = random_salt().map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(
    ServerSecret::from_password(raw, &salt, ROLE_PASSWORD_ITER)
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?
      .encode()
      .into_bytes(),
  )
}
