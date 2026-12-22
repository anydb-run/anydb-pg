//! Database and role DDL.

mod org_drop;
mod rollback;
mod usage_owner;

use anydb_base::{AuthCredential, DatabaseId, EngineKind, KeyspaceId, MetaUsageCtx, OrgId};
use anydb_catalog::{Error as CatalogError, OrgPolicy};
use anydb_kv_spi::KvStore;
use anydb_net::pid_is_broadcast;
use anydb_org::{DbEngine, DbInstall, InstallFuture, Result as OrgResult};
use anydb_pg_proto::{ServerSecret, random_salt};
use anydb_pg_sysview::{BackendSignal, BackendSignalKind};
use anydb_runtime::Error as EmbedError;
use hio::{Either, select};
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
use crate::engine::{PgProvision, normalize_db_name};

const ROLE_PASSWORD_ITER: u32 = 4_096;
/// Maximum accepted cleartext password length for provisioned database logins.
const DB_PASSWORD_MAX_LEN: usize = 1024;
/// Upper bound of the wait for terminated local sessions to unregister.
const DB_SESSION_DRAIN_MS: u64 = 500;

/// Rejects a cluster-wide administrative command issued by a non-superuser.
pub(super) fn require_superuser(auth: &SessionIdentity, action: &str) -> PgResult<()> {
  if auth.is_superuser {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to {action}"),
    ))
  }
}

/// Rejects an org-level administrative command issued by a database-scoped role.
pub(super) fn require_org_admin(auth: &SessionIdentity, action: &str) -> PgResult<()> {
  if auth.scope == RoleScope::DatabaseScoped {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to {action}"),
    ))
  } else {
    Ok(())
  }
}

/// Rejects a policy or row-security change by a role that does not own `table`.
pub(super) fn require_table_owner(
  auth: &SessionIdentity,
  owner: RoleId,
  table: &str,
  action: &str,
) -> PgResult<()> {
  if auth.is_superuser || owner == auth.role_id {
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
  let raw_name = node_list_name(arena, def.name)?;
  let name = normalize_db_name(&raw_name).to_owned();
  if resolve_database_id(engine, auth.org_id, &name, budget)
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
      Some(resolve_role_by_name(engine, auth.org_id, owner, budget).await?)
    }
    _ => None,
  };
  let owner_role_id = owner_role
    .as_ref()
    .map_or(auth.role_id, |role| role.role_id);

  let template_db_id = match template_name.as_deref() {
    Some(tpl) => {
      let cached = resolve_database_id(engine, auth.org_id, tpl, budget).await?;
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

  let owner_user_id = owner_role
    .as_ref()
    .map_or(auth.user_id, |role| role.user_id);
  let created = pinned(|| engine.create_database_budget(auth.org_id, &name, owner_role_id, budget))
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
    // A failed clone must not leave a half-populated database behind.
    rollback_created_database(engine, auth, created.db_id, budget).await;
    return Err(err);
  }
  if let Some(owner_user_id) = owner_user_id
    && owner_user_id.get() != 0
    && let Err(err) =
      register_database_usage_owner(engine, auth.org_id, created.db_id, owner_user_id, budget).await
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
  require_org_admin(auth, "alter database")?;
  let name = normalize_db_name(raw_name);
  let Some(db_id) = resolve_database_id(engine, auth.org_id, name, budget).await? else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  if let Some(raw_target) = parse_alter_db_rename(arena, def.option_li) {
    let target = normalize_db_name(&raw_target);
    if db_id == auth.db_id {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot rename the currently open database",
      ));
    }
    if target != name
      && resolve_database_id(engine, auth.org_id, target, budget)
        .await?
        .is_some()
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_DATABASE,
        format!("database \"{target}\" already exists"),
      ));
    }
    engine
      .rename_database_budget(auth.org_id, db_id, target, budget)
      .await
      .map_err(|err| map_database_err(err, target))?;
    return Ok(());
  }
  let Some(mut db_meta) = engine
    .catalog
    .kv
    .get_database(auth.org_id, db_id, budget)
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
    let fallback = (new_owner == auth.role_id)
      .then_some(auth.user_id)
      .flatten();
    new_owner_user_id =
      Some(resolve_role_owner_user(engine, auth.org_id, new_owner, fallback, budget).await?);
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
    .org_store()
    .map_err(engine_diag)?
    .get_org(auth.org_id, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
    .map(|org| OrgPolicy::new(org.timeout_ceiling, org.max_conn));
  engine
    .catalog
    .kv
    .update_database(auth.org_id, &db_meta, org_policy, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_database_meta(auth.org_id, db_meta.clone());
  if db_meta.owner_role_id != old_owner_role_id
    && let Some(new_owner_user_id) = new_owner_user_id
  {
    sync_database_owner_usage(
      engine,
      auth.org_id,
      db_meta.db_id,
      new_owner_user_id,
      budget,
    )
    .await?;
  }
  engine.bump_catalog_epoch(auth.org_id, db_meta.db_id, None);
  engine.invalidate_org_cache(auth.org_id);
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
  let name = node_list_name(arena, def.name)?;
  let opts = parse_role_def_opt(arena, def, sql)?;
  let self_target = name.eq_ignore_ascii_case(auth.role_name.as_str());
  if !auth.is_superuser && !self_target {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to alter role \"{name}\""),
    ));
  }
  // Only a superuser may grant or revoke superuser and row-security bypass.
  if !auth.is_superuser && (opts.superuser.is_some() || opts.bypass_rls.is_some()) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to alter role attributes",
    ));
  }
  // Role attributes gate login, database creation, role administration and
  // replication, so PostgreSQL refuses to let any role widen its own set: a
  // plain role and a `CREATEROLE` holder alike may only self-alter non-
  // privilege state such as a password or a session default.
  if !auth.is_superuser && self_target && opts.touches_role_attr() {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("role \"{name}\" cannot alter its own role attributes"),
    ));
  }
  // A role's timeout ceiling bounds every later session of that role, so a
  // database-scoped role must not raise or lower its own ceiling. Only a
  // superuser or an org administrator may rewrite it.
  if !opts.timeout_li.is_empty() && !auth.is_superuser && auth.scope == RoleScope::DatabaseScoped {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to alter role timeout",
    ));
  }
  let Some(mut role) = engine
    .org_store()
    .map_err(engine_diag)?
    .get_role_by_name(auth.org_id, EngineKind::Pg, &name, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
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
    let verifier = match pw_opt {
      Some(pw) => Some(password_verifier(pw.as_bytes())?),
      None => None,
    };
    role.set_scram_verifier(verifier);
  }
  if let Some(target_role) = opts.set_role {
    let db_id = match opts.in_database {
      Some(db_name) => Some(
        resolve_database_id(engine, auth.org_id, &db_name, budget)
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
    role.scope = if superuser {
      RoleScope::ClusterSuperuser
    } else {
      RoleScope::DatabaseScoped
    };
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
  require_org_admin(auth, "drop database")?;
  let force = drop.force || sql_has_with_force(sql);
  for &node_id in arena.list_slice(drop.name_li) {
    let parts = node_id_part_li(arena, node_id);
    let Some(raw_name) = parts.last().cloned() else {
      continue;
    };
    let name = normalize_db_name(&raw_name);
    let db_id = resolve_database_id(engine, auth.org_id, name, budget)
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
    if db_id == auth.db_id {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot drop the currently open database",
      ));
    }
    if !force && active_db_session_cnt(engine, auth.org_id, db_id, budget).await > 0 {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        format!("database \"{name}\" is being accessed by other users"),
      ));
    }
    if force {
      terminate_db_session_li(engine, auth.org_id, db_id, budget).await;
      drain_db_session_li(engine, auth.org_id, db_id, budget).await;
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
  require_org_admin(auth, "drop role")?;
  for id in arena.list_slice(drop.name_li) {
    let part_li = node_id_part_li(arena, *id);
    let Some(name) = part_li.last().cloned() else {
      continue;
    };
    let Some(role) = engine
      .org_store()
      .map_err(engine_diag)?
      .get_role_by_name(auth.org_id, EngineKind::Pg, &name, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?
    else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{name}\" does not exist"),
      ));
    };
    if role.scope == RoleScope::ClusterSuperuser && !auth.is_superuser {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied to drop role \"{name}\""),
      ));
    }
    engine
      .drop_role_budget(auth.org_id, role.role_id, budget)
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
  require_org_admin(auth, "create role")?;
  // `CREATEROLE` is an explicit catalog privilege; an org administrator
  // without the flag must not mint roles for the org.
  if !auth.is_superuser {
    let creator = engine
      .org_store()
      .map_err(engine_diag)?
      .get_role(auth.org_id, EngineKind::Pg, auth.role_id, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?;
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
  // A non-superuser must not mint a superuser or a row-security bypass role.
  if (superuser || bypass_rls) && !auth.is_superuser {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to create superuser role",
    ));
  }
  let scope = if superuser {
    RoleScope::ClusterSuperuser
  } else {
    RoleScope::DatabaseScoped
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
        org_id: auth.org_id,
        allowed_db_id: None,
        name: &name,
        scope,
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

/// Real PostgreSQL [`DbEngine`] adapter backing `anydb.db` provisioning.
///
/// It reuses the same data keyspace, SCRAM-SHA-256 verifier generator and
/// catalog database installer as standard `CREATE DATABASE` provisioning.
pub(crate) struct PgAdminDbEngine<B: KvStore + Clone + 'static> {
  provision: PgProvision<B>,
}

impl<B: KvStore + Clone + 'static> PgAdminDbEngine<B> {
  fn new(client: B, keyspace: KeyspaceId, meta_usage: MetaUsageCtx) -> Self {
    Self {
      provision: PgProvision::new(client, keyspace).with_meta_usage(meta_usage),
    }
  }
}

impl<B: KvStore + Clone + 'static> DbEngine for PgAdminDbEngine<B> {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    self.provision.keyspace_id()
  }

  fn credential(&self, password: &[u8]) -> OrgResult<AuthCredential> {
    if password.is_empty() || password.len() > DB_PASSWORD_MAX_LEN {
      return Err(anydb_org::Error::InvalidReservation);
    }
    let verifier = password_verifier(password).map_err(|_| anydb_org::Error::InvalidReservation)?;
    self.provision.credential(&verifier)
  }

  fn valid_login(&self, credential: &AuthCredential) -> bool {
    self.provision.valid_login(credential)
  }

  fn install<'a>(&'a self, job: &'a DbInstall, budget: TimeoutBudget) -> InstallFuture<'a> {
    self.provision.install(job, budget)
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Builds the real PostgreSQL provisioning adapter for `anydb.db` DML.
  pub(crate) fn admin_pg_engine(&self) -> PgAdminDbEngine<B> {
    PgAdminDbEngine::new(
      self.backend.clone(),
      self.store.keyspace.id(),
      self.runtime.meta_usage.clone(),
    )
  }
}
