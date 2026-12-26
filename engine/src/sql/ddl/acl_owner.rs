//! `GRANT` / `REVOKE` DDL dispatch and shared identity helpers, plus the
//! re-exports of role-wide `REASSIGN OWNED` / `DROP OWNED` helpers.

use anydb_base::DatabaseId;
use anydb_pg_parser::{GrantFamily, GrantObject, GrantStmt};
use anydb_spi_kv::KvStore;

pub(super) use super::acl_owned::{exec_drop_owned, exec_reassign_owned};
use super::{
  acl_object::{caller_effective_role_id_li, exec_non_routine_object_grant},
  context::{DdlCtx, node_id_part_li},
  database_role::require_tenant_admin,
  db_clone::{resolve_database_id, resolve_role_by_name},
  parse_util::node_name,
  prelude::*,
  routine::parse_drop_func_sig,
};
use crate::{
  catalog_store::{self, AclWriteSpec, AclWriteTarget},
  engine::{
    ObjAclKind, ObjAclTarget, OrgId, PRIV_DB_ALL, PRIV_DB_CONNECT, PRIV_DB_CREATE, PRIV_DB_TEMP,
    PRIV_SEQ_ALL, PRIV_SEQ_SELECT, PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE, PRIV_TYPE_ALL, PRIV_TYPE_USAGE,
    PUBLIC_ROLE_ID, PgRoleMember, RoleId, TableAclDelta, TableAclGrant, TableAclUpdate, seed_id,
  },
  tier2::{PRIV_EXECUTE, require_routine_owner},
};

const EMPTY_ACL_MARKER: RoleId = RoleId::new(u64::MAX);

/// Default `USAGE` privilege bit granted to `PUBLIC` for user-defined types.
pub(super) const PRIV_TYPE_USAGE_DEFAULT: u16 = PRIV_TYPE_USAGE;

/// Executes `GRANT` or `REVOKE` statements for role memberships, database
/// `CONNECT` scope, schemas, tables, sequences, and routines.
pub(super) async fn exec_grant_stmt<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
) -> PgResult<&'static str> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li: _,
    budget,
    temp_owner: _,
  } = *ctx;
  let org_id = OrgId::new(auth.tenant_id.get());
  let auth_role_id = RoleId::new(auth.principal_id.get());
  let tag = if grant.revoke { "REVOKE" } else { "GRANT" };
  let role_li = collect_name_li(arena, grant.role_li);

  if grant.object.is_none() {
    require_tenant_admin(
      engine,
      auth,
      if grant.revoke {
        "revoke role"
      } else {
        "grant role"
      },
      budget,
    )
    .await?;
    let granted_li = collect_name_li(arena, grant.privilege_li);
    for granted_name in &granted_li {
      if granted_name.eq_ignore_ascii_case("public") {
        continue;
      }
      let target = resolve_role_by_name(engine, org_id, granted_name, budget).await?;
      if target.superuser && !auth.is_superuser {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("permission denied to grant role \"{granted_name}\""),
        ));
      }
      for member_name in &role_li {
        if member_name.eq_ignore_ascii_case("public") {
          continue;
        }
        let mut member = resolve_role_by_name(engine, org_id, member_name, budget).await?;
        if grant.revoke {
          engine
            .revoke_role_member(org_id, target.role_id, member.role_id, budget)
            .await
            .map_err(engine_diag)?;
        } else {
          let edge = PgRoleMember {
            org_id,
            role_id: target.role_id,
            member_id: member.role_id,
            grantor_id: auth_role_id,
            admin_option: grant.grant_option,
          };
          engine
            .grant_role_member(&edge, budget)
            .await
            .map_err(engine_diag)?;
          if !member.superuser
            && target.allowed_db_id.is_some()
            && target.allowed_db_id != member.allowed_db_id
          {
            member.allowed_db_id = target.allowed_db_id;
            engine
              .alter_role_budget(&member, budget)
              .await
              .map_err(engine_diag)?;
          }
        }
      }
    }
    return Ok(tag);
  }

  if grant.object == Some(GrantObject::Database) {
    exec_database_grant(ctx, grant, &role_li).await?;
    return Ok(tag);
  }

  let grantee_id_li = resolve_grant_target_li_roles(engine, auth, &role_li, budget).await?;
  let priv_li = collect_name_li(arena, grant.privilege_li);
  let routine_sig_li = resolve_grant_target_routine_li(ctx, grant)?;
  if !routine_sig_li.is_empty() {
    let execute = !priv_li.is_empty()
      && priv_li.iter().all(|token| {
        token.eq_ignore_ascii_case("execute")
          || token.eq_ignore_ascii_case("all")
          || token.eq_ignore_ascii_case("all privileges")
      });
    if !execute {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "invalid privilege type for function",
      ));
    }
    let db_id = DatabaseId::new(auth.db_id.get());
    for sig_text in &routine_sig_li {
      let owner = engine.tier2.routine_owner_of(org_id, db_id, sig_text);
      require_routine_owner(engine, auth, sig_text, owner, budget).await?;
    }
    let delta_li = build_acl_delta_li(
      &grantee_id_li,
      &[RoleId::new(auth.principal_id.get())],
      PRIV_EXECUTE,
      grant,
      true,
    );
    let is_strict = engine.catalog.acl.borrow().is_db_acl_strict(org_id, db_id);
    let seed_li = vec![
      TableAclGrant {
        role_id: PUBLIC_ROLE_ID,
        bits: PRIV_EXECUTE,
        grant_option_bits: 0,
        grantor: PUBLIC_ROLE_ID,
      },
      TableAclGrant {
        role_id: EMPTY_ACL_MARKER,
        bits: PRIV_EXECUTE,
        grant_option_bits: 0,
        grantor: PUBLIC_ROLE_ID,
      },
    ];
    let spec_li = if grantee_id_li.is_empty() {
      Vec::new()
    } else {
      routine_sig_li
        .iter()
        .map(|sig_text| AclWriteSpec {
          target: AclWriteTarget::Table {
            org_id,
            db_id,
            table_id: TableId::new(u64::MAX - seed_id("routine_acl", sig_text)),
          },
          update: TableAclUpdate::SeedAndDelta {
            seed_li: seed_li.clone(),
            delta_li: delta_li.clone(),
          },
        })
        .collect()
    };
    commit_acl_batch(
      engine,
      (!is_strict).then_some((org_id, db_id)),
      spec_li,
      budget,
    )
    .await?;
  }
  exec_non_routine_object_grant(ctx, grant, &grantee_id_li, &priv_li).await?;
  engine.bump_catalog_epoch(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    None,
  );
  Ok(tag)
}

/// Resolves the routine signatures named by `GRANT`/`REVOKE ... ON FUNCTION`.
///
/// An unqualified overload set that cannot be ranked is rejected with `42725`
/// instead of granting an arbitrary candidate.
fn resolve_grant_target_routine_li<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
) -> PgResult<Vec<String>> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    ..
  } = *ctx;
  if grant.object == Some(GrantObject::Generic)
    && matches!(
      grant.all_in_schema,
      Some(GrantFamily::Function | GrantFamily::Routine)
    )
  {
    let mut out = Vec::new();
    for schema_name in collect_name_li(arena, grant.object_li) {
      let schema_id = engine
        .catalog
        .dir
        .borrow()
        .schema(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          &schema_name,
        )
        .map(|schema| schema.schema_id);
      let Some(schema_id) = schema_id else {
        return Err(pg_error(
          "3F000",
          format!("schema \"{schema_name}\" does not exist"),
        ));
      };
      out.extend(
        engine
          .tier2
          .routine_meta_li_for_schema(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
          )
          .into_iter()
          .map(|(sig_text, ..)| sig_text),
      );
    }
    return Ok(out);
  }
  if grant.object != Some(GrantObject::Function) {
    return Ok(Vec::new());
  }
  let mut out = Vec::new();
  for &id in arena.list_slice(grant.object_li) {
    let part_li = node_id_part_li(arena, id);
    let name = part_li.last().map_or("", String::as_str);
    let arg_li = match arena.node(id) {
      Node::RoutineName { arg_li, .. } => *arg_li,
      _ => None,
    };
    let arg_sig = parse_drop_func_sig(engine, auth, search_li, arena, arg_li)?;
    let schema = part_li
      .len()
      .checked_sub(2)
      .map(|idx| part_li[idx].as_str());
    out.extend(
      engine
        .tier2
        .matching_function_sig_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema,
          name,
          arg_sig.as_deref(),
        )
        .map_err(|err| pg_error("42725", err))?,
    );
  }
  Ok(out)
}

/// Resolves grantee role names (including `PUBLIC`) into `RoleId` values.
pub(super) async fn resolve_grant_target_li_roles<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  role_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<Vec<RoleId>> {
  let mut grantee_id_li = Vec::with_capacity(role_li.len());
  for grantee in role_li {
    if grantee.eq_ignore_ascii_case("public") {
      grantee_id_li.push(PUBLIC_ROLE_ID);
    } else {
      let role =
        resolve_role_by_name(engine, OrgId::new(auth.tenant_id.get()), grantee, budget).await?;
      grantee_id_li.push(role.role_id);
    }
  }
  Ok(grantee_id_li)
}

pub(super) fn collect_name_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}

/// Builds per-grantee `TableAclDelta` entries preserving `WITH GRANT OPTION`,
/// `REVOKE GRANT OPTION FOR`, inherited `grantor` matching, and owner wildcard
/// revocation. `caller_role_li` must begin with `auth.principal_id`.
pub(super) fn build_acl_delta_li(
  grantee_id_li: &[RoleId],
  caller_role_li: &[RoleId],
  priv_bits: u16,
  grant: &GrantStmt,
  match_any_grantor: bool,
) -> Vec<TableAclDelta> {
  if grant.revoke && !match_any_grantor {
    let mut out = Vec::with_capacity(grantee_id_li.len().saturating_mul(caller_role_li.len()));
    for &role_id in grantee_id_li {
      for &grantor in caller_role_li {
        out.push(TableAclDelta {
          role_id,
          grantor,
          grant_bits: 0,
          grant_option_bits: 0,
          revoke_bits: if grant.grant_option { 0 } else { priv_bits },
          revoke_grant_option_bits: priv_bits,
          match_any_grantor: false,
        });
      }
    }
    return out;
  }
  let grantor = caller_role_li.first().copied().unwrap_or(PUBLIC_ROLE_ID);
  grantee_id_li
    .iter()
    .map(|&role_id| {
      if !grant.revoke {
        TableAclDelta {
          role_id,
          grantor,
          grant_bits: priv_bits,
          grant_option_bits: if grant.grant_option { priv_bits } else { 0 },
          revoke_bits: 0,
          revoke_grant_option_bits: 0,
          match_any_grantor: false,
        }
      } else {
        TableAclDelta {
          role_id,
          grantor,
          grant_bits: 0,
          grant_option_bits: 0,
          revoke_bits: if grant.grant_option { 0 } else { priv_bits },
          revoke_grant_option_bits: priv_bits,
          match_any_grantor,
        }
      }
    })
    .collect()
}

/// Executes `GRANT`/`REVOKE ... ON DATABASE ...` with persisted multi-database
/// `ObjAclKind::Database` ACLs.
async fn exec_database_grant<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
  role_li: &[String],
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    budget,
    ..
  } = *ctx;
  let priv_li = collect_name_li(arena, grant.privilege_li);
  let priv_bits = parse_db_priv_bits(&priv_li)?;
  let obj_li = collect_name_li(arena, grant.object_li);
  let grantee_id_li = resolve_grant_target_li_roles(engine, auth, role_li, budget).await?;
  let caller_role_li = caller_effective_role_id_li(engine, auth, budget).await;

  let org_id = OrgId::new(auth.tenant_id.get());
  let mut validated_li = Vec::with_capacity(obj_li.len());
  for db_name in &obj_li {
    let db_id = resolve_database_id(engine, org_id, db_name, budget)
      .await?
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{db_name}\" does not exist"),
        )
      })?;
    let db_owner = engine
      .catalog
      .dir
      .borrow()
      .database_meta(org_id, db_id)
      .map_or(RoleId::new(0), |meta| meta.owner_role_id);
    let is_admin_or_owner =
      auth.is_superuser || auth.is_system || caller_role_li.contains(&db_owner);
    if !is_admin_or_owner {
      let acl = engine.catalog.acl.borrow();
      let grant_opt = caller_role_li.iter().fold(0_u16, |acc, &rid| {
        acc | acl.obj_grant_option_bits(org_id, db_id, ObjAclKind::Database, db_id.get(), rid)
      });
      let granted_bits = if grant.revoke {
        acl
          .obj_acl_grant_li(org_id, db_id, ObjAclKind::Database, db_id.get())
          .iter()
          .filter(|item| caller_role_li.contains(&item.grantor))
          .fold(0_u16, |acc, item| acc | item.bits)
      } else {
        0
      };
      let ok = if grant.revoke {
        ((grant_opt | granted_bits) & priv_bits) == priv_bits
      } else {
        (grant_opt & priv_bits) == priv_bits
      };
      if !ok {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("permission denied for database \"{db_name}\""),
        ));
      }
    }
    validated_li.push((db_id, is_admin_or_owner));
  }
  for (db_id, is_admin_or_owner) in validated_li {
    let strict_db =
      (!engine.catalog.acl.borrow().is_db_acl_strict(org_id, db_id)).then_some((org_id, db_id));
    let spec_li = if priv_bits != 0 && !grantee_id_li.is_empty() {
      let delta_li = build_acl_delta_li(
        &grantee_id_li,
        &caller_role_li,
        priv_bits,
        grant,
        is_admin_or_owner,
      );
      vec![AclWriteSpec {
        target: AclWriteTarget::Obj {
          target: ObjAclTarget {
            org_id,
            db_id,
            kind: ObjAclKind::Database,
            obj_id: db_id.get(),
          },
          keep_empty: false,
        },
        update: TableAclUpdate::DeltaList(delta_li),
      }]
    } else {
      Vec::new()
    };
    commit_acl_batch(engine, strict_db, spec_li, budget).await?;
    engine.bump_catalog_epoch(org_id, db_id, None);
  }
  engine.invalidate_org_cache(org_id);
  Ok(())
}

/// Validates, merges, and persists `strict_db` plus every ACL mutation in one `KvTxn`.
///
/// The in-memory `engine.catalog.acl` cache is updated only after the storage
/// transaction commits so partial failures leave memory and KV untouched.
pub(super) async fn commit_acl_batch<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  strict_db: Option<(OrgId, DatabaseId)>,
  spec_li: Vec<AclWriteSpec>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if strict_db.is_none() && spec_li.is_empty() {
    return Ok(());
  }
  let committed_li =
    catalog_store::persist_acl_batch(&engine.catalog.kv, strict_db, spec_li, budget)
      .await
      .map_err(engine_diag)?;
  let mut acl = engine.catalog.acl.borrow_mut();
  if let Some((org_id, db_id)) = strict_db {
    acl.mark_db_strict(org_id, db_id);
  }
  for (target, merged_li) in committed_li {
    match target {
      AclWriteTarget::Table {
        org_id,
        db_id,
        table_id,
      } => acl.set_table_acl(org_id, db_id, table_id, &merged_li),
      AclWriteTarget::Obj { target, keep_empty } => {
        acl.set_obj_acl(target, &merged_li, keep_empty || !merged_li.is_empty());
      }
    }
  }
  Ok(())
}

fn parse_db_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  parse_priv_bitmap(priv_li, |name| match name {
    "all" | "all privileges" => Some(PRIV_DB_ALL),
    "create" => Some(PRIV_DB_CREATE),
    "temp" | "temporary" => Some(PRIV_DB_TEMP),
    "connect" => Some(PRIV_DB_CONNECT),
    _ => None,
  })
}

pub(super) fn parse_seq_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  parse_priv_bitmap(priv_li, |name| match name {
    "all" | "all privileges" => Some(PRIV_SEQ_ALL),
    "usage" => Some(PRIV_SEQ_USAGE),
    "select" => Some(PRIV_SEQ_SELECT),
    "update" => Some(PRIV_SEQ_UPDATE),
    _ => None,
  })
}

pub(super) fn parse_type_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  parse_priv_bitmap(priv_li, |name| match name {
    "all" | "all privileges" => Some(PRIV_TYPE_ALL),
    "usage" => Some(PRIV_TYPE_USAGE),
    _ => None,
  })
}

pub(super) fn parse_priv_bitmap(priv_li: &[String], map: fn(&str) -> Option<u16>) -> PgResult<u16> {
  let mut bits = 0_u16;
  for name in priv_li {
    let lower = name.to_ascii_lowercase();
    let Some(bit) = map(lower.as_str()) else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("unrecognized privilege type \"{name}\""),
      ));
    };
    bits |= bit;
  }
  Ok(bits)
}

pub(super) async fn resolve_owner_target<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: &str,
  budget: TimeoutBudget,
) -> PgResult<RoleId> {
  resolve_role_by_name_or_session(engine, auth, target, budget).await
}

pub(super) async fn resolve_role_by_name_or_session<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: &str,
  budget: TimeoutBudget,
) -> PgResult<RoleId> {
  if target.eq_ignore_ascii_case("CURRENT_USER")
    || target.eq_ignore_ascii_case("CURRENT_ROLE")
    || target.eq_ignore_ascii_case("SESSION_USER")
  {
    return Ok(RoleId::new(auth.principal_id.get()));
  }
  resolve_role_by_name(engine, OrgId::new(auth.tenant_id.get()), target, budget)
    .await
    .map(|role| role.role_id)
}
