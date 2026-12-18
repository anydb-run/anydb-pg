//! Role, membership and role-setting catalog rows.

use anydb_base::SqlArray;

use super::*;

pub(super) fn role_row_li<S: MetaSource>(
  kind: CatalogKind,
  rel_name: &str,
  ctx: &SysContext,
  lookup: &Lookup,
  source: &S,
  scope_li: &[Scope],
) -> Vec<Row> {
  if matches!(kind, CatalogKind::AuthMember) {
    return auth_member_row_li(source, ctx, scope_li, lookup);
  }
  // `pg_authid` exposes password verifiers, so PostgreSQL restricts it to
  // superusers; other roles see an empty relation.
  if kind == CatalogKind::AuthId && !ctx.session.is_superuser {
    return Vec::new();
  }
  // `pg_user` exposes login roles only; `pg_roles` and `pg_authid` list every
  // role of the org.
  let login_only = kind == CatalogKind::Role && rel_name == "pg_user";
  let mut row_li = Vec::new();
  for org in role_org_li(ctx, source, scope_li) {
    if let Some(oid) = lookup.oid {
      if let Some(role) = source.role_by_oid(org, oid)
        && (!login_only || role.can_login)
      {
        row_li.push(role_row_for(kind, rel_name, &role));
      }
      continue;
    }
    for role in source.role_li(org) {
      if !login_only || role.can_login {
        row_li.push(role_row_for(kind, rel_name, role));
      }
    }
  }
  row_li
}

/// Orgs whose roles this session may list.
///
/// A cluster superuser enumerates every org even when it has no database
/// row yet; other scopes only see their own org.
pub(super) fn role_org_li<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  scope_li: &[Scope],
) -> Vec<OrgId> {
  if !matches!(ctx.session.scope, RoleScope::ClusterSuperuser) {
    return vec![ctx.session.org_id];
  }
  let mut org_li = Vec::new();
  let mut index = 0;
  while let Some(org) = source.org_at(index) {
    org_li.push(org);
    index += 1;
  }
  for scope in scope_li {
    if !org_li.contains(&scope.org) {
      org_li.push(scope.org);
    }
  }
  org_li
}

/// Builds one `pg_roles`, `pg_user` or `pg_authid` row from role metadata.
pub(super) fn role_row_for(kind: CatalogKind, rel_name: &str, role: &OrgRole) -> Row {
  let is_super = matches!(role.scope, RoleScope::ClusterSuperuser);
  let conn_limit = i64::from(role.conn_limit);
  let valid_until = role.valid_until_us.map_or(OwnedDatum::Null, |value| {
    OwnedDatum::Int8(i64::try_from(value).unwrap_or(i64::MAX))
  });
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![
      datum::text(role.name.as_str()),
      datum::oid(role.pg_oid),
      datum::boolean(role.can_create_db),
      datum::boolean(is_super),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
      valid_until,
      OwnedDatum::Null,
    ],
    (CatalogKind::Role, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::int(conn_limit),
      OwnedDatum::Null,
      valid_until,
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
    ],
    (CatalogKind::AuthId, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      datum::int(conn_limit),
      OwnedDatum::Null,
      valid_until,
    ],
    _ => Vec::new(),
  }
}

/// Projects the timeout ceilings of each visible database and role into
/// `pg_db_role_setting` rows.
///
/// A database-level setting carries the database OID with `setrole = 0`; a
/// role-level setting carries the role OID with `setdatabase = 0`. A reset
/// field (zero) produces no entry, matching "inherit the parent limit".
pub(super) fn db_role_setting_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  let mut org_li = Vec::new();
  for scope in scope_li {
    if org_li.contains(&scope.org) {
      continue;
    }
    org_li.push(scope.org);
    let mut db_index = 0;
    while let Some(db) = source.database_at(scope.org, db_index) {
      if ctx.session.admits(scope.org, db.db_id)
        && let Some(setting_li) = ceiling_setting_li(&db.timeout_ceiling)
      {
        row_li.push(vec![
          datum::oid(db.pg_oid),
          datum::oid(0),
          text_array(&setting_li),
        ]);
      }
      db_index += 1;
    }
  }
  for org in role_org_li(ctx, source, scope_li) {
    for role in source.role_li(org) {
      if let Some(setting_li) = ceiling_setting_li(&role.timeout_ceiling) {
        row_li.push(vec![
          datum::oid(0),
          datum::oid(role.pg_oid),
          text_array(&setting_li),
        ]);
      }
    }
  }
  row_li
}

/// Renders the non-zero fields of one ceiling as a `pg_db_role_setting`
/// configuration list.
pub(super) fn ceiling_setting_li(ceiling: &TimeoutCeiling) -> Option<Vec<String>> {
  let mut setting_li = Vec::new();
  for (name, value) in [
    ("statement_timeout", ceiling.statement_ms),
    ("transaction_timeout", ceiling.transaction_ms),
    (
      "idle_in_transaction_session_timeout",
      ceiling.idle_in_txn_ms,
    ),
    ("lock_timeout", ceiling.lock_ms),
    ("idle_session_timeout", ceiling.idle_session_ms),
  ] {
    if value > 0 {
      setting_li.push(format!("{name}={value}"));
    }
  }
  (!setting_li.is_empty()).then_some(setting_li)
}

/// Packs one text list into a PostgreSQL `text[]` cell.
fn text_array(item_li: &[String]) -> OwnedDatum {
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// PostgreSQL OID of one catalog role, or the invalid OID when absent.
pub(super) fn role_pg_oid<S: MetaSource>(
  source: &S,
  org: OrgId,
  role_id: anydb_base::RoleId,
) -> u32 {
  source
    .role_by_id(org, role_id)
    .map_or(0, |role| role.pg_oid)
}
