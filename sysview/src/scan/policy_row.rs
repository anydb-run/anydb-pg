//! Row-security policy and trigger catalog rows.

use super::*;

pub(super) fn policy_cmd_char(command: PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "*",
    PolicyCommand::Select => "r",
    PolicyCommand::Insert => "a",
    PolicyCommand::Update => "w",
    PolicyCommand::Delete => "d",
  }
}

pub(super) fn policy_cmd_name(command: PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "ALL",
    PolicyCommand::Select => "SELECT",
    PolicyCommand::Insert => "INSERT",
    PolicyCommand::Update => "UPDATE",
    PolicyCommand::Delete => "DELETE",
  }
}

pub(super) fn policy_role_text<S: MetaSource>(
  source: &S,
  scope: &Scope,
  policy: &anydb_plan::PolicyMeta,
) -> String {
  if policy.role_li.is_empty() {
    return String::from("0");
  }
  let mut out = String::new();
  for role in &policy.role_li {
    let role_oid = role_pg_oid_by_name(source, *scope, role.as_str());
    if !out.is_empty() {
      out.push(' ');
    }
    let _ = write!(out, "{role_oid}");
  }
  out
}

/// OID of one org role by name, or `0` for `PUBLIC`.
pub(super) fn role_pg_oid_by_name<S: MetaSource>(source: &S, scope: Scope, name: &str) -> u32 {
  source
    .role_li(scope.org)
    .iter()
    .find(|role| role.name.as_str().eq_ignore_ascii_case(name))
    .map_or(0, |role| role.pg_oid)
}

/// PostgreSQL array notation used by `pg_policies.roles`.
pub(super) fn policy_view_role_text(policy: &anydb_plan::PolicyMeta) -> String {
  let mut out = String::from("{");
  if policy.role_li.is_empty() {
    out.push_str("public");
  } else {
    for (index, role) in policy.role_li.iter().enumerate() {
      if index != 0 {
        out.push(',');
      }
      out.push_str(role.as_str());
    }
  }
  out.push('}');
  out
}

pub(super) fn policy_row<S: MetaSource>(
  source: &S,
  table: &TableSnapshot,
  inner: usize,
  scope: &Scope,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      datum::oid(
        oid_map
          .policy(scope.org, scope.db, table.meta.pg_oid, inner as u32)
          .unwrap_or(0),
      ),
      datum::text(policy.name.as_str()),
      datum::oid(table.meta.pg_oid),
      datum::text(policy_cmd_char(policy.command)),
      datum::boolean(policy.permissive),
      datum::text(policy_role_text(source, scope, policy)),
      policy
        .using_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    ],
    inner + 1,
  ))
}

pub(super) fn policy_view_row(
  table: &TableSnapshot,
  inner: usize,
  schema: &str,
) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      datum::text(schema),
      datum::text(table.meta.name.as_str()),
      datum::text(policy.name.as_str()),
      datum::text(if policy.permissive {
        "PERMISSIVE"
      } else {
        "RESTRICTIVE"
      }),
      datum::text(policy_view_role_text(policy)),
      datum::text(policy_cmd_name(policy.command)),
      policy
        .using_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    ],
    inner + 1,
  ))
}

/// `pg_trigger` rows for one table: internal foreign-key triggers first, then
/// user-defined triggers in definition order.
pub(super) fn trigger_row<S: MetaSource>(
  row_ctx: &TableRowCtx<'_, S>,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let fk_cnt = table.fk_li.len();
  if inner < fk_cnt {
    let fk = &table.fk_li[inner];
    return Some((
      vec![
        datum::oid(
          row_ctx
            .oid_map
            .trigger(
              row_ctx.scope.org,
              row_ctx.scope.db,
              table.meta.pg_oid,
              inner as u32,
            )
            .unwrap_or(0),
        ),
        datum::oid(table.meta.pg_oid),
        datum::oid(0),
        datum::text(format!("RI_ConstraintTrigger_{}", fk.name.as_str())),
        datum::oid(0),
        datum::int(29),
        datum::text("O"),
        datum::boolean(true),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::boolean(false),
        datum::boolean(false),
        datum::int(0),
        build_vector(SqlType::Int2, Vec::new()),
        OwnedDatum::Bytea(Vec::new().into()),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
      ],
      inner + 1,
    ));
  }
  let slot = inner - fk_cnt;
  let trigger = row_ctx
    .source
    .trigger_li_for_table(row_ctx.scope.org, row_ctx.scope.db, table.meta.pg_oid)
    .into_iter()
    .nth(slot)?;
  Some((user_trigger_row(&trigger), inner + 1))
}

/// One user-defined `pg_trigger` row.
pub(super) fn user_trigger_row(trigger: &TriggerMeta) -> Row {
  let tgattr = build_vector(
    SqlType::Int2,
    trigger
      .update_col_li
      .iter()
      .map(|&col| OwnedDatum::Int2(col))
      .collect(),
  );
  vec![
    datum::oid(trigger.oid),
    datum::oid(trigger.table_oid),
    datum::oid(0),
    datum::text(trigger.name.as_str()),
    datum::oid(trigger.function_oid),
    datum::int(i64::from(trigger.tgtype())),
    datum::text(String::from(trigger.enabled)),
    datum::boolean(false),
    datum::oid(trigger.constr_rel_oid),
    datum::oid(0),
    datum::oid(trigger.constraint_oid),
    datum::boolean(trigger.deferrable),
    datum::boolean(trigger.initially_deferred),
    datum::int(trigger.arg_li.len() as i64),
    tgattr,
    encode_tgargs(&trigger.arg_li),
    trigger
      .when_expr
      .as_ref()
      .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    trigger
      .old_table
      .as_ref()
      .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
    trigger
      .new_table
      .as_ref()
      .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
  ]
}

/// Encodes trigger arguments as PostgreSQL's NUL-delimited `tgargs` bytea.
fn encode_tgargs(arg_li: &[String]) -> OwnedDatum {
  let mut buf = Vec::new();
  for arg in arg_li {
    let val = unquote_trigger_arg(arg);
    buf.extend_from_slice(val.as_bytes());
    buf.push(0);
  }
  OwnedDatum::Bytea(buf.into())
}

fn unquote_trigger_arg(raw: &str) -> String {
  let trimmed = raw.trim();
  if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
    return trimmed[1..trimmed.len() - 1].replace("''", "'");
  }
  if trimmed.len() >= 3
    && (trimmed.starts_with("E'") || trimmed.starts_with("e'"))
    && trimmed.ends_with('\'')
  {
    return trimmed[2..trimmed.len() - 1]
      .replace("\\'", "'")
      .replace("''", "'")
      .replace("\\\\", "\\");
  }
  if trimmed.starts_with('$')
    && let Some(tag_end) = trimmed[1..].find('$')
  {
    let tag = &trimmed[..tag_end + 2];
    if trimmed.len() >= tag.len() * 2 && trimmed.ends_with(tag) {
      return trimmed[tag.len()..trimmed.len() - tag.len()].to_owned();
    }
  }
  trimmed.to_owned()
}
