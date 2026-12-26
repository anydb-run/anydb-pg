//! Column definition and constraint binding helpers shared by `ALTER TABLE`.

use anydb_catalog::{FkAction, FkMatch};

use super::{
  context::node_list_part_li,
  parse_table::{checked_fk_match, fk_action},
  parse_util::collect_ident_list,
  prelude::*,
};

/// One inline column constraint parsed from `ALTER TABLE ... ADD COLUMN`
/// that must be validated against existing rows and registered alongside the
/// new column descriptor.
#[derive(Debug, Clone)]
pub(super) enum PendingColConstraint {
  /// Column `UNIQUE` constraint requiring a backing unique index.
  Unique { name: Option<String> },
  /// Column `PRIMARY KEY` constraint requiring non-null uniqueness and rekey.
  PrimaryKey { name: Option<String> },
  /// Column `CHECK (expr)` constraint.
  Check {
    name: Option<String>,
    expr_sql: String,
  },
  /// Column `REFERENCES target[(cols)]` foreign key constraint.
  References {
    name: Option<String>,
    ref_table: LocalHipStr<'static>,
    ref_schema: Option<LocalHipStr<'static>>,
    ref_col_name_li: Vec<LocalHipStr<'static>>,
    match_type: FkMatch,
    on_update: FkAction,
    on_delete: FkAction,
  },
}

/// Complete explicit binding result for one `ADD COLUMN` definition.
pub(super) struct BoundAddColConstraints {
  pub(super) pending_li: Vec<PendingColConstraint>,
}

/// Extracts an optional leading `CONSTRAINT <ident>` name from a constraint span.
fn parse_inline_constraint_name(span_text: &str) -> Option<String> {
  let stripped = anydb_pg_parser::strip_sql_comments(span_text);
  let rest = stripped.trim_start();
  let kw = "constraint";
  let head = rest.get(..kw.len())?;
  if !head.eq_ignore_ascii_case(kw) {
    return None;
  }
  let after_kw = rest.get(kw.len()..)?;
  if !after_kw.starts_with(|ch: char| ch.is_ascii_whitespace()) {
    return None;
  }
  let after_ws = after_kw.trim_start();
  if let Some(quoted) = after_ws.strip_prefix('"') {
    let mut ident = String::new();
    let mut chars = quoted.chars().peekable();
    while let Some(ch) = chars.next() {
      if ch == '"' {
        if chars.peek() == Some(&'"') {
          chars.next();
          ident.push('"');
        } else {
          return (!ident.is_empty()).then_some(ident);
        }
      } else {
        ident.push(ch);
      }
    }
    return None;
  }
  let end = after_ws
    .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '$'))
    .unwrap_or(after_ws.len());
  let ident = after_ws.get(..end)?;
  (!ident.is_empty()).then(|| ident.to_ascii_lowercase())
}

/// Applies every inline constraint on `ADD COLUMN`, returning all constraints
/// that require index creation, row validation, or catalog registration.
///
/// Every [`Constraint`] variant is handled explicitly with no wildcard
/// swallowing; unsupported clauses fail with `0A000` before any catalog write.
pub(super) fn bind_column_constraint_li(
  arena: &AstArena<'_>,
  constraint_li: NodeList,
  sql: &str,
  meta: &mut ColumnMeta,
) -> PgResult<BoundAddColConstraints> {
  let mut pending_li = Vec::new();
  for constraint_id in arena.list_slice(constraint_li) {
    let Node::Constraint { node, span } = arena.node(*constraint_id) else {
      continue;
    };
    let name = parse_inline_constraint_name(span.slice(sql));
    match node {
      Constraint::NotNull => meta.not_null = true,
      Constraint::Null => meta.not_null = false,
      Constraint::Default(expr) => {
        let default_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
      }
      Constraint::Generated { expr, stored } => {
        meta.attgenerated = match stored {
          Some(false) => GeneratedKind::Virtual,
          _ => GeneratedKind::Stored,
        };
        let gen_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(gen_sql)));
      }
      Constraint::Unique => {
        pending_li.push(PendingColConstraint::Unique { name });
      }
      Constraint::PrimaryKey => {
        meta.not_null = true;
        pending_li.push(PendingColConstraint::PrimaryKey { name });
      }
      Constraint::Check(expr) => {
        let expr_sql = arena.expr(*expr).span().slice(sql).trim();
        if expr_sql.is_empty() {
          return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "empty CHECK expression"));
        }
        pending_li.push(PendingColConstraint::Check {
          name,
          expr_sql: expr_sql.to_owned(),
        });
      }
      Constraint::References {
        table,
        column_li,
        match_type,
        on_update,
        on_delete,
      } => {
        let match_type = checked_fk_match(*match_type)?;
        let on_update = fk_action(*on_update);
        let on_delete = fk_action(*on_delete);
        let part_li = node_list_part_li(arena, *table);
        let Some(ref_tbl) = part_li.last().filter(|part| !part.is_empty()) else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "missing referenced table name",
          ));
        };
        let ref_schema = match part_li.as_slice() {
          [schema, _] | [_, schema, _] => Some(LocalHipStr::from(schema.as_str())),
          _ => None,
        };
        let ref_col_name_li = collect_ident_list(arena, *column_li)
          .into_iter()
          .map(LocalHipStr::from)
          .collect();
        pending_li.push(PendingColConstraint::References {
          name,
          ref_table: LocalHipStr::from(ref_tbl.as_str()),
          ref_schema,
          ref_col_name_li,
          match_type,
          on_update,
          on_delete,
        });
      }
      Constraint::Identity { .. } => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "ALTER TABLE ... ADD COLUMN ... GENERATED AS IDENTITY is not yet supported",
        ));
      }
      Constraint::Collate(_) => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "column COLLATE constraint in ALTER TABLE ... ADD COLUMN is not yet supported",
        ));
      }
      Constraint::Generic => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!(
            "unsupported column constraint in ALTER TABLE ... ADD COLUMN: {}",
            span.slice(sql).trim()
          ),
        ));
      }
    }
  }
  Ok(BoundAddColConstraints { pending_li })
}
