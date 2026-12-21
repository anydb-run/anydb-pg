//! Synthetic `pg_rewrite` rows for view definitions.
//!
//! PostgreSQL stores a view as an `ON SELECT DO INSTEAD` rule whose
//! `ev_action` is a serialized `Query` node tree. Introspection clients such
//! as PostgREST read the `targetList` entries to recover view column
//! dependencies, so the synthesized tree exposes one `TARGETENTRY` per column
//! together with the resolved base-relation OID and attribute number.

use core::fmt::Write as _;

use anydb_base::{OwnedDatum, SchemaId};
use anydb_plan::{TableSnapshot, ViewMeta};

use super::{MetaSource, Row, Scope, SysContext};
use crate::{
  datum,
  oid::cached_oid_map,
  relation::{ANYDB_SCHEMA, CRON_SCHEMA, INFORMATION_SCHEMA, PG_CATALOG},
};

/// Every visible view's `_RETURN` rule row.
pub(super) fn view_rule_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let oid_map = cached_oid_map(ctx, source);
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(view) = source.view_at(scope.org, scope.db, index) {
      if let Some(oid) = oid_map.rule(view.view_id) {
        row_li.push(view_rule_row(source, *scope, &view, oid));
      }
      index += 1;
    }
  }
  row_li
}

/// One `pg_rewrite` row.
fn view_rule_row<S: MetaSource>(source: &S, scope: Scope, view: &ViewMeta, oid: u32) -> Row {
  let origin_li = view_origin_li(source, scope, view);
  vec![
    datum::oid(oid),
    datum::text("_RETURN"),
    datum::oid(view.view_id),
    datum::text("1"),
    datum::text("O"),
    datum::boolean(true),
    OwnedDatum::Null,
    datum::text(view_action(view, &origin_li)),
  ]
}

/// `(resorigtbl, resorigcol)` of every view column.
///
/// A column keeps a non-zero origin only when the stored definition selects a
/// plain column of one base table; computed expressions and unresolvable
/// references stay zero, exactly as PostgreSQL records them.
fn view_origin_li<S: MetaSource>(source: &S, scope: Scope, view: &ViewMeta) -> Vec<(u32, u32)> {
  let Some(definition) = source.view_definition(scope.org, scope.db, view.view_id) else {
    return vec![(0, 0); view.col_li.len()];
  };
  let Some(table) = view_base_table(source, scope, &definition) else {
    return vec![(0, 0); view.col_li.len()];
  };
  view
    .col_li
    .iter()
    .map(|column| {
      table
        .meta
        .column_li
        .iter()
        .find(|candidate| !candidate.dropped && candidate.name.as_str() == column.name.as_str())
        .map_or((0, 0), |candidate| {
          (table.meta.pg_oid, candidate.col_id.get())
        })
    })
    .collect()
}

/// Resolves the single base table of a simple `SELECT ... FROM ...` definition.
pub(crate) fn view_base_table<S: MetaSource>(
  source: &S,
  scope: Scope,
  definition: &str,
) -> Option<TableSnapshot> {
  let from_at = keyword_pos(definition, "from")?;
  let select = definition.get(..from_at)?.trim();
  let rest = definition.get(from_at + "from".len()..)?.trim_start();
  let reference = rest
    .split(|ch: char| ch.is_ascii_whitespace() || ch == ';')
    .next()?
    .trim();
  if reference.is_empty() || select.is_empty() {
    return None;
  }
  let (schema_name, table_name) = split_reference(reference)?;
  let schema_id = schema_name.as_deref().and_then(|name| {
    if name.eq_ignore_ascii_case(PG_CATALOG) {
      Some(SchemaId::new(0))
    } else if name.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      Some(SchemaId::new(u64::MAX))
    } else if name.eq_ignore_ascii_case(ANYDB_SCHEMA) {
      Some(SchemaId::new(u64::MAX - 1))
    } else if name.eq_ignore_ascii_case(CRON_SCHEMA) {
      Some(SchemaId::new(u64::MAX - 2))
    } else {
      let mut index = 0;
      while let Some(schema) = source.schema_at(scope.org, scope.db, index) {
        if schema.name.as_str().eq_ignore_ascii_case(name) {
          return Some(schema.schema_id);
        }
        index += 1;
      }
      None
    }
  });
  let mut index = 0;
  while let Some(table) = source.table_at(scope.org, scope.db, index) {
    let name_match = table.meta.name.as_str() == table_name;
    let schema_match = schema_id.is_none_or(|id| table.meta.schema_id == id);
    if name_match && schema_match {
      return Some(table);
    }
    index += 1;
  }
  None
}

/// Splits a possibly schema-qualified relation reference.
fn split_reference(reference: &str) -> Option<(Option<String>, String)> {
  let mut parts = reference.split('.');
  let first = parts.next()?;
  let second = parts.next();
  if parts.next().is_some() {
    return None;
  }
  let fold = |raw: &str| {
    let raw = raw.trim();
    if raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2 {
      raw
        .get(1..raw.len() - 1)
        .map(|body| body.replace("\"\"", "\""))
    } else {
      Some(raw.to_ascii_lowercase())
    }
  };
  match second {
    Some(name) => Some((fold(first), fold(name)?)),
    None => Some((None, fold(first)?)),
  }
}

/// Position of a standalone SQL keyword outside quotes and parentheses.
fn keyword_pos(text: &str, keyword: &str) -> Option<usize> {
  let lower = text.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let mut depth = 0_usize;
  let mut quoted = false;
  let mut index = 0;
  while index + keyword.len() <= bytes.len() {
    let byte = bytes[index];
    if byte == b'"' {
      quoted = !quoted;
      index += 1;
      continue;
    }
    if quoted {
      index += 1;
      continue;
    }
    match byte {
      b'(' => depth += 1,
      b')' => depth = depth.saturating_sub(1),
      _ => {}
    }
    if depth == 0 && lower.get(index..index + keyword.len()) == Some(keyword) {
      let before_ok = index == 0 || !bytes[index - 1].is_ascii_alphanumeric();
      let after = bytes.get(index + keyword.len()).copied();
      let after_ok = after.is_none_or(|next| !next.is_ascii_alphanumeric() && next != b'_');
      if before_ok && after_ok {
        return Some(index);
      }
    }
    index += 1;
  }
  None
}

/// Renders the minimal `Query` node tree read by schema introspection.
fn view_action(view: &ViewMeta, origin_li: &[(u32, u32)]) -> String {
  let mut target_list = String::new();
  for (index, _) in view.col_li.iter().enumerate() {
    if index != 0 {
      target_list.push(' ');
    }
    let (resorigtbl, resorigcol) = origin_li.get(index).copied().unwrap_or((0, 0));
    let _ = write!(
      target_list,
      "{{TARGETENTRY :resno {} :resorigtbl {resorigtbl} :resorigcol {resorigcol}}}",
      index + 1
    );
  }
  let target_list = if target_list.is_empty() {
    String::from("<>")
  } else {
    format!("({target_list})")
  };
  format!(
    "{{QUERY :commandType 1 :querySource 0 :canSetTag true :resultRelation 0 \
     :hasAggs false :hasWindowFuncs false :hasTargetSRFs false :hasSubLinks false \
     :hasDistinctOn false :hasRecursive false :cteList <> :rtable <> :jointree <> \
     :targetList {target_list} :onConflict <> :returningList <> :groupClause <> \
     :groupDistinct false :groupingSets <> :havingQual <> :windowClause <> \
     :distinctClause <> :sortClause <> :limitOffset <> :limitCount <> \
     :limitOption 0 :rowMarks <> :setOperations <> :constraintDeps <> \
     :withCheckOptions <> :stmt_location 0 :stmt_len 0}}"
  )
}
