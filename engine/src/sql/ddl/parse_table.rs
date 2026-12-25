//! CREATE TABLE element parsing.

use core::num::NonZeroU32;

use anydb_catalog::{FkAction, FkMatch};
use anydb_pg_parser::RefMatch;
use anydb_sql_ir::ReferentialAction;

/// Maps the parsed `ON UPDATE`/`ON DELETE` rule to the catalog action.
pub(super) fn fk_action(action: Option<ReferentialAction>) -> FkAction {
  match action {
    Some(ReferentialAction::Cascade) => FkAction::Cascade,
    Some(ReferentialAction::Restrict) => FkAction::Restrict,
    Some(ReferentialAction::SetNull) => FkAction::SetNull,
    Some(ReferentialAction::SetDefault) => FkAction::SetDefault,
    Some(ReferentialAction::NoAction) | None => FkAction::NoAction,
  }
}

/// Maps the parsed `MATCH` kind to the catalog match type.
fn fk_match(kind: Option<RefMatch>) -> FkMatch {
  match kind {
    Some(RefMatch::Full) => FkMatch::Full,
    Some(RefMatch::Partial) => FkMatch::Partial,
    Some(RefMatch::Simple) | None => FkMatch::Simple,
  }
}

/// Extracts the `(ref_table, ref_schema)` target of a `REFERENCES` clause.
pub(super) fn parse_ref_target(
  arena: &AstArena<'_>,
  table: NodeList,
) -> PgResult<(LocalHipStr<'static>, Option<LocalHipStr<'static>>)> {
  let part_li = node_list_part_li(arena, table);
  let Some(ref_tbl) = part_li.last().filter(|name| !name.is_empty()) else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing object name"));
  };
  let ref_schema = match part_li.as_slice() {
    [schema, _] | [_, schema, _] => Some(LocalHipStr::from(schema.as_str())),
    _ => None,
  };
  Ok((LocalHipStr::from(ref_tbl.as_str()), ref_schema))
}

/// Maps the parsed `MATCH` kind to the catalog match type, rejecting `MATCH PARTIAL`.
pub(super) fn checked_fk_match(kind: Option<RefMatch>) -> PgResult<FkMatch> {
  let matched = fk_match(kind);
  if matched == FkMatch::Partial {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "MATCH PARTIAL not yet implemented",
    ));
  }
  Ok(matched)
}

use super::{
  context::node_list_part_li,
  parse_util::{collect_ident_list, column_type, node_list_name, node_name},
  prelude::*,
};
use crate::sql::dml_host::require_persistable_column_type;

// --- parsing helpers -------------------------------------------------------

pub(super) struct ParsedTable {
  pub(super) name: String,
  pub(super) column_li: Vec<ColumnMeta>,
  pub(super) constraint_li: Vec<ParsedConstraint>,
  pub(super) index_li: Vec<IndexMeta>,
  pub(super) identity_col: Option<ColId>,
  pub(super) fk_li: Vec<ForeignKey>,
}

/// One constraint parsed from `CREATE TABLE`, before its catalog OID exists.
pub(super) struct ParsedConstraint {
  pub(super) name: LocalHipStr<'static>,
  pub(super) kind: ConstraintKind,
  pub(super) conenforced: bool,
  pub(super) convalidated: bool,
  pub(super) conperiod: bool,
  pub(super) col_li: Vec<ColId>,
  pub(super) expr_raw: Option<Vec<u8>>,
}

impl ParsedConstraint {
  /// Builds one enforced, non-period constraint.
  pub(super) fn new(
    name: LocalHipStr<'static>,
    kind: ConstraintKind,
    col_li: Vec<ColId>,
    expr_raw: Option<Vec<u8>>,
  ) -> Self {
    Self {
      name,
      kind,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li,
      expr_raw,
    }
  }

  /// Builds a PostgreSQL 17+ first-class `NOT NULL` constraint.
  pub(super) fn not_null(name: &str, col_li: Vec<ColId>) -> Self {
    Self::new(
      LocalHipStr::from(name),
      ConstraintKind::NotNull,
      col_li,
      None,
    )
  }

  /// Copies a stored constraint without its OID so the copy receives a new one.
  pub(super) fn copy_of(meta: &ConstraintMeta) -> Self {
    Self {
      name: meta.name.clone(),
      kind: meta.kind,
      conenforced: meta.conenforced,
      convalidated: meta.convalidated,
      conperiod: meta.conperiod,
      col_li: meta.col_li.clone(),
      expr_raw: meta.expr_raw.clone(),
    }
  }

  /// Attaches the allocated catalog OID.
  pub(super) fn into_meta(self, pg_oid: NonZeroU32) -> ConstraintMeta {
    ConstraintMeta {
      name: self.name,
      pg_oid,
      kind: self.kind,
      conenforced: self.conenforced,
      convalidated: self.convalidated,
      conperiod: self.conperiod,
      col_li: self.col_li,
      expr_raw: self.expr_raw,
    }
  }
}

/// Key columns plus the optional user-visible constraint name.
pub(super) type UniqueSpec = (Vec<ColId>, Option<String>);

/// Whether one column type has a comparable index key encoding.
///
/// `numeric`, `inet`, `jsonb` and the range families are encoded by
/// `anydb_index::key::encode_key_col_into`, so unique constraints over them are
/// enforced rather than silently skipped. Types outside this set still skip
/// non-unique index registration; a unique index over them fails loudly at DDL
/// time.
pub(super) fn index_key_supported(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Numeric
      | SqlType::Money
      | SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Bytea
      | SqlType::Uuid
      | SqlType::Inet
      | SqlType::Cidr
      | SqlType::Jsonb
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Oid
      | SqlType::Vector
      | SqlType::AnyRange
      | SqlType::Int4Range
      | SqlType::Int8Range
      | SqlType::NumRange
      | SqlType::TsRange
      | SqlType::TsTzRange
      | SqlType::DateRange
      | SqlType::Int4MultiRange
      | SqlType::Int8MultiRange
      | SqlType::NumMultiRange
      | SqlType::TsMultiRange
      | SqlType::TsTzMultiRange
      | SqlType::DateMultiRange
  )
}

/// Diagnostic for a unique index whose key type has no encoding.
pub(super) fn unsupported_unique_key(ty: SqlType) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    format!(
      "cannot cast data type \"{}\" to a unique index key",
      ty.name()
    ),
  )
}

/// Whether `text` contains `name` as a whole identifier, case-insensitively.
pub(super) fn ident_in_text(text: &str, name: &str) -> bool {
  if name.is_empty() {
    return false;
  }
  let text = text.to_ascii_lowercase();
  let bytes = text.as_bytes();
  let mut start = 0;
  while let Some(pos) = text.get(start..).and_then(|tail| tail.find(name)) {
    let idx = start + pos;
    let end = idx + name.len();
    let before = idx == 0 || !is_ident_byte(bytes.get(idx - 1).copied().unwrap_or(b' '));
    let after = end == bytes.len() || !is_ident_byte(bytes.get(end).copied().unwrap_or(b' '));
    if before && after {
      return true;
    }
    start = idx + 1;
  }
  false
}

/// Whether `byte` continues a SQL identifier.
pub(super) const fn is_ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Replaces whole-identifier occurrences of `from` with `to`.
///
/// `LIKE` copies expressions that keep the source table qualifier, so the
/// cloned constraint or generated expression must point at the new relation.
pub(super) fn replace_ident(text: &str, from: &str, to: &str) -> String {
  if from.is_empty() || from.eq_ignore_ascii_case(to) {
    return String::from(text);
  }
  let lower = text.to_ascii_lowercase();
  let needle = from.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let mut out = String::with_capacity(text.len());
  let mut start = 0;
  while let Some(pos) = lower.get(start..).and_then(|tail| tail.find(&needle)) {
    let idx = start + pos;
    let end = idx + needle.len();
    let before = idx == 0 || !is_ident_byte(bytes.get(idx - 1).copied().unwrap_or(b' '));
    let after = end == bytes.len() || !is_ident_byte(bytes.get(end).copied().unwrap_or(b' '));
    if before && after {
      if let Some(prefix) = text.get(start..idx) {
        out.push_str(prefix);
      }
      out.push_str(to);
      start = end;
    } else {
      start = idx + 1;
    }
  }
  if let Some(tail) = text.get(start..) {
    out.push_str(tail);
  }
  out
}

/// Extracts the source relation of a parenthesized `LIKE` element.
pub(super) fn like_source_name(raw: &str) -> Option<String> {
  let upper = raw.to_ascii_uppercase();
  let bytes = upper.as_bytes();
  let mut search = 0;
  while let Some(rel) = upper.get(search..).and_then(|tail| tail.find("LIKE")) {
    let pos = search + rel;
    let before = bytes.get(pos.wrapping_sub(1)).copied();
    let after = bytes.get(pos + 4).copied();
    let ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    if before.is_some_and(ident) || after.is_some_and(ident) {
      search = pos + 4;
      continue;
    }
    let rest = raw.get(pos + 4..)?.trim_start();
    let mut name = String::new();
    let mut in_quote = false;
    for ch in rest.chars() {
      if ch == '"' {
        in_quote = !in_quote;
        name.push(ch);
        continue;
      }
      if !in_quote && (ch.is_whitespace() || ch == ',' || ch == ')') {
        break;
      }
      name.push(ch);
    }
    let name = name.trim().trim_matches('"');
    if !name.is_empty() {
      return Some(String::from(name));
    }
    search = pos + 4;
  }
  None
}

#[inline(never)]
pub(super) fn parse_table_def<F>(
  arena: &AstArena<'_>,
  def: &TableDef,
  sql: &str,
  plugin_reg: &PluginRegistry,
  enum_oid: F,
) -> PgResult<ParsedTable>
where
  F: Fn(&[&str]) -> Option<u32>,
{
  let table_name = node_list_name(arena, def.name)?;
  let mut column_li: Vec<ColumnMeta> = Vec::new();
  let mut constraint_li: Vec<ParsedConstraint> = Vec::new();
  let mut fk_li: Vec<ForeignKey> = Vec::new();
  let mut identity_col = None;
  let mut inline_pk_li = Vec::new();
  let mut table_pk_li = Vec::new();
  let mut table_pk_name = None;
  let mut unique_li: Vec<UniqueSpec> = Vec::new();

  for id in arena.list_slice(def.element_li) {
    match arena.node(*id) {
      Node::Column(column) => {
        let col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
        let (mut ty, elem_type, serial, enum_type_oid, typmod) = match arena.node(column.type_name)
        {
          Node::Type(type_name) => {
            let enum_type_oid = if type_name.builtin.is_none() {
              let part_li = node_list_part_li(arena, type_name.name);
              let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
              enum_oid(&ref_li)
            } else {
              None
            };
            // A catalog enum stores its labels as text; resolving it through
            // the static map would reject a perfectly valid user type.
            let (ty, elem, serial) = if enum_type_oid.is_some() {
              if type_name.array_dim > 0 {
                (SqlType::AnyArray, Some(SqlType::Text), false)
              } else {
                (SqlType::Text, None, false)
              }
            } else {
              column_type(arena, type_name, Some(plugin_reg))?
            };
            (
              ty,
              elem,
              serial,
              enum_type_oid,
              column_typmod(arena, type_name, ty)?,
            )
          }
          _ => (SqlType::Text, None, false, None, -1),
        };
        if ty == SqlType::AnyArray
          && let Some(elem) = elem_type
        {
          // Keep the concrete array OID so drivers decode elements correctly.
          ty = elem.array_of();
        }
        let mut meta = ColumnMeta::new(col_id, column.name.name.as_str(), ty);
        meta.typmod = typmod;
        if let Some(elem) = elem_type {
          meta = meta.with_elem_type(elem);
        }
        meta.enum_type_oid = enum_type_oid;
        let mut identity = serial;
        let mut primary = false;
        for constraint_id in arena.list_slice(column.constraint_li) {
          let Node::Constraint { node, .. } = arena.node(*constraint_id) else {
            continue;
          };
          match node {
            Constraint::NotNull => meta.not_null = true,
            Constraint::Identity { .. } => identity = true,
            Constraint::PrimaryKey => primary = true,
            Constraint::Unique => unique_li.push((vec![col_id], None)),
            Constraint::Check(expr_id) => {
              let expr_sql = arena.expr(*expr_id).span().slice(sql);
              constraint_li.push(ParsedConstraint::new(
                LocalHipStr::from(format!("{table_name}_{}_check", column.name.name.as_str())),
                ConstraintKind::Check,
                vec![col_id],
                Some(expr_sql.as_bytes().to_vec()),
              ));
            }
            Constraint::Generated { expr, stored } => {
              meta.attgenerated = match stored {
                Some(false) => GeneratedKind::Virtual,
                _ => GeneratedKind::Stored,
              };
              let gen_sql = arena.expr(*expr).span().slice(sql);
              meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(gen_sql)));
            }
            Constraint::Default(expr) => {
              // A plain default keeps its source expression; the insert path
              // evaluates it once per row so volatile defaults stay correct.
              let default_sql = arena.expr(*expr).span().slice(sql);
              meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
            }
            Constraint::References {
              table,
              column_li,
              match_type,
              on_update,
              on_delete,
            } => {
              let match_type = checked_fk_match(*match_type)?;
              let (ref_table, ref_schema) = parse_ref_target(arena, *table)?;
              let ref_col_li: Vec<LocalHipStr<'static>> = collect_ident_list(arena, *column_li)
                .into_iter()
                .map(LocalHipStr::from)
                .collect();
              let fk_name = LocalHipStr::from(format!("{}_fkey", column.name.name.as_str()));
              constraint_li.push(ParsedConstraint::new(
                fk_name.clone(),
                ConstraintKind::ForeignKey,
                vec![col_id],
                None,
              ));
              fk_li.push(ForeignKey {
                name: fk_name,
                col_li: vec![col_id],
                ref_table,
                ref_schema,
                ref_col_name_li: ref_col_li,
                on_update: fk_action(*on_update),
                on_delete: fk_action(*on_delete),
                match_type,
              });
            }
            _ => {}
          }
        }
        if primary {
          meta.not_null = true;
          inline_pk_li.push(col_id);
        }
        if identity {
          meta.not_null = true;
          identity_col = Some(col_id);
        }
        column_li.push(meta);
      }
      Node::TableConstraint(constraint) => {
        let key_li: Vec<ColId> = arena
          .list_slice(constraint.column_li)
          .iter()
          .filter_map(|cid| node_name(arena, *cid))
          .filter_map(|name| {
            column_li
              .iter()
              .find(|c| c.name.as_str() == name)
              .map(|c| c.col_id)
          })
          .collect();
        let explicit_name = constraint
          .name
          .as_ref()
          .map(|ident| ident.as_str().to_owned());
        match &constraint.constraint {
          Constraint::PrimaryKey => {
            table_pk_li = key_li;
            table_pk_name = explicit_name;
          }
          Constraint::Unique => unique_li.push((key_li, explicit_name)),
          Constraint::Check(expr_id) => {
            let expr_sql = arena.expr(*expr_id).span().slice(sql);
            constraint_li.push(ParsedConstraint::new(
              LocalHipStr::from(
                explicit_name
                  .unwrap_or_else(|| format!("{table_name}_check_{}", constraint_li.len())),
              ),
              ConstraintKind::Check,
              Vec::new(),
              Some(expr_sql.as_bytes().to_vec()),
            ));
          }
          Constraint::References {
            table,
            column_li: ref_col_node_li,
            match_type,
            on_update,
            on_delete,
          } => {
            let match_type = checked_fk_match(*match_type)?;
            let (ref_table, ref_schema) = parse_ref_target(arena, *table)?;
            let ref_col_name_li: Vec<LocalHipStr<'static>> =
              collect_ident_list(arena, *ref_col_node_li)
                .into_iter()
                .map(LocalHipStr::from)
                .collect();
            let fk_name = LocalHipStr::from(
              explicit_name.unwrap_or_else(|| format!("{table_name}_fkey_{}", fk_li.len())),
            );
            constraint_li.push(ParsedConstraint::new(
              fk_name.clone(),
              ConstraintKind::ForeignKey,
              key_li.clone(),
              None,
            ));
            fk_li.push(ForeignKey {
              name: fk_name,
              col_li: key_li,
              ref_table,
              ref_schema,
              ref_col_name_li,
              on_update: fk_action(*on_update),
              on_delete: fk_action(*on_delete),
              match_type,
            });
          }
          _ => {}
        }
      }
      _ => {}
    }
  }
  if column_li
    .iter()
    .any(|col| col.attgenerated != GeneratedKind::None)
  {
    let generated_name_li: Vec<String> = column_li
      .iter()
      .filter(|col| col.attgenerated != GeneratedKind::None)
      .map(|col| col.name.as_str().to_ascii_lowercase())
      .collect();
    for col in &column_li {
      if col.attgenerated == GeneratedKind::None {
        continue;
      }
      let Some(OwnedDatum::Text(expr)) = col.default_val.as_ref() else {
        continue;
      };
      if generated_name_li
        .iter()
        .any(|name| ident_in_text(expr.as_str(), name))
      {
        return Err(pg_error(
          "42P17",
          "A generated column cannot reference another generated column.",
        ));
      }
    }
  }
  if column_li.is_empty() && def.query.is_none() && like_source_name(def.span.slice(sql)).is_none()
  {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE TABLE has no columns",
    ));
  }
  for col in &column_li {
    require_persistable_column_type(col.pg_type, col.elem_type)?;
  }
  let pk_li = if inline_pk_li.is_empty() {
    table_pk_li
  } else {
    inline_pk_li
  };
  if !pk_li.is_empty() {
    for col in &mut column_li {
      if pk_li.contains(&col.col_id) {
        col.not_null = true;
      }
    }
    constraint_li.push(ParsedConstraint::new(
      LocalHipStr::from(table_pk_name.unwrap_or_else(|| format!("{table_name}_pkey"))),
      ConstraintKind::PrimaryKey,
      pk_li,
      None,
    ));
  }
  for col in &column_li {
    if col.not_null {
      constraint_li.push(ParsedConstraint::not_null(
        &format!("{}_{}_not_null", table_name, col.name.as_str()),
        vec![col.col_id],
      ));
    }
  }

  let mut index_li = Vec::new();
  for (key_li, explicit_name) in unique_li {
    if key_li.is_empty() {
      continue;
    }
    let mut unsupported_ty = None;
    for col_id in &key_li {
      match column_li.iter().find(|col| col.col_id == *col_id) {
        Some(col) if index_key_supported(col.pg_type) => {}
        Some(col) => {
          unsupported_ty.get_or_insert(col.pg_type);
          break;
        }
        None => {
          unsupported_ty.get_or_insert(SqlType::Unknown);
          break;
        }
      }
    }
    if let Some(ty) = unsupported_ty {
      // A `UNIQUE` constraint must never succeed without an enforceable index.
      return Err(unsupported_unique_key(ty));
    }
    let suffix = key_li
      .iter()
      .map(|col| col.get().to_string())
      .collect::<Vec<_>>()
      .join("_");
    let index_name = explicit_name.unwrap_or_else(|| format!("{table_name}_u{suffix}"));
    constraint_li.push(ParsedConstraint::new(
      LocalHipStr::from(index_name.as_str()),
      ConstraintKind::Unique,
      key_li.clone(),
      None,
    ));
    let mut index = IndexMeta::new(IndexId::new(0), index_name.as_str(), 0, key_li);
    index.unique = true;
    index_li.push(index);
  }
  Ok(ParsedTable {
    name: table_name,
    column_li,
    constraint_li,
    index_li,
    identity_col,
    fk_li,
  })
}

/// Resolves the PostgreSQL type modifier of a declared column.
///
/// `varchar(n)`/`character(n)` store `n + VARHDRSZ`, `numeric(p,s)` packs both
/// fields, and time types store their fractional-second precision directly.
/// Types without a modifier stay at `-1`.
pub(super) fn column_typmod(
  arena: &AstArena<'_>,
  type_name: &TypeName,
  ty: SqlType,
) -> PgResult<i32> {
  // An array column carries the element type's modifier, so `varchar(3)[]`
  // and `bit(8)[]` keep their declared width.
  let family = if ty.is_array() || ty == SqlType::AnyArray {
    type_name.builtin.unwrap_or(ty)
  } else {
    ty
  };
  column_typmod_value(family, &typmod_value_li(arena, type_name)?)
}

/// Shared modifier encoding used by both the AST and rendered-source paths.
fn column_typmod_value(ty: SqlType, value_li: &[i32]) -> PgResult<i32> {
  match ty {
    SqlType::Varchar | SqlType::Bpchar => match value_li.first() {
      None if ty == SqlType::Bpchar => Ok(5),
      None => Ok(-1),
      Some(&width) if width >= 1 => Ok(width.saturating_add(4)),
      Some(_) => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "length must be at least 1",
      )),
    },
    SqlType::Numeric => {
      let [precision, scale] = match value_li {
        [] => return Ok(-1),
        [precision] => [*precision, 0],
        [precision, scale] => [*precision, *scale],
        _ => {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "invalid numeric type modifier",
          ));
        }
      };
      if !(1..=1_000).contains(&precision)
        || !(-1_000..=1_000).contains(&scale)
        || scale > precision
      {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "invalid numeric precision or scale",
        ));
      }
      let raw = (precision << 16) | (scale & 0xffff);
      Ok(raw.saturating_add(4))
    }
    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time | SqlType::TimeTz => {
      match value_li.first() {
        None => Ok(-1),
        Some(&precision) if (0..=6).contains(&precision) => Ok(precision),
        Some(_) => Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "time precision must be between 0 and 6",
        )),
      }
    }
    SqlType::Bit | SqlType::VarBit => bit_typmod_value(ty, value_li.first().copied()),
    SqlType::Vector => match value_li.first() {
      None => Ok(-1),
      Some(&dim) if dim >= 1 => Ok(dim),
      Some(_) => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "vector dimension must be at least 1",
      )),
    },
    _ => Ok(-1),
  }
}

/// Reads every integer literal of a type modifier list.
fn typmod_value_li(arena: &AstArena<'_>, type_name: &TypeName) -> PgResult<Vec<i32>> {
  arena
    .list_slice(type_name.typmod_li)
    .iter()
    .map(|&id| typmod_value_of(arena, id))
    .collect()
}

/// Reads one signed integer literal of a type modifier.
fn typmod_value_of(arena: &AstArena<'_>, id: NodeId) -> PgResult<i32> {
  match arena.node(id) {
    Node::Expr(Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    }) => text
      .trim()
      .replace('_', "")
      .parse::<i32>()
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid type modifier")),
    Node::Expr(Expr::Unary {
      op: UnaryOp::Plus,
      expr,
      ..
    }) => typmod_value_of(arena, expr.node()),
    Node::Expr(Expr::Unary {
      op: UnaryOp::Minus,
      expr,
      ..
    }) => typmod_value_of(arena, expr.node())?
      .checked_neg()
      .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid type modifier")),
    _ => Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "type modifier must be an integer",
    )),
  }
}

/// Validates an explicit bit width and applies the type's default.
fn bit_typmod_value(ty: SqlType, explicit: Option<i32>) -> PgResult<i32> {
  match ty {
    SqlType::Bit => match explicit.unwrap_or(1) {
      width if width < 1 => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "bit length must be at least 1",
      )),
      width => Ok(width),
    },
    SqlType::VarBit => match explicit {
      Some(width) if width < 1 => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "bit varying length must be at least 1",
      )),
      Some(width) => Ok(width),
      None => Ok(-1),
    },
    _ => Ok(-1),
  }
}
