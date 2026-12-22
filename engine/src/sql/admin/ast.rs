//! AST extraction and `RETURNING` projection helpers for `anydb.*` DML and calls.

use anydb_base::{OidMap, OwnedDatum, SqlType};
use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_COLUMN,
};
use anydb_pg_parser::{
  AstArena, DeleteStmt, Expr, ExprAstId, InsertSource, InsertStmt, Literal, Node, NodeList, Parsed,
  UnaryOp, UpdateStmt,
};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{ANYDB_SCHEMA, RelationSpec, relation_in};

/// Scalar constant evaluated from an AST expression or positional parameter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ScalarVal {
  Null,
  Bool(bool),
  Int(i128),
  Text(String),
  Bytea(Vec<u8>),
}

impl ScalarVal {
  pub(super) fn as_str(&self) -> PgResult<&str> {
    match self {
      Self::Text(text) => Ok(text.as_str()),
      _ => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "expected string literal or parameter",
      )),
    }
  }

  pub(super) fn as_bool(&self) -> PgResult<bool> {
    match self {
      Self::Bool(flag) => Ok(*flag),
      Self::Text(text) if text.eq_ignore_ascii_case("true") || text == "t" => Ok(true),
      Self::Text(text) if text.eq_ignore_ascii_case("false") || text == "f" => Ok(false),
      _ => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "expected boolean literal or parameter",
      )),
    }
  }

  pub(super) fn as_u64(&self) -> PgResult<u64> {
    match self {
      Self::Int(val) => u64::try_from(*val)
        .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "integer out of u64 range")),
      Self::Text(text) => text
        .parse::<u64>()
        .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid u64 literal")),
      _ => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "expected integer literal or parameter",
      )),
    }
  }

  pub(super) fn as_u32(&self) -> PgResult<u32> {
    u32::try_from(self.as_u64()?)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "integer out of u32 range"))
  }

  pub(super) fn as_opt_u64(&self) -> PgResult<Option<u64>> {
    match self {
      Self::Null => Ok(None),
      other => Ok(Some(other.as_u64()?)),
    }
  }

  pub(super) fn as_bytes(&self) -> PgResult<Vec<u8>> {
    match self {
      Self::Bytea(bytes) => Ok(bytes.clone()),
      Self::Text(text) => {
        if let Some(hex) = text.strip_prefix("\\x") {
          if hex.len() % 2 != 0 {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "bytea hex length must be even",
            ));
          }
          let mut out = Vec::with_capacity(hex.len() / 2);
          let bytes = hex.as_bytes();
          for pair in bytes.chunks(2) {
            let hi = (pair[0] as char).to_digit(16);
            let lo = (pair[1] as char).to_digit(16);
            let (Some(hi), Some(lo)) = (hi, lo) else {
              return Err(pg_error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                "invalid bytea hex literal",
              ));
            };
            out.push(((hi << 4) | lo) as u8);
          }
          Ok(out)
        } else {
          Ok(text.as_bytes().to_vec())
        }
      }
      _ => Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "expected bytea literal or parameter",
      )),
    }
  }
}

/// Returns the lowercased table name when `relation` resolves to `anydb.<table>`.
///
/// Qualified names must name the `anydb` schema directly. Unqualified names
/// walk `search_li` in order: a local table in an earlier schema shadows the
/// admin schema through `shadowed`, matching PostgreSQL name resolution.
pub(super) fn resolve_admin_relation(
  arena: &AstArena<'_>,
  relation: NodeList,
  search_li: &[String],
  mut shadowed: impl FnMut(&str, &str) -> bool,
) -> Option<String> {
  let slice = arena.list_slice(relation);
  match slice {
    [schema_id, table_id] => {
      let (Node::Ident(schema), Node::Ident(table)) =
        (arena.node(*schema_id), arena.node(*table_id))
      else {
        return None;
      };
      if !schema.as_str().eq_ignore_ascii_case(ANYDB_SCHEMA) {
        return None;
      }
      relation_in(ANYDB_SCHEMA, table.as_str())?;
      Some(table.as_str().to_ascii_lowercase())
    }
    [table_id] => {
      let Node::Ident(table) = arena.node(*table_id) else {
        return None;
      };
      let name = table.as_str().to_ascii_lowercase();
      relation_in(ANYDB_SCHEMA, &name)?;
      for schema in search_li {
        if schema.eq_ignore_ascii_case(ANYDB_SCHEMA) {
          return Some(name);
        }
        if shadowed(schema.as_str(), &name) {
          return None;
        }
      }
      None
    }
    _ => None,
  }
}

pub(super) fn eval_scalar(
  parsed: &Parsed<'_>,
  expr_id: ExprAstId,
  param_li: &[OwnedDatum],
) -> PgResult<ScalarVal> {
  match parsed.expr(expr_id) {
    Expr::Literal { lit, .. } => match lit {
      Literal::Null => Ok(ScalarVal::Null),
      Literal::Bool(flag) => Ok(ScalarVal::Bool(*flag)),
      Literal::String { value, .. } => Ok(ScalarVal::Text(value.as_str().to_owned())),
      Literal::Number { text, .. } => {
        let clean: String = text.chars().filter(|ch| *ch != '_').collect();
        let val = clean.parse::<i128>().map_err(|_| {
          pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("unsupported numeric literal `{text}`"),
          )
        })?;
        Ok(ScalarVal::Int(val))
      }
    },
    Expr::Unary { op, expr, .. } => {
      let inner = eval_scalar(parsed, *expr, param_li)?;
      match op {
        UnaryOp::Plus => Ok(inner),
        UnaryOp::Minus => match inner {
          ScalarVal::Int(val) => val
            .checked_neg()
            .map(ScalarVal::Int)
            .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "integer overflow")),
          _ => Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "unary minus requires integer literal",
          )),
        },
        UnaryOp::Not => Ok(ScalarVal::Bool(!inner.as_bool()?)),
        UnaryOp::BitNot | UnaryOp::Other(_) => Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "unsupported unary operator in anydb DML",
        )),
      }
    }
    Expr::Param { id, .. } => {
      let idx = id
        .checked_sub(1)
        .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid parameter index"))?
        as usize;
      let datum = param_li.get(idx).ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("missing parameter ${id}"),
        )
      })?;
      Ok(match datum {
        OwnedDatum::Null => ScalarVal::Null,
        OwnedDatum::Bool(flag) => ScalarVal::Bool(*flag),
        OwnedDatum::Int2(v) => ScalarVal::Int(i128::from(*v)),
        OwnedDatum::Int4(v) => ScalarVal::Int(i128::from(*v)),
        OwnedDatum::Int8(v) => ScalarVal::Int(i128::from(*v)),
        OwnedDatum::Uint4(v) => ScalarVal::Int(i128::from(*v)),
        OwnedDatum::Uint8(v) => ScalarVal::Int(i128::from(*v)),
        OwnedDatum::Text(text) => ScalarVal::Text(text.as_str().to_owned()),
        OwnedDatum::Bytea(bytes) => ScalarVal::Bytea(bytes.as_ref().to_vec()),
        _ => {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "unsupported parameter type in anydb DML",
          ));
        }
      })
    }
    Expr::Cast { expr, .. } => eval_scalar(parsed, *expr, param_li),
    _ => Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "anydb DML requires literal or parameter expressions",
    )),
  }
}

/// Collects the inferred PostgreSQL OIDs of `$n` parameters in one admin statement.
pub(super) struct ParamTyCollector {
  slot_li: Vec<Option<SqlType>>,
}

impl ParamTyCollector {
  pub(super) const fn new() -> Self {
    Self {
      slot_li: Vec::new(),
    }
  }

  /// Assigns `ty` to every parameter occurring inside `expr_id` and validates
  /// that the expression is one of the scalar forms the admin path evaluates.
  pub(super) fn assign(
    &mut self,
    parsed: &Parsed<'_>,
    expr_id: ExprAstId,
    ty: SqlType,
  ) -> PgResult<()> {
    match parsed.expr(expr_id) {
      Expr::Literal { .. } => Ok(()),
      Expr::Unary { op, expr, .. } => {
        if matches!(op, UnaryOp::BitNot | UnaryOp::Other(_)) {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "unsupported unary operator in anydb DML",
          ));
        }
        self.assign(parsed, *expr, ty)
      }
      Expr::Cast { expr, .. } => self.assign(parsed, *expr, ty),
      Expr::Param { id, .. } => {
        let idx = id
          .checked_sub(1)
          .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid parameter index"))?
          as usize;
        if self.slot_li.len() <= idx {
          self.slot_li.resize(idx + 1, None);
        }
        if self.slot_li[idx].is_none() {
          self.slot_li[idx] = Some(ty);
        }
        Ok(())
      }
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "anydb DML requires literal or parameter expressions",
      )),
    }
  }

  /// Finishes inference, defaulting untyped slots to `text`.
  pub(super) fn finish(self) -> Vec<u32> {
    self
      .slot_li
      .into_iter()
      .map(|ty| OidMap::oid(ty.unwrap_or(SqlType::Text)).0)
      .collect()
  }
}

fn col_ref_name(parsed: &Parsed<'_>, expr_id: ExprAstId) -> PgResult<String> {
  let Expr::ColumnRef { field_li, .. } = parsed.expr(expr_id) else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected column identifier",
    ));
  };
  let Some(&last_id) = parsed.arena.list_slice(*field_li).last() else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "empty column reference",
    ));
  };
  let Node::Ident(ident) = parsed.arena.node(last_id) else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected column identifier",
    ));
  };
  Ok(ident.as_str().to_ascii_lowercase())
}

/// A column name paired with its value expression.
pub(super) type ExprPair = (String, ExprAstId);
/// Columns and value expression tuples extracted from an `INSERT ... VALUES` AST.
pub(super) type InsertShape = (Vec<String>, Vec<Vec<ExprAstId>>);
/// `SET` and `WHERE` equality shapes extracted from an `UPDATE` AST.
pub(super) type UpdateShape = (Vec<ExprPair>, Vec<ExprPair>);
/// Column indices, output names and output types for a `RETURNING` projection.
pub(super) type ReturningSchema = (Vec<usize>, Vec<String>, Vec<SqlType>);
/// Output schema and materialized rows for a `RETURNING` projection.
pub(super) type ReturningRowLi = (Vec<String>, Vec<SqlType>, Vec<Vec<OwnedDatum>>);

pub(super) fn insert_shape(
  parsed: &Parsed<'_>,
  ins: &InsertStmt<'_>,
  default_col_li: &[&str],
) -> PgResult<InsertShape> {
  let col_li: Vec<String> = if ins.column_li.is_empty() {
    default_col_li
      .iter()
      .map(|name| (*name).to_owned())
      .collect()
  } else {
    let mut col_li = Vec::with_capacity(ins.column_li.len());
    for &id in parsed.arena.list_slice(ins.column_li) {
      let name = match parsed.arena.node(id) {
        Node::Ident(ident) => ident.as_str().to_ascii_lowercase(),
        Node::Expr(_) => col_ref_name(parsed, ExprAstId(id.0))?,
        _ => {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "expected column name in INSERT",
          ));
        }
      };
      col_li.push(name);
    }
    col_li
  };
  let InsertSource::Values(val_row_node_li) = &ins.source else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "anydb DML only supports INSERT ... VALUES",
    ));
  };
  let mut out_li = Vec::with_capacity(val_row_node_li.len());
  for &row_id in parsed.arena.list_slice(*val_row_node_li) {
    let Node::Expr(Expr::Row { element_li, .. }) = parsed.arena.node(row_id) else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "expected VALUES row tuple",
      ));
    };
    let elem_slice = parsed.arena.list_slice(*element_li);
    if elem_slice.len() != col_li.len() {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "VALUES row length does not match column count",
      ));
    }
    out_li.push(
      elem_slice
        .iter()
        .map(|&expr_node| ExprAstId(expr_node.0))
        .collect(),
    );
  }
  Ok((col_li, out_li))
}

pub(super) fn eval_insert_row(
  parsed: &Parsed<'_>,
  expr_li: &[ExprAstId],
  param_li: &[OwnedDatum],
) -> PgResult<Vec<ScalarVal>> {
  expr_li
    .iter()
    .map(|&expr_id| eval_scalar(parsed, expr_id, param_li))
    .collect()
}

pub(super) fn eval_expr_pair_li(
  parsed: &Parsed<'_>,
  pair_li: &[ExprPair],
  param_li: &[OwnedDatum],
) -> PgResult<Vec<(String, ScalarVal)>> {
  pair_li
    .iter()
    .map(|(col, expr_id)| Ok((col.clone(), eval_scalar(parsed, *expr_id, param_li)?)))
    .collect()
}

fn push_unique_pair(
  out: &mut Vec<ExprPair>,
  col: String,
  expr_id: ExprAstId,
  clause: &str,
) -> PgResult<()> {
  if out.iter().any(|(name, _)| name == &col) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("duplicate {clause} condition on column `{col}`"),
    ));
  }
  out.push((col, expr_id));
  Ok(())
}

pub(super) fn update_shape(parsed: &Parsed<'_>, upd: &UpdateStmt<'_>) -> PgResult<UpdateShape> {
  if !upd.from_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "UPDATE ... FROM is not supported on anydb.*",
    ));
  }
  let mut out = Vec::with_capacity(upd.set_li.len());
  for &id in parsed.arena.list_slice(upd.set_li) {
    let Node::Assign(assign) = parsed.arena.node(id) else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid SET assignment",
      ));
    };
    let col = col_ref_name(parsed, assign.target)?;
    push_unique_pair(&mut out, col, assign.value, "SET")?;
  }
  let where_li = where_shape(parsed, upd.where_clause)?;
  Ok((out, where_li))
}

pub(super) fn delete_where_shape(
  parsed: &Parsed<'_>,
  del: &DeleteStmt<'_>,
) -> PgResult<Vec<ExprPair>> {
  if !del.using_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "DELETE ... USING is not supported on anydb.*",
    ));
  }
  where_shape(parsed, del.where_clause)
}

pub(super) fn where_shape(
  parsed: &Parsed<'_>,
  where_opt: Option<ExprAstId>,
) -> PgResult<Vec<ExprPair>> {
  let mut out = Vec::new();
  if let Some(expr_id) = where_opt {
    collect_where_conjunct(parsed, expr_id, &mut out)?;
  }
  Ok(out)
}

fn collect_where_conjunct(
  parsed: &Parsed<'_>,
  expr_id: ExprAstId,
  out: &mut Vec<ExprPair>,
) -> PgResult<()> {
  match parsed.expr(expr_id) {
    Expr::Binary {
      op, left, right, ..
    } if op.eq_ignore_ascii_case("AND") => {
      collect_where_conjunct(parsed, *left, out)?;
      collect_where_conjunct(parsed, *right, out)?;
      Ok(())
    }
    Expr::Binary {
      op, left, right, ..
    } if op.as_str() == "=" => {
      if let Ok(col) = col_ref_name(parsed, *left) {
        if col_ref_name(parsed, *right).is_ok() {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "WHERE condition in anydb DML must compare a column with a literal/parameter",
          ));
        }
        push_unique_pair(out, col, *right, "WHERE")
      } else if let Ok(col) = col_ref_name(parsed, *right) {
        push_unique_pair(out, col, *left, "WHERE")
      } else {
        Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "WHERE condition in anydb DML must compare a column with a literal/parameter",
        ))
      }
    }
    _ => Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "anydb DML WHERE only supports equality conjuncts (`col = val AND ...`)",
    )),
  }
}

pub(super) fn find_col<'a>(pair_li: &'a [(String, ScalarVal)], key: &str) -> Option<&'a ScalarVal> {
  pair_li.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}

pub(super) fn require_col<'a>(
  pair_li: &'a [(String, ScalarVal)],
  key: &str,
) -> PgResult<&'a ScalarVal> {
  find_col(pair_li, key).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("missing required column `{key}`"),
    )
  })
}

pub(super) fn returning_col_li(
  parsed: &Parsed<'_>,
  spec: &RelationSpec,
  returning_li: NodeList,
) -> PgResult<ReturningSchema> {
  let mut col_idx_li = Vec::new();
  let mut name_li = Vec::new();
  let mut ty_li = Vec::new();
  for &node_id in parsed.arena.list_slice(returning_li) {
    let Node::Target(target) = parsed.arena.node(node_id) else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid RETURNING item",
      ));
    };
    let is_star = match parsed.expr(target.expr) {
      Expr::ColumnRef { field_li, .. } => parsed
        .arena
        .list_slice(*field_li)
        .last()
        .is_some_and(|id| matches!(parsed.arena.node(*id), Node::Star(_))),
      _ => false,
    };
    if is_star {
      for (idx, col) in spec.col_li.iter().enumerate() {
        col_idx_li.push(idx);
        name_li.push(col.name.to_owned());
        ty_li.push(col.sql_type);
      }
      continue;
    }
    let col_name = col_ref_name(parsed, target.expr)?;
    let idx = spec.column_index(&col_name).ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_COLUMN,
        format!(
          "column \"{col_name}\" of relation \"{}\" does not exist",
          spec.name
        ),
      )
    })?;
    let out_name = target
      .alias
      .as_ref()
      .map_or_else(|| col_name.clone(), |alias| alias.name.as_str().to_owned());
    col_idx_li.push(idx);
    name_li.push(out_name);
    ty_li.push(spec.col_li[idx].sql_type);
  }
  Ok((col_idx_li, name_li, ty_li))
}

pub(super) fn project_returning(
  parsed: &Parsed<'_>,
  spec: &RelationSpec,
  returning_li: NodeList,
  row_li: Vec<Vec<OwnedDatum>>,
) -> PgResult<ReturningRowLi> {
  if returning_li.is_empty() {
    return Ok((Vec::new(), Vec::new(), Vec::new()));
  }
  let (col_idx_li, name_li, ty_li) = returning_col_li(parsed, spec, returning_li)?;
  let projected = row_li
    .into_iter()
    .map(|row| {
      col_idx_li
        .iter()
        .map(|&idx| row.get(idx).cloned().unwrap_or(OwnedDatum::Null))
        .collect()
    })
    .collect();
  Ok((name_li, ty_li, projected))
}
