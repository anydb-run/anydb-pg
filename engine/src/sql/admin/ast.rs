//! AST extraction and `RETURNING` projection helpers for `anydb.*` DML and calls.

use anydb_base::{AuthCredential, EngineKind, OwnedDatum, SqlType, TimeoutBudget};
use anydb_org::{DbEngine, DbInstall, InstallFuture, Result as OrgResult};
use anydb_pg_err::{SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_COLUMN};
use anydb_pg_parser::{
  AstArena, Expr, ExprAstId, InsertSource, InsertStmt, Literal, Node, NodeList, Parsed, UnaryOp,
  UpdateStmt,
};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::RelationSpec;
use ihash::hash256;

/// Minimal static [`DbEngine`] adapter for any configured protocol kind.
pub(super) struct AdminDbEngine(pub(super) EngineKind);

impl DbEngine for AdminDbEngine {
  fn kind(&self) -> EngineKind {
    self.0
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, verifier: &[u8]) -> OrgResult<AuthCredential> {
    let raw = if verifier.is_empty() {
      b"SCRAM-SHA-256:anydb".as_slice()
    } else {
      verifier
    };
    match self.0 {
      EngineKind::Valkey => Ok(AuthCredential::ValkeySha256(hash256(raw))),
      EngineKind::Pg | EngineKind::MariaDb | EngineKind::Oracle => {
        Ok(AuthCredential::ScramSha256(raw.to_vec()))
      }
    }
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

/// Scalar constant evaluated from an AST expression or positional parameter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ScalarVal {
  Null,
  Bool(bool),
  Int(i128),
  Text(String),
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
}

/// Returns lowercased table name if `relation` explicitly targets `anydb.<table>`.
pub(super) fn resolve_admin_relation(arena: &AstArena<'_>, relation: NodeList) -> Option<String> {
  let slice = arena.list_slice(relation);
  if slice.len() != 2 {
    return None;
  }
  let (Node::Ident(schema), Node::Ident(table)) = (arena.node(slice[0]), arena.node(slice[1]))
  else {
    return None;
  };
  schema
    .as_str()
    .eq_ignore_ascii_case("anydb")
    .then(|| table.as_str().to_ascii_lowercase())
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
          SQLSTATE_INVALID_PARAMETER_VALUE,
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
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "anydb DML requires literal or parameter expressions",
    )),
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

/// Columns and value tuples extracted from an `INSERT ... VALUES` AST.
pub(super) type InsertValues = (Vec<String>, Vec<Vec<ScalarVal>>);
/// Output schema and materialized rows for a `RETURNING` projection.
pub(super) type ReturningRows = (Vec<String>, Vec<SqlType>, Vec<Vec<OwnedDatum>>);

pub(super) fn extract_insert_rows(
  parsed: &Parsed<'_>,
  ins: &InsertStmt<'_>,
  default_col_li: &[&str],
  param_li: &[OwnedDatum],
) -> PgResult<InsertValues> {
  let col_li: Vec<String> = if ins.column_li.is_empty() {
    default_col_li
      .iter()
      .map(|name| (*name).to_owned())
      .collect()
  } else {
    let mut cols = Vec::with_capacity(ins.column_li.len());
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
      cols.push(name);
    }
    cols
  };
  let InsertSource::Values(val_rows) = &ins.source else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "anydb DML only supports INSERT ... VALUES",
    ));
  };
  let mut out_li = Vec::with_capacity(val_rows.len());
  for &row_id in parsed.arena.list_slice(*val_rows) {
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
    let mut row = Vec::with_capacity(elem_slice.len());
    for &expr_node in elem_slice {
      row.push(eval_scalar(parsed, ExprAstId(expr_node.0), param_li)?);
    }
    out_li.push(row);
  }
  Ok((col_li, out_li))
}

pub(super) fn extract_update_sets(
  parsed: &Parsed<'_>,
  upd: &UpdateStmt<'_>,
  param_li: &[OwnedDatum],
) -> PgResult<Vec<(String, ScalarVal)>> {
  let mut out = Vec::with_capacity(upd.set_li.len());
  for &id in parsed.arena.list_slice(upd.set_li) {
    let Node::Assign(assign) = parsed.arena.node(id) else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid SET assignment",
      ));
    };
    let col = col_ref_name(parsed, assign.target)?;
    let val = eval_scalar(parsed, assign.value, param_li)?;
    out.push((col, val));
  }
  Ok(out)
}

pub(super) fn extract_where_eq(
  parsed: &Parsed<'_>,
  where_opt: Option<ExprAstId>,
  param_li: &[OwnedDatum],
) -> PgResult<Vec<(String, ScalarVal)>> {
  let mut out = Vec::new();
  if let Some(expr_id) = where_opt {
    collect_where_conjunct(parsed, expr_id, param_li, &mut out)?;
  }
  Ok(out)
}

fn collect_where_conjunct(
  parsed: &Parsed<'_>,
  expr_id: ExprAstId,
  param_li: &[OwnedDatum],
  out: &mut Vec<(String, ScalarVal)>,
) -> PgResult<()> {
  match parsed.expr(expr_id) {
    Expr::Binary {
      op, left, right, ..
    } if op.eq_ignore_ascii_case("AND") => {
      collect_where_conjunct(parsed, *left, param_li, out)?;
      collect_where_conjunct(parsed, *right, param_li, out)?;
      Ok(())
    }
    Expr::Binary {
      op, left, right, ..
    } if op.as_str() == "=" => {
      if let Ok(col) = col_ref_name(parsed, *left) {
        out.push((col, eval_scalar(parsed, *right, param_li)?));
        Ok(())
      } else if let Ok(col) = col_ref_name(parsed, *right) {
        out.push((col, eval_scalar(parsed, *left, param_li)?));
        Ok(())
      } else {
        Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "WHERE condition in anydb DML must compare a column with a literal/parameter",
        ))
      }
    }
    _ => Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "anydb DML WHERE only supports equality conjuncts (`col = val AND ...`)",
    )),
  }
}

pub(super) fn find_col<'a>(pairs: &'a [(String, ScalarVal)], key: &str) -> Option<&'a ScalarVal> {
  pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}

pub(super) fn require_col<'a>(
  pairs: &'a [(String, ScalarVal)],
  key: &str,
) -> PgResult<&'a ScalarVal> {
  find_col(pairs, key).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("missing required column `{key}`"),
    )
  })
}

pub(super) fn project_returning(
  parsed: &Parsed<'_>,
  spec: &RelationSpec,
  returning_li: NodeList,
  row_li: Vec<Vec<OwnedDatum>>,
) -> PgResult<ReturningRows> {
  if returning_li.is_empty() {
    return Ok((Vec::new(), Vec::new(), Vec::new()));
  }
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
