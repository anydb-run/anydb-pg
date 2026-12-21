//! Partition clause and bound conversion from the parser AST.

use anydb_partition::{FloatKey, ValueKind};
use anydb_pg_parser::{
  Expr, ExprAstId, Literal, Node, NodeList, PartitionBound, PartitionBy, UnaryOp,
};

use super::prelude::*;
use crate::tier2::parse_decimal_key;

/// Structured `PARTITION BY` declaration consumed by partition registration.
pub(super) struct PartitionBySpec {
  /// Partition strategy (`RANGE`, `LIST` or `HASH`).
  pub strategy: String,
  /// Key column names; only plain column references are modelled.
  pub key_name_li: Vec<String>,
  /// Optional `PARTITIONS n` count.
  pub modulus: Option<u32>,
}

/// Converts a parsed `PARTITION BY` clause into its engine representation.
///
/// Expression keys are rejected instead of silently degrading the table into
/// an unpartitioned one.
pub(super) fn partition_by_spec(
  arena: &AstArena<'_>,
  part: &PartitionBy,
) -> PgResult<PartitionBySpec> {
  let strategy = match arena
    .list_slice(part.strategy)
    .first()
    .map(|&id| arena.node(id))
  {
    Some(Node::Ident(ident)) => ident.name.as_str().to_ascii_uppercase(),
    _ => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "partition key strategy is not supported",
      ));
    }
  };
  if !matches!(strategy.as_str(), "RANGE" | "LIST" | "HASH") {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("partition strategy \"{strategy}\" is not supported"),
    ));
  }
  let mut key_name_li = Vec::with_capacity(part.key_li.len());
  for &node_id in arena.list_slice(part.key_li) {
    let Expr::ColumnRef { field_li, .. } = arena.expr(ExprAstId(node_id.0)) else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "partition key expressions are not supported",
      ));
    };
    let [ident_id] = arena.list_slice(*field_li) else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "partition key expressions are not supported",
      ));
    };
    let Node::Ident(ident) = arena.node(*ident_id) else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "partition key expressions are not supported",
      ));
    };
    key_name_li.push(ident.name.as_str().to_owned());
  }
  if key_name_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "partition key list is empty",
    ));
  }
  let modulus = part.modulus.and_then(|expr| expr_u32(arena, expr));
  Ok(PartitionBySpec {
    strategy,
    key_name_li,
    modulus,
  })
}

/// Converts one parsed partition bound into a typed [`PartBound`].
pub(super) fn part_bound_from_ast(
  arena: &AstArena<'_>,
  bound: &PartitionBound,
  key_kind_li: &[ValueKind],
) -> PgResult<PartBound> {
  match bound {
    PartitionBound::Default => Ok(PartBound::Default),
    PartitionBound::List { value_li } => {
      let mut tuple_li = Vec::new();
      for &node_id in arena.list_slice(*value_li) {
        let expr = ExprAstId(node_id.0);
        if let Expr::Row { element_li, .. } = arena.expr(expr) {
          let mut tuple = Vec::new();
          for (idx, &item_id) in arena.list_slice(*element_li).iter().enumerate() {
            tuple.push(part_value_from_expr(
              arena,
              ExprAstId(item_id.0),
              key_kind_li.get(idx).copied(),
            )?);
          }
          tuple_li.push(tuple);
        } else {
          tuple_li.push(vec![part_value_from_expr(
            arena,
            expr,
            key_kind_li.first().copied(),
          )?]);
        }
      }
      Ok(PartBound::List { value_li: tuple_li })
    }
    PartitionBound::Range { lower_li, upper_li } => {
      let lower = bound_value_li(arena, *lower_li, key_kind_li)?;
      let upper = bound_value_li(arena, *upper_li, key_kind_li)?;
      Ok(PartBound::Range { lower, upper })
    }
    PartitionBound::Hash { modulus, remainder } => {
      let modulus = modulus
        .and_then(|expr| expr_u32(arena, expr))
        .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid MODULUS"))?;
      let remainder = remainder
        .and_then(|expr| expr_u32(arena, expr))
        .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid REMAINDER"))?;
      Ok(PartBound::Hash { modulus, remainder })
    }
  }
}

fn bound_value_li(
  arena: &AstArena<'_>,
  list: NodeList,
  key_kind_li: &[ValueKind],
) -> PgResult<Vec<BoundValue>> {
  let mut out = Vec::with_capacity(list.len());
  for (idx, &node_id) in arena.list_slice(list).iter().enumerate() {
    out.push(bound_value_from_expr(
      arena,
      ExprAstId(node_id.0),
      key_kind_li.get(idx).copied(),
    )?);
  }
  Ok(out)
}

fn expr_u32(arena: &AstArena<'_>, id: ExprAstId) -> Option<u32> {
  match arena.expr(id) {
    Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    } => text.parse::<u32>().ok(),
    _ => None,
  }
}

fn bound_value_from_expr(
  arena: &AstArena<'_>,
  id: ExprAstId,
  kind: Option<ValueKind>,
) -> PgResult<BoundValue> {
  if let Expr::ColumnRef { field_li, .. } = arena.expr(id)
    && let [ident_id] = arena.list_slice(*field_li)
    && let Node::Ident(ident) = arena.node(*ident_id)
    && !ident.quoted
  {
    if ident.as_str().eq_ignore_ascii_case("MINVALUE") {
      return Ok(BoundValue::Min);
    }
    if ident.as_str().eq_ignore_ascii_case("MAXVALUE") {
      return Ok(BoundValue::Max);
    }
  }
  Ok(BoundValue::Value(part_value_from_expr(arena, id, kind)?))
}

fn part_value_from_expr(
  arena: &AstArena<'_>,
  id: ExprAstId,
  kind: Option<ValueKind>,
) -> PgResult<PartValue> {
  match arena.expr(id) {
    Expr::Literal { lit, .. } => match lit {
      Literal::Null => part_value_from_token("NULL", false, kind),
      Literal::Bool(value) => {
        part_value_from_token(if *value { "TRUE" } else { "FALSE" }, false, kind)
      }
      Literal::String { value, .. } => part_value_from_token(value.as_str(), true, kind),
      Literal::Number { text, .. } => part_value_from_token(text, false, kind),
    },
    Expr::Unary { op, expr, .. } => {
      let sign = match op {
        UnaryOp::Minus => "-",
        UnaryOp::Plus => "",
        _ => {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "unsupported partition bound",
          ));
        }
      };
      let Expr::Literal {
        lit: Literal::Number { text, .. },
        ..
      } = arena.expr(*expr)
      else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "unsupported partition bound",
        ));
      };
      let signed = format!("{sign}{text}");
      part_value_from_token(&signed, false, kind)
    }
    Expr::ColumnRef { field_li, .. } => {
      let [ident_id] = arena.list_slice(*field_li) else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "unsupported partition bound",
        ));
      };
      let Node::Ident(ident) = arena.node(*ident_id) else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "unsupported partition bound",
        ));
      };
      if ident.quoted {
        let quoted = format!("\"{}\"", ident.name.as_str().replace('"', "\"\""));
        part_value_from_token(&quoted, false, kind)
      } else {
        part_value_from_token(ident.name.as_str(), false, kind)
      }
    }
    _ => Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "unsupported partition bound",
    )),
  }
}

fn part_value_from_token(tok: &str, quoted: bool, kind: Option<ValueKind>) -> PgResult<PartValue> {
  let t = tok.trim();
  if !quoted && t.eq_ignore_ascii_case("NULL") {
    return Ok(PartValue::Null);
  }
  match kind {
    Some(ValueKind::Bool) => {
      if t.eq_ignore_ascii_case("TRUE") || t.eq_ignore_ascii_case("T") {
        return Ok(PartValue::Bool(true));
      }
      if t.eq_ignore_ascii_case("FALSE") || t.eq_ignore_ascii_case("F") {
        return Ok(PartValue::Bool(false));
      }
      Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid boolean partition bound literal \"{t}\""),
      ))
    }
    Some(ValueKind::Int) => t.parse::<i64>().map(PartValue::Int).map_err(|_| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid integer partition bound literal \"{t}\""),
      )
    }),
    Some(ValueKind::Uint) => t.parse::<u64>().map(PartValue::Uint).map_err(|_| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid unsigned integer partition bound literal \"{t}\""),
      )
    }),
    Some(ValueKind::Float) => t
      .parse::<f64>()
      .map(|v| PartValue::Float(FloatKey::new(v)))
      .map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("invalid float partition bound literal \"{t}\""),
        )
      }),
    Some(ValueKind::Decimal) => parse_decimal_key(t).map(PartValue::Decimal).ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid decimal partition bound literal \"{t}\""),
      )
    }),
    Some(ValueKind::Text) => Ok(PartValue::Text(LocalHipStr::from(t))),
    Some(ValueKind::Bytes) => Ok(PartValue::Bytes(t.as_bytes().to_vec().into())),
    Some(ValueKind::Null) | None => {
      if quoted {
        return Ok(PartValue::Text(LocalHipStr::from(t)));
      }
      if t.eq_ignore_ascii_case("TRUE") {
        return Ok(PartValue::Bool(true));
      }
      if t.eq_ignore_ascii_case("FALSE") {
        return Ok(PartValue::Bool(false));
      }
      if let Ok(n) = t.parse::<i64>() {
        return Ok(PartValue::Int(n));
      }
      Ok(PartValue::Text(LocalHipStr::from(t.trim_matches('\''))))
    }
  }
}
