//! `TABLESAMPLE` validation and lowering for `FROM` relations.

use anydb_base::{
  OwnedDatum, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_UNDEFINED_OBJECT, SqlDiag, SqlType,
};
use anydb_expr::{CastContext, EvalCtx, ExprId, ExprNode};
use anydb_pg_parser::{AstArena, ExprAstId, Ident, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{BoundValue, Slot, TableSampleMethod, TableSamplePlan},
};

use super::{
  super::{ResolvedRelation, name_text},
  Binder, FromOut,
};

impl<C: CatalogView> Binder<'_, C> {
  /// Binds a `TABLESAMPLE`-decorated relation and attaches the sampling plan
  /// to its base-table scan node.
  pub(super) fn bind_sampled_relation(
    &mut self,
    arena: &AstArena<'_>,
    name_li: NodeList,
    method: &Ident<'_>,
    arg_li: NodeList,
    repeatable: Option<ExprAstId>,
  ) -> Result<FromOut> {
    let part_li = name_text(arena, name_li);
    if part_li.is_empty() {
      return Err(Error::UndefinedTable {
        name: String::new().into(),
      });
    }
    if part_li.len() == 1
      && let Some(name) = part_li.first().copied()
      && self.lookup_cte(name).is_some()
    {
      return Err(sample_scope_error());
    }
    let relation = self.resolve_relation(&part_li)?;
    let ResolvedRelation::Table(table) = self.relation_of(&relation)? else {
      return Err(sample_scope_error());
    };
    let out = self.scan_table(table)?;
    let plan = self.bind_table_sample(arena, method, arg_li, repeatable)?;
    self.plan.push_sample(out.plan, plan);
    Ok(out)
  }

  /// Validates a `TABLESAMPLE` clause and lowers it to a plan side entry.
  fn bind_table_sample(
    &mut self,
    arena: &AstArena<'_>,
    method: &Ident<'_>,
    arg_li: NodeList,
    repeatable: Option<ExprAstId>,
  ) -> Result<TableSamplePlan> {
    let raw = method.as_str();
    let name = if method.quoted {
      raw.to_owned()
    } else {
      raw.to_ascii_lowercase()
    };
    let (kind, arg_cnt) = match name.as_str() {
      "bernoulli" => (TableSampleMethod::Bernoulli, 1_usize),
      "system" => (TableSampleMethod::System, 1_usize),
      "regions" => (TableSampleMethod::Regions, 0_usize),
      _ => {
        return Err(sample_diag(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("tablesample method {name} does not exist"),
        ));
      }
    };
    let args = arena.list_slice(arg_li);
    if args.len() != arg_cnt {
      let noun = if arg_cnt == 1 {
        "argument"
      } else {
        "arguments"
      };
      return Err(sample_diag(
        "2202H",
        format!(
          "tablesample method {name} requires {arg_cnt} {noun}, not {}",
          args.len()
        ),
      ));
    }
    let rate = match kind {
      TableSampleMethod::Regions => None,
      TableSampleMethod::Bernoulli | TableSampleMethod::System => {
        let Some(&arg_node) = args.first() else {
          return Err(sample_diag(
            "2202H",
            "missing TABLESAMPLE argument".to_owned(),
          ));
        };
        let expr = self.bind_expr(arena, ExprAstId(arg_node.0))?;
        let expr = self.cast_expr(expr, SqlType::Float8, CastContext::Assignment)?;
        self.validate_sample_value(expr, true, "2202H", "TABLESAMPLE parameter cannot be null")?;
        Some(expr)
      }
    };
    let repeatable = match repeatable {
      Some(expr) => {
        let expr = self.bind_expr(arena, expr)?;
        let expr = self.cast_expr(expr, SqlType::Float8, CastContext::Assignment)?;
        self.validate_sample_value(
          expr,
          false,
          "2202G",
          "TABLESAMPLE REPEATABLE parameter cannot be null",
        )?;
        Some(expr)
      }
      None => None,
    };
    Ok(TableSamplePlan {
      method: kind,
      rate,
      repeatable,
    })
  }

  /// Rejects unsupported references and validates a constant sampling value.
  fn validate_sample_value(
    &self,
    expr: ExprId,
    percent: bool,
    null_sqlstate: &'static str,
    null_message: &'static str,
  ) -> Result<()> {
    if !self.sample_expr_supported(expr) {
      return Err(sample_diag(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        String::from("TABLESAMPLE parameter must be a constant expression"),
      ));
    }
    let Some(value) = self.eval_sample_const(expr) else {
      return Ok(());
    };
    if value.is_null() {
      return Err(sample_diag(null_sqlstate, null_message.to_owned()));
    }
    if percent {
      let Some(rate) = sample_f64(&value) else {
        return Err(sample_diag(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          String::from("sample percentage must be between 0 and 100"),
        ));
      };
      if rate.is_nan() || !(0.0..=100.0).contains(&rate) {
        return Err(sample_diag(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          String::from("sample percentage must be between 0 and 100"),
        ));
      }
    }
    Ok(())
  }

  /// Whether a sampling expression only reads literals or query parameters.
  fn sample_expr_supported(&self, root: ExprId) -> bool {
    let ir = self.plan.expr_ir();
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
      let Some(node) = ir.node(id) else {
        return false;
      };
      match node {
        ExprNode::Column(_) | ExprNode::FuncCall { .. } | ExprNode::SqlUdf(_) => return false,
        ExprNode::Param(slot) => match self.plan.slot_li.get(*slot as usize) {
          Some(Slot::Literal(_) | Slot::Param(_)) => {}
          _ => return false,
        },
        ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
          stack.push(*arg)
        }
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::IsDistinct { left, right, .. }
        | ExprNode::NullIf(left, right) => {
          stack.push(*left);
          stack.push(*right);
        }
        ExprNode::Case { when_li, default } => {
          stack.push(*default);
          if let Some(slice) = ir.arg_slice(when_li.clone()) {
            stack.extend_from_slice(slice);
          }
        }
        ExprNode::Coalesce(range) => {
          if let Some(slice) = ir.arg_slice(range.clone()) {
            stack.extend_from_slice(slice);
          }
        }
        ExprNode::Null
        | ExprNode::Bool(_)
        | ExprNode::Int1(_)
        | ExprNode::Uint1(_)
        | ExprNode::Int2(_)
        | ExprNode::Uint2(_)
        | ExprNode::Int4(_)
        | ExprNode::Uint4(_)
        | ExprNode::Int8(_)
        | ExprNode::Uint8(_)
        | ExprNode::Int128(_)
        | ExprNode::Uint128(_)
        | ExprNode::Float4(_)
        | ExprNode::Float8(_)
        | ExprNode::Text(_)
        | ExprNode::Bytea(_)
        | ExprNode::Uuid(_) => {}
      }
    }
    true
  }

  /// Evaluates a sampling expression that only reads literals.
  fn eval_sample_const(&self, root: ExprId) -> Option<anydb_base::OwnedDatum> {
    let ir = self.plan.expr_ir();
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
      match ir.node(id)? {
        ExprNode::Param(slot) => match self.plan.slot_li.get(*slot as usize)? {
          Slot::Literal(_) => {}
          _ => return None,
        },
        ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
          stack.push(*arg)
        }
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::IsDistinct { left, right, .. }
        | ExprNode::NullIf(left, right) => {
          stack.push(*left);
          stack.push(*right);
        }
        ExprNode::Case { when_li, default } => {
          stack.push(*default);
          stack.extend_from_slice(ir.arg_slice(when_li.clone())?);
        }
        ExprNode::Coalesce(range) => {
          stack.extend_from_slice(ir.arg_slice(range.clone())?);
        }
        _ => {}
      }
    }
    let owned_li: Vec<anydb_base::OwnedDatum> = self
      .plan
      .slot_li
      .iter()
      .map(|slot| match slot {
        Slot::Literal(value) => match value {
          BoundValue::Text(text) => OwnedDatum::Text(text.clone().into()),
          BoundValue::Bytea(raw) => OwnedDatum::Bytea(raw.clone().into()),
          BoundValue::Numeric(text) => text
            .parse::<anydb_base::SqlDecimal>()
            .map_or(OwnedDatum::Null, OwnedDatum::Numeric),
          BoundValue::Date(day) => OwnedDatum::Date(*day),
          BoundValue::Timestamp(micro) => {
            OwnedDatum::timestamp_micros(*micro).unwrap_or(OwnedDatum::Null)
          }
          BoundValue::Interval(interval) => OwnedDatum::Interval(*interval),
        },
        _ => OwnedDatum::Null,
      })
      .collect();
    let datum_li: Vec<anydb_base::Datum<'_>> = owned_li.iter().map(|v| v.as_datum()).collect();
    let ctx = EvalCtx::new(&[], &datum_li);
    anydb_expr::eval_row(&ir, root, &ctx)
      .ok()
      .map(OwnedDatum::from)
  }
}

/// Error for a `TABLESAMPLE` clause on a non-table FROM source.
pub(super) fn sample_scope_error() -> Error {
  sample_diag(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    String::from("TABLESAMPLE clause can only be applied to tables and materialized views"),
  )
}

/// Builds a PostgreSQL diagnostic carried through the binder error channel.
fn sample_diag(sqlstate: &'static str, message: String) -> Error {
  Error::Parse(Box::new(SqlDiag::new(sqlstate, message)))
}

/// Converts one evaluated sampling value into `f64`.
fn sample_f64(value: &anydb_base::OwnedDatum) -> Option<f64> {
  match value {
    OwnedDatum::Float8(value) => Some(*value),
    OwnedDatum::Float4(value) => Some(f64::from(*value)),
    OwnedDatum::Int1(value) => Some(f64::from(*value)),
    OwnedDatum::Int2(value) => Some(f64::from(*value)),
    OwnedDatum::Int4(value) => Some(f64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value as f64),
    OwnedDatum::Uint1(value) => Some(f64::from(*value)),
    OwnedDatum::Uint2(value) => Some(f64::from(*value)),
    OwnedDatum::Uint4(value) => Some(f64::from(*value)),
    OwnedDatum::Uint8(value) => Some(*value as f64),
    OwnedDatum::Numeric(value) => value.to_f64_lossy(),
    _ => None,
  }
}
