//! Calendar-function overload selection for `date_trunc` and `extract`.
//!
//! PostgreSQL distinguishes `timestamp` from `timestamptz` by overload, but
//! both values share one runtime datum. The binder therefore selects an
//! internal function variant that tells the evaluator whether to apply the
//! session time zone.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::ExprTy};

use super::super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Binds `date_trunc(field, value [, zone])`.
  pub(super) fn bind_date_trunc(&mut self, arg_id_li: Vec<ExprId>) -> Result<ExprId> {
    if !(2..=3).contains(&arg_id_li.len()) {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("date_trunc").into(),
          arg_li: String::new().into(),
        },
      )));
    }
    let mut iter = arg_id_li.into_iter();
    let field = iter
      .next()
      .ok_or_else(|| Error::Internal("date_trunc field vanished"))?;
    let field = self.cast_expr(field, SqlType::Text, CastContext::Assignment)?;
    let value = iter
      .next()
      .ok_or_else(|| Error::Internal("date_trunc value vanished"))?;
    let (func, ret, value, zone) = match iter.next() {
      Some(zone) => {
        let value = self.cast_expr(value, SqlType::TimestampTz, CastContext::Implicit)?;
        let zone = if self.ty_of(zone).sql_type == SqlType::Interval {
          zone
        } else {
          self.cast_expr(zone, SqlType::Text, CastContext::Assignment)?
        };
        (FuncId::DateTruncTz, SqlType::TimestampTz, value, Some(zone))
      }
      None => match self.ty_of(value).sql_type {
        SqlType::Interval => (FuncId::DateTruncInterval, SqlType::Interval, value, None),
        // `timestamptz` is the preferred datetime type, so a bare `date`
        // resolves to the zone-aware overload just like PostgreSQL. The cast
        // interprets the date as midnight in the session zone.
        SqlType::TimestampTz => (FuncId::DateTrunc, SqlType::TimestampTz, value, None),
        SqlType::Date => {
          let value = self.cast_expr(value, SqlType::TimestampTz, CastContext::Implicit)?;
          (FuncId::DateTrunc, SqlType::TimestampTz, value, None)
        }
        SqlType::Timestamp | SqlType::Unknown => {
          let value = self.cast_expr(value, SqlType::Timestamp, CastContext::Implicit)?;
          (FuncId::DateTruncTs, SqlType::Timestamp, value, None)
        }
        ty => {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: ty.name(),
              to: SqlType::TimestampTz.name(),
            },
          )));
        }
      },
    };
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(field);
    self.plan.expr_arg_li.push(value);
    if let Some(zone) = zone {
      self.plan.expr_arg_li.push(zone);
    }
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let nullable = self.ty_of(field).nullable || self.ty_of(value).nullable;
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.canonicalize(node, "pg_catalog.date_trunc")?;
    Ok(node)
  }

  /// Binds `extract(field FROM value)`.
  pub(super) fn bind_extract(&mut self, arg_id_li: Vec<ExprId>) -> Result<ExprId> {
    if arg_id_li.len() != 2 {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("extract").into(),
          arg_li: String::new().into(),
        },
      )));
    }
    let field = arg_id_li
      .first()
      .copied()
      .ok_or_else(|| Error::Internal("extract field vanished"))?;
    let field = self.cast_expr(field, SqlType::Text, CastContext::Assignment)?;
    let value = arg_id_li
      .get(1)
      .copied()
      .ok_or_else(|| Error::Internal("extract value vanished"))?;
    // A `timestamp without time zone` extracts its wall-clock fields, while a
    // `timestamptz` renders them in the session zone.
    let func = if self.ty_of(value).sql_type == SqlType::Timestamp {
      FuncId::ExtractTs
    } else {
      FuncId::Extract
    };
    let nullable = self.ty_of(value).nullable;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(field);
    self.plan.expr_arg_li.push(value);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: SqlType::Numeric,
        nullable,
      },
    )?;
    self.canonicalize(node, "pg_catalog.extract")?;
    Ok(node)
  }

  /// Binds `date_part(field, value)`, selecting the zone-sensitive runtime
  /// variant from the argument type.
  pub(super) fn bind_date_part(&mut self, arg_id_li: Vec<ExprId>) -> Result<ExprId> {
    if arg_id_li.len() != 2 {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("date_part").into(),
          arg_li: String::new().into(),
        },
      )));
    }
    let field = arg_id_li
      .first()
      .copied()
      .ok_or_else(|| Error::Internal("date_part field vanished"))?;
    let field = self.cast_expr(field, SqlType::Text, CastContext::Assignment)?;
    let value = arg_id_li
      .get(1)
      .copied()
      .ok_or_else(|| Error::Internal("date_part value vanished"))?;
    let func = if self.ty_of(value).sql_type == SqlType::Timestamp {
      FuncId::DatePartTs
    } else {
      FuncId::DatePart
    };
    let nullable = self.ty_of(value).nullable;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(field);
    self.plan.expr_arg_li.push(value);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: SqlType::Float8,
        nullable,
      },
    )?;
    self.canonicalize(node, "pg_catalog.date_part")?;
    Ok(node)
  }
}
