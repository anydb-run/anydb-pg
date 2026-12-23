//! Operator, arithmetic and comparison binding.

use anydb_base::SqlType;
use anydb_spi_plugin::PluginOpDef;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, Literal, NumKind, UnaryOp as AstUnaryOp};
use anydb_plan::{
  Error, Result, catalog::CatalogView, common_type, ir::ExprTy, shared::emit_bpchar_text,
};

use super::{Binder, OPERATOR_MAP};
use crate::binder::to_base_ty;

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn finish_unary(
    &mut self,
    arena: &AstArena<'_>,
    op: &AstUnaryOp<'_>,
    expr: ExprAstId,
    arg: ExprId,
  ) -> Result<ExprId> {
    match op {
      AstUnaryOp::Plus => Ok(arg),
      AstUnaryOp::Minus => {
        if let Expr::Literal {
          lit: Literal::Number { text, kind },
          ..
        } = arena.expr(expr)
          && *kind != NumKind::Float
          && let Some(folded) = self.try_bind_negated_large_int(text)?
        {
          return Ok(folded);
        }
        let ty = self.ty_of(arg);
        if ty.sql_type != SqlType::Unknown
          && ty.sql_type != SqlType::Interval
          && !ty.sql_type.is_numeric()
        {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: ty.sql_type.name(),
              to: SqlType::Numeric.name(),
            },
          )));
        }
        self.make_expr(
          ExprNode::Unary {
            op: UnaryOp::Neg,
            arg,
          },
          ty,
        )
      }
      AstUnaryOp::Not => {
        let arg = self.coerce_bool(arg)?;
        let ty = self.ty_of(arg);
        self.make_expr(
          ExprNode::Not(arg),
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: ty.nullable,
          },
        )
      }
      AstUnaryOp::BitNot => {
        let ty = self.ty_of(arg);
        if ty.sql_type != SqlType::Unknown && !ty.sql_type.is_integer() {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: ty.sql_type.name(),
              to: SqlType::Int8.name(),
            },
          )));
        }
        self.make_expr(
          ExprNode::Unary {
            op: UnaryOp::BitNot,
            arg,
          },
          ty,
        )
      }
      AstUnaryOp::Other(sym) => {
        let arg_ty = self.ty_of(arg);
        if let Some(op_def) = self.catalog.plugin_op(sym, None, arg_ty.sql_type) {
          let start = self.plan.expr_arg_li.len();
          self.plan.expr_arg_li.push(arg);
          let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
          let node = self.make_expr(
            ExprNode::FuncCall {
              id: FuncId::ExtFunc,
              arg_li,
            },
            ExprTy {
              sql_type: to_base_ty(op_def.ret_ty),
              nullable: arg_ty.nullable,
            },
          )?;
          self.canonicalize(node, &op_def.func_name)?;
          return Ok(node);
        }
        Err(Error::Unsupported("prefix operator"))
      }
    }
  }

  pub(super) fn try_bind_row_binary(
    &mut self,
    arena: &AstArena<'_>,
    lower: &str,
    left: ExprAstId,
    right: ExprAstId,
  ) -> Result<Option<ExprId>> {
    if matches!(arena.expr(left), Expr::Row { .. }) || matches!(arena.expr(right), Expr::Row { .. })
    {
      match lower {
        "=" | "<>" | "!=" => {
          return self
            .bind_row_cmp(arena, left, right, lower != "=")
            .map(Some);
        }
        "<" | "<=" | ">" | ">=" => {
          let ord = match lower {
            "<" => BinaryOp::Lt,
            "<=" => BinaryOp::Le,
            ">" => BinaryOp::Gt,
            _ => BinaryOp::Ge,
          };
          return self.bind_row_ord_cmp(arena, left, right, ord).map(Some);
        }
        _ => {}
      }
    }
    Ok(None)
  }

  pub(super) fn finish_binary(
    &mut self,
    lower: &str,
    left: ExprId,
    right: ExprId,
  ) -> Result<ExprId> {
    let left_sql_ty = self.ty_of(left).sql_type;
    let right_sql_ty = self.ty_of(right).sql_type;
    if let Some(spec) = OPERATOR_MAP.get(lower) {
      let prefers_vector = left_sql_ty == SqlType::Vector || right_sql_ty == SqlType::Vector;
      if !prefers_vector
        && let Some(op_def) = self
          .catalog
          .plugin_op(lower, Some(left_sql_ty), right_sql_ty)
      {
        return self.emit_plugin_binary_op(left, right, op_def);
      }
      let left = self.cast_expr(left, SqlType::Vector, CastContext::Implicit)?;
      let right = self.cast_expr(right, SqlType::Vector, CastContext::Implicit)?;
      let left_ty = self.ty_of(left);
      let right_ty = self.ty_of(right);
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(left);
      self.plan.expr_arg_li.push(right);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      let node = self.make_expr(
        ExprNode::FuncCall {
          id: spec.func,
          arg_li,
        },
        ExprTy {
          sql_type: spec.result,
          nullable: left_ty.nullable || right_ty.nullable,
        },
      )?;
      self.canonicalize(node, &format!("pg_catalog.{}", spec.func.sql_name()))?;
      return Ok(node);
    }
    match lower {
      "->" | "->>" if is_json(left_sql_ty) => self.bind_json_get(lower, left, right, left_sql_ty),
      "#>" | "#>>" if is_json(left_sql_ty) => {
        let path = self.cast_expr(right, SqlType::TextArray, CastContext::Assignment)?;
        let nullable = self.ty_of(left).nullable || self.ty_of(path).nullable;
        let result = if lower == "#>>" {
          SqlType::Text
        } else if left_sql_ty == SqlType::Json {
          SqlType::Json
        } else {
          SqlType::Jsonb
        };
        let func = if lower == "#>>" {
          FuncId::JsonbPathGetText
        } else {
          FuncId::JsonbPathGet
        };
        self.emit_json_func(func, left, path, result, nullable)
      }
      "@>" | "<@" if is_json(left_sql_ty) || is_json(right_sql_ty) => {
        let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Jsonb, CastContext::Assignment)?;
        let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
        let (left, right) = if lower == "<@" {
          (right, left)
        } else {
          (left, right)
        };
        self.emit_json_func(FuncId::JsonbContains, left, right, SqlType::Bool, nullable)
      }
      "@>" | "<@" | "&&" if left_sql_ty.is_array() || right_sql_ty.is_array() => {
        self.bind_array_binary(lower, left, right, left_sql_ty, right_sql_ty)
      }
      "||" if left_sql_ty.is_array() || right_sql_ty.is_array() => {
        self.bind_array_concat(left, right, left_sql_ty, right_sql_ty)
      }
      "?&" | "?|" if left_sql_ty == SqlType::Jsonb => {
        let keys = self.cast_expr(right, SqlType::TextArray, CastContext::Assignment)?;
        let nullable = self.ty_of(left).nullable || self.ty_of(keys).nullable;
        let func = if lower == "?&" {
          FuncId::JsonbExistsAll
        } else {
          FuncId::JsonbExistsAny
        };
        self.emit_json_func(func, left, keys, SqlType::Bool, nullable)
      }
      "#-" if left_sql_ty == SqlType::Jsonb => {
        let path = self.cast_expr(right, SqlType::TextArray, CastContext::Assignment)?;
        let nullable = self.ty_of(left).nullable || self.ty_of(path).nullable;
        self.emit_json_func(
          FuncId::JsonbDeletePath,
          left,
          path,
          SqlType::Jsonb,
          nullable,
        )
      }
      "-" if left_sql_ty == SqlType::Jsonb => {
        let (func, right) = match right_sql_ty {
          SqlType::Int1
          | SqlType::Int2
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Int128
          | SqlType::Uint1
          | SqlType::Uint2
          | SqlType::Uint4
          | SqlType::Uint8
          | SqlType::Uint128 => (
            FuncId::JsonbDeleteIndex,
            self.cast_expr(right, SqlType::Int4, CastContext::Implicit)?,
          ),
          ty if ty.is_array() => (
            FuncId::JsonbDeleteKeys,
            self.cast_expr(right, SqlType::TextArray, CastContext::Assignment)?,
          ),
          _ => (
            FuncId::JsonbDelete,
            self.cast_expr(right, SqlType::Text, CastContext::Assignment)?,
          ),
        };
        let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
        self.emit_json_func(func, left, right, SqlType::Jsonb, nullable)
      }
      "and" | "or" => {
        let left = self.coerce_bool(left)?;
        let right = self.coerce_bool(right)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let node = if lower == "and" {
          ExprNode::And(left, right)
        } else {
          ExprNode::Or(left, right)
        };
        self.make_expr(
          node,
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )
      }
      "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=" => {
        // Two unconstrained parameters keep `unknown` here instead of locking
        // both to `text`: a later clause such as `id = $1` can still resolve
        // the type, and any parameter left unresolved falls back to `text` at
        // the end of statement binding.
        let is_param_pair = self.param_of(left).is_some() && self.param_of(right).is_some();
        let fallback = if is_param_pair {
          None
        } else {
          Some(SqlType::Text)
        };
        let (left, right, _) = self.unify_pair(left, right, CastContext::Implicit, fallback)?;
        let left = emit_bpchar_text(self, left)?;
        let right = emit_bpchar_text(self, right)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = match lower {
          "=" => BinaryOp::Eq,
          "<>" | "!=" => BinaryOp::Ne,
          "<" => BinaryOp::Lt,
          "<=" => BinaryOp::Le,
          ">" => BinaryOp::Gt,
          _ => BinaryOp::Ge,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "*" | "/" if left_sql_ty == SqlType::Interval || right_sql_ty == SqlType::Interval => {
        let valid = match lower {
          "*" => left_sql_ty == SqlType::Interval || right_sql_ty == SqlType::Interval,
          _ => {
            left_sql_ty == SqlType::Interval
              && (right_sql_ty.is_numeric() || right_sql_ty == SqlType::Unknown)
          }
        };
        let other_ok = if left_sql_ty == SqlType::Interval {
          right_sql_ty.is_numeric() || right_sql_ty == SqlType::Unknown
        } else {
          left_sql_ty.is_numeric() || left_sql_ty == SqlType::Unknown
        };
        if !valid || !other_ok {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: if left_sql_ty == SqlType::Interval {
                right_sql_ty.name()
              } else {
                left_sql_ty.name()
              },
              to: SqlType::Numeric.name(),
            },
          )));
        }
        // An untyped operand (`'2'` or `$1`) has no runtime type yet; the
        // interval arithmetic kernel expects a float8 factor or divisor.
        let (left, right) = match (left_sql_ty, right_sql_ty) {
          (SqlType::Unknown, _) => (
            self.cast_expr(left, SqlType::Float8, CastContext::Implicit)?,
            right,
          ),
          (_, SqlType::Unknown) => (
            left,
            self.cast_expr(right, SqlType::Float8, CastContext::Implicit)?,
          ),
          _ => (left, right),
        };
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = if lower == "*" {
          BinaryOp::Mul
        } else {
          BinaryOp::Div
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Interval,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "%" if !left_sql_ty.is_numeric() && !right_sql_ty.is_numeric() => {
        if let Some(op_def) = self.catalog.plugin_op("%", Some(left_sql_ty), right_sql_ty) {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        Err(Error::Unsupported("modulo on non-numeric operands"))
      }
      "+" | "-" if let Some(result) = temporal_binary_type(lower, left_sql_ty, right_sql_ty) => {
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = if lower == "+" {
          BinaryOp::Add
        } else {
          BinaryOp::Sub
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "+" | "-" | "*" | "/" | "%" => {
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Numeric))?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = match lower {
          "+" => BinaryOp::Add,
          "-" => BinaryOp::Sub,
          "*" => BinaryOp::Mul,
          "/" => BinaryOp::Div,
          _ => BinaryOp::Mod,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "&" | "|" | "#" => {
        // Bit strings only define integer bitwise operators, so their exact
        // width is interpreted as a base-2 integer (`B'101' & B'011'` is 1).
        let left = self.int_operand(left)?;
        let right = self.int_operand(right)?;
        if !self.ty_of(left).sql_type.is_integer() && self.ty_of(left).sql_type != SqlType::Unknown
        {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: self.ty_of(left).sql_type.name(),
              to: SqlType::Int8.name(),
            },
          )));
        }
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Int8))?;
        let op = match lower {
          "&" => BinaryOp::BitAnd,
          "|" => BinaryOp::BitOr,
          _ => BinaryOp::BitXor,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: true,
          },
        )
      }
      "<<" | ">>" => {
        let left = self.int_operand(left)?;
        let right = self.int_operand(right)?;
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Int8))?;
        let op = if lower == "<<" {
          BinaryOp::Shl
        } else {
          BinaryOp::Shr
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: true,
          },
        )
      }
      "^" => {
        let left = self.cast_expr(left, SqlType::Float8, CastContext::Implicit)?;
        let right = self.cast_expr(right, SqlType::Float8, CastContext::Implicit)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::Power,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Float8,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.power")?;
        Ok(node)
      }
      "||" => {
        if self.ty_of(left).sql_type == SqlType::Jsonb
          || self.ty_of(right).sql_type == SqlType::Jsonb
        {
          // `jsonb || jsonb` merges objects instead of concatenating text.
          let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
          let right = self.cast_expr(right, SqlType::Jsonb, CastContext::Assignment)?;
          let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
          let start = self.plan.expr_arg_li.len();
          self.plan.expr_arg_li.push(left);
          self.plan.expr_arg_li.push(right);
          let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
          let node = self.make_expr(
            ExprNode::FuncCall {
              id: FuncId::JsonbConcat,
              arg_li,
            },
            ExprTy {
              sql_type: SqlType::Jsonb,
              nullable,
            },
          )?;
          self.canonicalize(node, "pg_catalog.jsonb_concat")?;
          return Ok(node);
        }
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        self.make_expr(
          ExprNode::Binary {
            op: BinaryOp::Concat,
            left,
            right,
          },
          ExprTy {
            sql_type: SqlType::Text,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "@@" => {
        // PostgreSQL's text-search match; the kernel takes two text operands.
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::TsvectorMatch,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.tsvector_match")?;
        Ok(node)
      }
      "~" | "~*" | "!~" | "!~*" => {
        let negated = lower.starts_with('!');
        let insensitive = lower.ends_with('*');
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let op = if insensitive {
          BinaryOp::RegexMatchInsensitive
        } else {
          BinaryOp::RegexMatch
        };
        let node = self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.regex_match")?;
        self.negate_if(negated, node, nullable)
      }
      "~~" | "~~*" | "!~~" | "!~~*" => {
        let negated = lower.starts_with('!');
        let insensitive = lower.ends_with('*');
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let op = if insensitive {
          BinaryOp::LikeInsensitive
        } else {
          BinaryOp::Like
        };
        let node = self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.like")?;
        self.negate_if(negated, node, nullable)
      }
      "?" => {
        // Extensions may declare their own `?` (for example `hstore`); their
        // operator definition wins over the built-in JSONB one.
        if let Some(op_def) = self.catalog.plugin_op("?", Some(left_sql_ty), right_sql_ty) {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        // PostgreSQL's JSONB key-existence operator; plain `json` has no
        // counterpart and must not be silently retyped into jsonb.
        if left_sql_ty == SqlType::Json {
          return Err(Error::Unsupported("operator does not exist: json ? text"));
        }
        let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::JsonbExists,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.jsonb_exists")?;
        Ok(node)
      }
      _ => {
        if let Some(op_def) = self
          .catalog
          .plugin_op(lower, Some(left_sql_ty), right_sql_ty)
        {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        Err(Error::Unsupported("binary operator"))
      }
    }
  }

  pub(super) fn emit_plugin_binary_op(
    &mut self,
    left: ExprId,
    right: ExprId,
    op_def: PluginOpDef,
  ) -> Result<ExprId> {
    let left = match op_def.left_ty.map(to_base_ty) {
      Some(ty)
        if !matches!(
          ty,
          SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
        ) =>
      {
        self.cast_expr(left, ty, CastContext::Implicit)?
      }
      _ => left,
    };
    let right_ty = to_base_ty(op_def.right_ty);
    let right = if !matches!(
      right_ty,
      SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
    ) {
      self.cast_expr(right, right_ty, CastContext::Implicit)?
    } else {
      right
    };
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: to_base_ty(op_def.ret_ty),
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )?;
    self.canonicalize(node, &op_def.func_name)?;
    Ok(node)
  }

  /// Emits one JSON builtin call whose result type depends on the operator.
  fn emit_json_func(
    &mut self,
    id: FuncId,
    left: ExprId,
    right: ExprId,
    result: SqlType,
    nullable: bool,
  ) -> Result<ExprId> {
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id, arg_li },
      ExprTy {
        sql_type: result,
        nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", id.sql_name()))?;
    Ok(node)
  }

  /// Binds `->` and `->>` for both `json` and `jsonb` operands.
  fn bind_json_get(
    &mut self,
    op: &str,
    left: ExprId,
    right: ExprId,
    left_ty: SqlType,
  ) -> Result<ExprId> {
    // Array subscripts arrive as integers; the evaluator navigates a text key
    // by parsing it, which also supports negative indexes.
    let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
    let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
    let (func, result) = if op == "->>" {
      (FuncId::JsonbGetText, SqlType::Text)
    } else if left_ty == SqlType::Json {
      (FuncId::JsonbGet, SqlType::Json)
    } else {
      (FuncId::JsonbGet, SqlType::Jsonb)
    };
    self.emit_json_func(func, left, right, result, nullable)
  }

  /// Binds the array containment, overlap and concatenation operators.
  pub(super) fn bind_array_binary(
    &mut self,
    op: &str,
    left: ExprId,
    right: ExprId,
    left_ty: SqlType,
    right_ty: SqlType,
  ) -> Result<ExprId> {
    let common = if left_ty.is_array() && right_ty.is_array() {
      common_type(left_ty, right_ty)?
    } else if left_ty.is_array() {
      left_ty
    } else if right_ty.is_array() {
      right_ty
    } else {
      return Err(Error::Unsupported("array operator"));
    };
    let left = self.cast_expr(left, common, CastContext::Implicit)?;
    let right = self.cast_expr(right, common, CastContext::Implicit)?;
    let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
    let (func, result) = match op {
      "@>" => (FuncId::ArrayContains, SqlType::Bool),
      "<@" => (FuncId::ArrayContained, SqlType::Bool),
      "&&" => (FuncId::ArrayOverlap, SqlType::Bool),
      _ => (FuncId::ArrayConcat, common),
    };
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: result,
        nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
    Ok(node)
  }
}

/// Whether a type stores a JSON document.
fn is_json(ty: SqlType) -> bool {
  matches!(ty, SqlType::Json | SqlType::Jsonb)
}

/// Resolves the result type of PostgreSQL calendar arithmetic.
///
/// Only `+` and `-` reach here; unsupported pairs fall through to the numeric
/// coercion path so the usual type error is reported.
pub(super) fn temporal_binary_type(op: &str, left: SqlType, right: SqlType) -> Option<SqlType> {
  let add = op == "+";
  let sub = op == "-";
  match (left, right) {
    (SqlType::Date, SqlType::Date) if sub => Some(SqlType::Int4),
    (SqlType::Time, SqlType::Time) if sub => Some(SqlType::Interval),
    (SqlType::Date, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::Date) if sub => Some(SqlType::Interval),
    (SqlType::Date, other) if other.is_integer() => Some(SqlType::Date),
    (other, SqlType::Date) if add && other.is_integer() => Some(SqlType::Date),
    (SqlType::Date, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Date) if add => Some(SqlType::Timestamp),
    (SqlType::Timestamp, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::TimestampTz, SqlType::TimestampTz) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Timestamp) if add => Some(SqlType::Timestamp),
    (SqlType::TimestampTz, SqlType::Interval) => Some(SqlType::TimestampTz),
    (SqlType::Interval, SqlType::TimestampTz) if add => Some(SqlType::TimestampTz),
    (SqlType::Time, SqlType::Interval) => Some(SqlType::Time),
    (SqlType::Interval, SqlType::Time) if add => Some(SqlType::Time),
    (SqlType::Interval, SqlType::Interval) => Some(SqlType::Interval),
    _ => None,
  }
}
