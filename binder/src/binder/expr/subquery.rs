//! Subquery, array and subscript binding.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_pg_parser::{
  AstArena, Distinct, Expr, ExprAstId, FromKind, Node, NodeList, SelectStmt, SetExpr, Stmt,
};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_type,
  ir::{BoundValue, ExprTy, ROW_CONSTRUCTOR_FUNC, Slot, SubqueryKind, SubqueryRef},
  shared::emit_scalar_subquery,
};

use super::Binder;
use crate::binder::{BoundColumn, RecordField, name_text};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn finish_at_time_zone(
    &mut self,
    raw_value: ExprId,
    zone: Option<ExprId>,
  ) -> Result<ExprId> {
    let value_ty = self.ty_of(raw_value);
    let (value, func_id, result_ty) = if value_ty.sql_type == SqlType::TimestampTz {
      (raw_value, FuncId::Timezone, SqlType::Timestamp)
    } else {
      let cast = self.cast_expr(raw_value, SqlType::Timestamp, CastContext::Implicit)?;
      (cast, FuncId::TimestampToTz, SqlType::TimestampTz)
    };
    let zone = match zone {
      Some(zone) => {
        // `AT TIME ZONE INTERVAL '+08:00'` carries the offset as an interval;
        // the evaluator accepts either spelling directly.
        if self.ty_of(zone).sql_type == SqlType::Interval {
          zone
        } else {
          self.cast_expr(zone, SqlType::Text, CastContext::Assignment)?
        }
      }
      None => {
        let tz = if self.ctx.time_zone.is_empty() {
          String::from("UTC")
        } else {
          self.ctx.time_zone.as_str().to_owned()
        };
        let slot = self.make_slot(Slot::Literal(BoundValue::Text(tz)))?;
        self.make_expr(
          ExprNode::Param(slot),
          ExprTy {
            sql_type: SqlType::Text,
            nullable: false,
          },
        )?
      }
    };
    let zone_nullable = self.ty_of(zone).nullable;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(zone);
    self.plan.expr_arg_li.push(value);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: func_id,
        arg_li,
      },
      ExprTy {
        sql_type: result_ty,
        nullable: value_ty.nullable || zone_nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", func_id.sql_name()))?;
    Ok(node)
  }

  /// Finishes array or JSONB subscripting, including slice form.
  pub(super) fn finish_subscript(
    &mut self,
    base: ExprId,
    lower: Option<ExprId>,
    upper: Option<ExprId>,
    is_slice: bool,
  ) -> Result<ExprId> {
    let base_ty = self.ty_of(base).sql_type;
    if is_slice {
      let lower = self.finish_optional_bound(lower)?;
      let upper = self.finish_optional_bound(upper)?;
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(base);
      self.plan.expr_arg_li.push(lower);
      self.plan.expr_arg_li.push(upper);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      return self.make_expr(
        ExprNode::FuncCall {
          id: FuncId::ArraySlice,
          arg_li,
        },
        ExprTy {
          // A slice of a concrete array keeps that array type.
          sql_type: if base_ty.is_array() {
            base_ty
          } else {
            SqlType::AnyArray
          },
          nullable: true,
        },
      );
    }
    let key = lower.ok_or(Error::Unsupported("empty subscript"))?;
    // Only `jsonb` supports subscripting; `json` keeps its textual form and
    // raises PostgreSQL's "cannot subscript type json" error.
    if base_ty == SqlType::Json {
      return Err(Error::Unsupported("cannot subscript type json"));
    }
    if base_ty == SqlType::Jsonb {
      let key = self.cast_expr(key, SqlType::Text, CastContext::Assignment)?;
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(base);
      self.plan.expr_arg_li.push(key);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      return self.make_expr(
        ExprNode::FuncCall {
          id: FuncId::JsonbGet,
          arg_li,
        },
        ExprTy {
          sql_type: SqlType::Jsonb,
          nullable: true,
        },
      );
    }
    let key = self.cast_expr(key, SqlType::Int4, CastContext::Assignment)?;
    // `int2vector` and `oidvector` are catalog vectors, not arrays: they keep a
    // zero lower bound and a fixed element width, and their packed text form
    // must not be read through the array accessor.
    let (func, ret) = match base_ty {
      SqlType::Int2Vector => (FuncId::Int2VectorGet, SqlType::Int2),
      SqlType::OidVector => (FuncId::OidVectorGet, SqlType::Oid),
      // Subscripting a concrete array yields its element type.
      _ => (
        FuncId::ArrayGet,
        base_ty.array_element().unwrap_or(SqlType::AnyElement),
      ),
    };
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(base);
    self.plan.expr_arg_li.push(key);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: ret,
        nullable: true,
      },
    )
  }

  fn finish_optional_bound(&mut self, bound: Option<ExprId>) -> Result<ExprId> {
    match bound {
      Some(value) => self.cast_expr(value, SqlType::Int4, CastContext::Assignment),
      None => self.make_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Int4,
          nullable: true,
        },
      ),
    }
  }

  /// Binds one whole-row relation reference into a composite value.
  pub(super) fn bind_row_value(&mut self, col_li: Vec<BoundColumn>) -> Result<ExprId> {
    let mut arg_id_li = Vec::with_capacity(col_li.len());
    let mut field_li = Vec::with_capacity(col_li.len());
    for col in col_li {
      arg_id_li.push(self.make_expr(
        ExprNode::Column(col.slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      )?);
      field_li.push(RecordField {
        name: col.name,
        sql_type: col.sql_type,
        nullable: col.nullable,
      });
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::Record,
        nullable: false,
      },
    )?;
    self.canonicalize(node, ROW_CONSTRUCTOR_FUNC)?;
    self.register_row_field(node, field_li)?;
    Ok(node)
  }

  pub(super) fn row_elem_expr_li(
    arena: &AstArena<'_>,
    element_li: NodeList,
  ) -> Result<Vec<ExprAstId>> {
    let slice = arena.list_slice(element_li);
    let mut out = Vec::with_capacity(slice.len());
    for &item_id in slice {
      let Node::Expr(_) = arena.node(item_id) else {
        return Err(Error::Unsupported("non-expression row field"));
      };
      out.push(ExprAstId(item_id.0));
    }
    Ok(out)
  }

  /// Finishes `ROW(...)` into one composite value.
  ///
  /// PostgreSQL assigns the anonymous `record` type to a row constructor whose
  /// fields keep their own types; the session host encodes the wire payload.
  pub(super) fn finish_row(&mut self, field_li: Vec<ExprId>) -> Result<ExprId> {
    let mut record_li = Vec::with_capacity(field_li.len());
    for &expr in &field_li {
      let ty = self.ty_of(expr);
      record_li.push(RecordField {
        name: format!("f{}", record_li.len().saturating_add(1)).into(),
        sql_type: ty.sql_type,
        nullable: ty.nullable,
      });
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(field_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::Record,
        nullable: false,
      },
    )?;
    self.canonicalize(node, ROW_CONSTRUCTOR_FUNC)?;
    self.register_row_field(node, record_li)?;
    Ok(node)
  }

  pub(super) fn array_elem_expr_li(arena: &AstArena<'_>, element_li: NodeList) -> Vec<ExprAstId> {
    arena
      .list_slice(element_li)
      .iter()
      .filter(|&&item_id| matches!(arena.node(item_id), Node::Expr(_)))
      .map(|&item_id| ExprAstId(item_id.0))
      .collect()
  }

  pub(super) fn finish_array_ctor(&mut self, mut elem_li: Vec<ExprId>) -> Result<ExprId> {
    let mut common = SqlType::Unknown;
    for &elem in &elem_li {
      let ty = self.ty_of(elem).sql_type;
      if ty != SqlType::Unknown {
        common = common_type(common, ty)?;
      }
    }
    // An all-untyped constructor such as `ARRAY['a', 'b']` takes PostgreSQL's
    // `text[]` fallback instead of the polymorphic `anyarray`.
    let elem_ty = if common == SqlType::Unknown {
      SqlType::Text
    } else {
      common
    };
    for elem in &mut elem_li {
      *elem = self.cast_expr(*elem, elem_ty, CastContext::Implicit)?;
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(elem_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ArrayMake,
        arg_li,
      },
      ExprTy {
        // A literal constructor reports the concrete array type of its common
        // element type, so `RowDescription` carries `int4[]` (1007) instead of
        // the polymorphic `anyarray` (2277).
        sql_type: elem_ty.array_of(),
        nullable: false,
      },
    )
  }

  /// Binds `ARRAY(SELECT ...)`, which collects the first output column.
  #[inline(never)]
  pub(super) fn bind_array_subquery(
    &mut self,
    arena: &AstArena<'_>,
    query: anydb_pg_parser::StmtId,
  ) -> Result<ExprId> {
    let out = self.bind_query_stmt(arena, query)?;
    if out.col_li.len() != 1 {
      return Err(Error::ColumnCount {
        expected: 1,
        found: out.col_li.len(),
      });
    }
    let elem_ty = out
      .col_li
      .first()
      .ok_or(Error::Internal("subquery output vanished"))?
      .sql_type;
    let slot = self.make_slot(Slot::Subquery(SubqueryRef {
      plan: out.plan,
      kind: SubqueryKind::Array,
      left_li: 0..0,
      elem_ty,
    }))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        // PostgreSQL returns an empty array rather than NULL for zero rows.
        sql_type: elem_ty.array_of(),
        nullable: false,
      },
    )
  }

  pub(super) fn quantified_code(op: &str) -> Result<i32> {
    match op.trim() {
      "=" => Ok(0),
      "<>" | "!=" => Ok(1),
      "<" => Ok(2),
      "<=" => Ok(3),
      ">" => Ok(4),
      ">=" => Ok(5),
      "~~" => Ok(6),
      "~~*" => Ok(7),
      "!~~" => Ok(8),
      "!~~*" => Ok(9),
      "~" => Ok(10),
      "~*" => Ok(11),
      "!~" => Ok(12),
      "!~*" => Ok(13),
      _ => Err(Error::Unsupported("quantified comparison")),
    }
  }

  pub(super) fn try_bind_row_quantified(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    op: &str,
    all: bool,
    array: ExprAstId,
  ) -> Result<Option<ExprId>> {
    // `NOT LIKE ANY` arrives as `!~~` / `!~~*`, so the evaluator negates
    // each element comparison instead of negating the whole quantifier.
    if !all && op.trim() == "=" && matches!(arena.expr(expr), Expr::Row { .. }) {
      // A cross product of two `UNNEST` arguments is exactly membership in
      // each array, so the tuple test lowers to two scalar `= ANY` tests.
      if let Some((arg0, arg1)) = Self::cross_product_unnest(arena, array)
        && let Some(elem_li) = Self::row_elem_li(arena, expr)
        && elem_li.len() == 2
      {
        let left0 = self.bind_expr(arena, elem_li[0])?;
        let left1 = self.bind_expr(arena, elem_li[1])?;
        let arr0 = self.bind_expr(arena, arg0)?;
        let arr1 = self.bind_expr(arena, arg1)?;
        let cmp0 = self.bind_any_eq_expr(left0, arr0)?;
        let cmp1 = self.bind_any_eq_expr(left1, arr1)?;
        return self.fold_bool_slice(&[cmp0, cmp1], false, true).map(Some);
      }
      return self.bind_row_quantified(arena, expr, array).map(Some);
    }
    Ok(None)
  }

  pub(super) fn finish_quantified(
    &mut self,
    code: i32,
    all: bool,
    left: ExprId,
    array: ExprId,
  ) -> Result<ExprId> {
    let (left, array) = if (6..=13).contains(&code) {
      let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
      let array = self.cast_expr(array, SqlType::TextArray, CastContext::Assignment)?;
      (left, array)
    } else {
      self.unify_any_pair(left, array)?
    };
    let func = if all {
      FuncId::ArrayAllOp
    } else {
      FuncId::ArrayAnyOp
    };
    let node = self.emit_quantified(func, left, array, code)?;
    self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
    Ok(node)
  }

  /// Binds `(a, b, ...) = ANY (SELECT ...)` as a whole-tuple membership test.
  ///
  /// The executor compares each left tuple against every subquery row, so the
  /// left elements and the subquery columns must line up one for one.
  #[inline(never)]
  pub(super) fn bind_row_quantified(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    array: ExprAstId,
  ) -> Result<ExprId> {
    let elem_li = Self::row_elem_li(arena, expr).ok_or(Error::Unsupported("row constructor"))?;
    if elem_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    let Expr::Subquery { query, .. } = arena.expr(array) else {
      return Err(Error::Unsupported("row quantified array"));
    };
    let out = self.bind_query_stmt(arena, *query)?;
    if out.col_li.len() != elem_li.len() {
      return Err(Error::ColumnCount {
        expected: elem_li.len(),
        found: out.col_li.len(),
      });
    }
    let mut bound_li = Vec::with_capacity(elem_li.len());
    for (elem, col) in elem_li.iter().zip(out.col_li.iter()) {
      let left = self.bind_expr(arena, *elem)?;
      let left = self.cast_expr(left, col.sql_type, CastContext::Implicit)?;
      bound_li.push(left);
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(bound_li);
    let left_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let slot = self.make_slot(Slot::Subquery(SubqueryRef {
      plan: out.plan,
      kind: SubqueryKind::RowIn,
      left_li,
      elem_ty: SqlType::Unknown,
    }))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  /// Recognises `SELECT a, b FROM UNNEST(x) a, UNNEST(y) b` as a cross product.
  fn cross_product_unnest(
    arena: &AstArena<'_>,
    array: ExprAstId,
  ) -> Option<(ExprAstId, ExprAstId)> {
    let Expr::Subquery { query, .. } = arena.expr(array) else {
      return None;
    };
    let Stmt::Select(select) = arena.stmt(*query) else {
      return None;
    };
    let SelectStmt {
      with,
      body,
      order_li,
      limit,
      offset,
      fetch,
      locking_li,
      ..
    } = &**select;
    if with.is_some()
      || !arena.list_slice(*order_li).is_empty()
      || limit.is_some()
      || offset.is_some()
      || fetch.is_some()
      || !arena.list_slice(*locking_li).is_empty()
    {
      return None;
    }
    let Node::SetExpr(SetExpr::Select(core)) = arena.node(*body) else {
      return None;
    };
    if !matches!(core.distinct, Distinct::All)
      || core.into.is_some()
      || core.where_clause.is_some()
      || !arena.list_slice(core.group_li).is_empty()
      || core.group_distinct
      || core.having.is_some()
      || !arena.list_slice(core.window_li).is_empty()
      || core.qualify.is_some()
    {
      return None;
    }
    let from_li = arena.list_slice(core.from_li);
    let target_li = arena.list_slice(core.target_li);
    if from_li.len() != 2 || target_li.len() != 2 {
      return None;
    }
    let mut arg_li = [ExprAstId(0); 2];
    for (index, from_id) in from_li.iter().enumerate() {
      let Node::From(item) = arena.node(*from_id) else {
        return None;
      };
      // `WITH ORDINALITY` adds an extra output column, and `LATERAL` makes the
      // function depend on the other FROM item; neither is a plain cross
      // product of two independent `unnest` calls.
      if item.with_ordinality || item.lateral {
        return None;
      }
      let FromKind::Function(func_expr) = &item.kind else {
        return None;
      };
      let Expr::Func {
        name,
        arg_li: call_arg_li,
        distinct,
        filter,
        over,
        ..
      } = arena.expr(*func_expr)
      else {
        return None;
      };
      let name_li = name_text(arena, *name);
      if !name_li
        .last()
        .is_some_and(|name| name.eq_ignore_ascii_case("unnest"))
        || *distinct
        || filter.is_some()
        || over.is_some()
      {
        return None;
      }
      let call_arg_li = arena.list_slice(*call_arg_li);
      let [arg_id] = call_arg_li else {
        return None;
      };
      if !matches!(arena.node(*arg_id), Node::Expr(_)) {
        return None;
      }
      arg_li[index] = ExprAstId(arg_id.0);
      let alias = item.alias.as_ref()?;
      let col_li = name_text(arena, alias.column_li);
      let col_name = col_li
        .first()
        .copied()
        .unwrap_or_else(|| alias.name.as_str());
      let Node::Target(target) = arena.node(target_li[index]) else {
        return None;
      };
      let Expr::ColumnRef { field_li, .. } = arena.expr(target.expr) else {
        return None;
      };
      let field_name_li = name_text(arena, *field_li);
      let (field_name, qualifier_li) = field_name_li.split_last()?;
      if !field_name.eq_ignore_ascii_case(col_name) {
        return None;
      }
      // A qualified target must name this FROM item's alias; otherwise the
      // projected column comes from the other `unnest` and the tuple order
      // would not match the array order.
      if qualifier_li
        .last()
        .is_some_and(|qualifier| !qualifier.eq_ignore_ascii_case(alias.name.as_str()))
      {
        return None;
      }
    }
    Some((arg_li[0], arg_li[1]))
  }

  /// Unifies one scalar operand with one array operand and coerces both to a
  /// common element type.
  fn unify_any_pair(&mut self, left: ExprId, array: ExprId) -> Result<(ExprId, ExprId)> {
    let left_ty = self.ty_of(left).sql_type;
    let arr_ty = self.ty_of(array).sql_type;
    if arr_ty != SqlType::Unknown
      && arr_ty != SqlType::Text
      && !arr_ty.is_array()
      && arr_ty != SqlType::AnyArray
    {
      return Err(Error::TypeMismatch(Box::new(
        anydb_plan::TypeMismatchError {
          from: arr_ty.name(),
          to: "anyarray",
        },
      )));
    }
    let elem_ty = arr_ty.array_element().unwrap_or(SqlType::Unknown);
    let common = if left_ty != SqlType::Unknown && elem_ty != SqlType::Unknown {
      common_type(left_ty, elem_ty)?
    } else if left_ty != SqlType::Unknown {
      left_ty
    } else if elem_ty != SqlType::Unknown {
      elem_ty
    } else {
      SqlType::Text
    };
    let left = self.cast_expr(left, common, CastContext::Implicit)?;
    let context = if arr_ty == SqlType::Text {
      CastContext::Explicit
    } else {
      CastContext::Assignment
    };
    let array = self.cast_expr(array, common.array_of(), context)?;
    Ok((left, array))
  }

  /// Emits one `left <op> (ANY|ALL)(array)` builtin over a comparison code.
  fn emit_quantified(
    &mut self,
    func: FuncId,
    left: ExprId,
    array: ExprId,
    code: i32,
  ) -> Result<ExprId> {
    let code = self.make_expr(
      ExprNode::Int4(code),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend([left, array, code]);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  /// Replaces a nullable array with an empty array before an `= ANY` rewrite.
  ///
  /// An empty subquery row set yields `FALSE`, while `NULL = ANY(NULL)` yields
  /// `NULL`; coalescing the array keeps the rewritten cross product equivalent.
  fn coalesce_empty_array(&mut self, array: ExprId) -> Result<ExprId> {
    let ty = self.ty_of(array);
    if !ty.nullable {
      return Ok(array);
    }
    let elem_ty = ty.sql_type.array_element().unwrap_or(SqlType::Text);
    let start = self.plan.expr_arg_li.len();
    let empty_li = self.plan.range_to(start, start)?;
    let empty = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ArrayMake,
        arg_li: empty_li,
      },
      ExprTy {
        sql_type: elem_ty.array_of(),
        nullable: false,
      },
    )?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend([array, empty]);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Coalesce(arg_li),
      ExprTy {
        sql_type: elem_ty.array_of(),
        nullable: false,
      },
    )
  }

  /// Builds one `left = ANY(array)` comparison for the cross-product rewrite.
  fn bind_any_eq_expr(&mut self, left: ExprId, array: ExprId) -> Result<ExprId> {
    let (left, array) = self.unify_any_pair(left, array)?;
    let array = self.coalesce_empty_array(array)?;
    self.emit_quantified(FuncId::ArrayAnyOp, left, array, 0)
  }

  #[inline(never)]
  pub(super) fn bind_scalar_subquery(
    &mut self,
    arena: &AstArena<'_>,
    query: anydb_pg_parser::StmtId,
  ) -> Result<ExprId> {
    let out = self.bind_query_stmt(arena, query)?;
    if out.col_li.len() != 1 {
      return Err(Error::ColumnCount {
        expected: 1,
        found: out.col_li.len(),
      });
    }
    let target = out
      .col_li
      .first()
      .ok_or(Error::Internal("subquery output vanished"))?;
    emit_scalar_subquery(self, out.plan, target.sql_type)
  }
}
