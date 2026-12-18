//! Aggregate and window binding.

use core::ops::Range;

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_pg_parser::{
  AstArena, Expr, ExprAstId, FrameBound, FrameClause, Node, NodeId, NodeList, OrderByItem,
  WindowDef,
};
use anydb_plan::{
  Error, Result, agg_result_type,
  catalog::CatalogView,
  ir::{
    AggFunc, AggItem, BoundValue, ExprTy, FrameBoundKind, Slot, SortKey, WindowFrame, WindowFunc,
    WindowItem,
  },
  shared::{agg_arg_bounds, window_arg_bounds},
  window_func, window_result_type,
};

use super::{Binder, CallMod};
use crate::binder::{BoundColumn, name_text};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_aggregate(
    &mut self,
    arena: &AstArena<'_>,
    func: AggFunc,
    arg_li: NodeList,
    modifier: CallMod,
  ) -> Result<ExprId> {
    if self.agg_scope_li.is_empty() {
      return Err(Error::Grouping {
        name: String::from("aggregate").into(),
      });
    }
    let mut arg_item_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) | Node::NamedArg(_) => {
          let expr = match arena.node(item_id) {
            Node::NamedArg(arg) => arg.value,
            _ => ExprAstId(item_id.0),
          };
          // Whole-row references such as `json_agg(t)`, `array_agg(t)` and
          // `count(_postgrest_t)` name the relation, not one of its columns.
          if matches!(
            func,
            AggFunc::JsonAgg | AggFunc::JsonbAgg | AggFunc::ArrayAgg
          ) && let Some(col_li) = self.whole_row_ref(arena, expr)
          {
            let object = self.build_row_object(col_li, false)?;
            arg_item_li.push(Some(object));
            continue;
          }
          if func == AggFunc::Count && self.whole_row_ref(arena, expr).is_some() {
            arg_item_li.push(None);
            continue;
          }
          arg_item_li.push(Some(self.bind_expr(arena, expr)?));
        }
        Node::Star(_) => arg_item_li.push(None),
        _ => {}
      }
    }
    let ordered_set = matches!(func, AggFunc::PercentileCont | AggFunc::PercentileDisc);
    let (min_arg, max_arg) = agg_arg_bounds(func);
    if arg_item_li.len() < min_arg || arg_item_li.len() > max_arg {
      return Err(self.aggregate_arg_error(arena, arg_li, func));
    }
    if arg_item_li
      .iter()
      .flatten()
      .any(|expr| self.contains_aggregate(*expr))
    {
      return Err(Error::Grouping {
        name: String::from("aggregate").into(),
      });
    }
    let mut within_group_dir = None;
    let (arg, delim) = match func {
      AggFunc::Count => (arg_item_li.first().copied().flatten(), None),
      AggFunc::PercentileCont | AggFunc::PercentileDisc => {
        if modifier.distinct {
          return Err(Error::Unsupported(
            "DISTINCT is not implemented for ordered-set aggregates",
          ));
        }
        let mut order_item = None;
        for &item_id in arena.list_slice(modifier.order_li) {
          let Node::OrderBy(item) = arena.node(item_id) else {
            continue;
          };
          if order_item.replace(item).is_some() {
            return Err(Error::Unsupported(
              "ordered-set aggregates accept one ordering expression",
            ));
          }
        }
        let Some(item) = order_item else {
          return Err(Error::UndefinedFunction(Box::new(
            anydb_plan::UndefinedFunctionError {
              name: String::from(func.name()).into(),
              arg_li: self.arg_name_li(arena, arg_li).into(),
            },
          )));
        };
        let order_key = self.bind_order_item(arena, item)?;
        within_group_dir = Some(order_key.dir);
        let value = order_key.expr;
        // PostgreSQL has double-precision and interval overloads for
        // `percentile_cont`; every other numeric input is cast to `float8`.
        let value =
          if func == AggFunc::PercentileCont && self.ty_of(value).sql_type != SqlType::Interval {
            self.cast_expr(value, SqlType::Float8, CastContext::Assignment)?
          } else {
            value
          };
        let fraction = self.aggregate_value(arena, arg_li, &arg_item_li, 0, func)?;
        let fraction = self.coerce_numeric(fraction)?;
        (Some(value), Some(fraction))
      }
      AggFunc::StringAgg => {
        let value = self.aggregate_value(arena, arg_li, &arg_item_li, 0, func)?;
        let value = self.cast_expr(value, SqlType::Text, CastContext::Assignment)?;
        let delim = self.aggregate_value(arena, arg_li, &arg_item_li, 1, func)?;
        let delim = self.cast_expr(delim, SqlType::Text, CastContext::Assignment)?;
        (Some(value), Some(delim))
      }
      AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg => {
        let key = self.aggregate_value(arena, arg_li, &arg_item_li, 0, func)?;
        let key = self.cast_expr(key, SqlType::Text, CastContext::Assignment)?;
        let value = self.aggregate_value(arena, arg_li, &arg_item_li, 1, func)?;
        (Some(key), Some(value))
      }
      _ => {
        let value = self.aggregate_value(arena, arg_li, &arg_item_li, 0, func)?;
        let value = match func {
          AggFunc::Sum | AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => {
            self.coerce_numeric(value)?
          }
          AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => self.coerce_bool(value)?,
          AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor => {
            let ty = self.ty_of(value).sql_type;
            if ty != SqlType::Unknown && !ty.is_integer() {
              return Err(Error::TypeMismatch(Box::new(
                anydb_plan::TypeMismatchError {
                  from: ty.name(),
                  to: SqlType::Int8.name(),
                },
              )));
            }
            value
          }
          _ => value,
        };
        (Some(value), None)
      }
    };
    let filter = match modifier.filter {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let arg_ty = arg.map(|expr| self.ty_of(expr)).unwrap_or(ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    });
    let result = agg_result_type(func, arg_ty.sql_type);
    let order_start = self.plan.mark_sort_key();
    // An ordered-set aggregate sorts the collected values itself, so its
    // `WITHIN GROUP` key is not a regular aggregate-local sort key.
    if !ordered_set {
      for &item_id in arena.list_slice(modifier.order_li) {
        let Node::OrderBy(item) = arena.node(item_id) else {
          continue;
        };
        let key = self.bind_order_item(arena, item)?;
        self.plan.push_sort_key(key)?;
      }
    }
    let order_li = self.plan.sort_range_tail(order_start)?;
    let item = AggItem {
      func,
      arg,
      delim,
      distinct: modifier.distinct,
      filter,
      order_li,
      within_group_dir,
    };
    let index = self.plan.push_agg_item(item)?;
    self.record_agg(index)?;
    let slot = self.make_slot(Slot::Aggregate(index))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: result,
        nullable: !matches!(func, AggFunc::Count),
      },
    )
  }

  pub(super) fn bind_window(
    &mut self,
    arena: &AstArena<'_>,
    func_name: &str,
    arg_li: NodeList,
    modifier: CallMod,
    over: NodeId,
  ) -> Result<ExprId> {
    let window = match arena.node(over) {
      Node::Window(window) => window,
      // `OVER w` refers to a `WINDOW w AS (...)` definition of this SELECT.
      Node::Ident(ident) => self
        .find_named_window(arena, ident.name.as_str())
        .ok_or_else(|| {
          Error::UndefinedFunction(Box::new(anydb_plan::UndefinedFunctionError {
            name: String::from(ident.name.as_str()).into(),
            arg_li: String::new().into(),
          }))
        })?,
      _ => return Err(Error::Internal("window specification expected")),
    };
    let func =
      window_func(func_name).ok_or_else(|| self.window_call_error(arena, func_name, arg_li))?;
    if modifier.distinct {
      return Err(Error::Unsupported(
        "DISTINCT is not implemented for window functions",
      ));
    }
    if !modifier.order_li.is_empty() {
      return Err(Error::Unsupported(
        "aggregate ORDER BY is not implemented for window functions",
      ));
    }
    let mut arg = None;
    let mut offset = None;
    let mut default = None;
    let mut arg_cnt = 0;
    for &item_id in arena.list_slice(arg_li) {
      if matches!(arena.node(item_id), Node::Expr(_) | Node::NamedArg(_)) {
        arg_cnt += 1;
        let value = match arena.node(item_id) {
          Node::NamedArg(arg) => arg.value,
          _ => ExprAstId(item_id.0),
        };
        let bound = self.bind_expr(arena, value)?;
        match arg_cnt {
          1 => arg = Some(bound),
          2 => offset = Some(bound),
          3 => {
            default = Some(
              if matches!(func, WindowFunc::Lag | WindowFunc::Lead)
                && let Some(first) = arg
              {
                let target = self.ty_of(first).sql_type;
                if target != SqlType::Unknown {
                  self.cast_expr(bound, target, CastContext::Assignment)?
                } else {
                  bound
                }
              } else {
                bound
              },
            );
          }
          _ => {}
        }
      }
    }
    let (min_arg, max_arg) = window_arg_bounds(func);
    if arg_cnt < min_arg || arg_cnt > max_arg {
      return Err(self.window_call_error(arena, func_name, arg_li));
    }
    match func {
      WindowFunc::NthValue => {
        let offset_expr = offset.ok_or_else(|| self.window_call_error(arena, func_name, arg_li))?;
        let offset_ty = self.ty_of(offset_expr).sql_type;
        if offset_ty == SqlType::Unknown {
          offset = Some(self.cast_expr(offset_expr, SqlType::Int4, CastContext::Assignment)?);
        } else if !offset_ty.is_integer() {
          return Err(self.window_call_error(arena, func_name, arg_li));
        }
      }
      WindowFunc::Aggregate(agg) => match agg {
        AggFunc::StringAgg => {
          if let Some(first) = arg.as_mut() {
            *first = self.cast_expr(*first, SqlType::Text, CastContext::Assignment)?;
          }
          if let Some(second) = offset.as_mut() {
            *second = self.cast_expr(*second, SqlType::Text, CastContext::Assignment)?;
          }
        }
        AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg => {
          if let Some(first) = arg.as_mut() {
            *first = self.cast_expr(*first, SqlType::Text, CastContext::Assignment)?;
          }
        }
        _ => {}
      },
      _ => {}
    }
    let filter = match modifier.filter {
      Some(expr) => {
        if !matches!(func, WindowFunc::Aggregate(_)) {
          return Err(Error::Unsupported(
            "FILTER is not implemented for non-aggregate window functions",
          ));
        }
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let partition_li = self.bind_window_partition(arena, window)?;
    let order_range = self.bind_window_order(arena, window)?;
    let frame = self.bind_frame(arena, window.frame)?;
    let result = window_result_type(func, arg.map(|expr| self.ty_of(expr).sql_type));
    let item = WindowItem {
      func,
      arg,
      offset,
      default,
      filter,
      partition_li,
      order_li: order_range,
      frame,
    };
    let index = self.plan.push_window_item(item)?;
    self.record_window(index)?;
    let slot = self.make_slot(Slot::Window(index))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: result,
        nullable: true,
      },
    )
  }

  /// Builds the undefined-function error for a window call.
  fn window_call_error(&self, arena: &AstArena<'_>, func_name: &str, arg_li: NodeList) -> Error {
    Error::UndefinedFunction(Box::new(anydb_plan::UndefinedFunctionError {
      name: String::from(func_name).into(),
      arg_li: self.arg_name_li(arena, arg_li).into(),
    }))
  }

  pub(super) fn bind_window_partition(
    &mut self,
    arena: &AstArena<'_>,
    window: &WindowDef<'_>,
  ) -> Result<Range<u32>> {
    let start = self.plan.mark_expr_ref();
    for &item_id in arena.list_slice(window.partition_li) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        let expr = self.bind_expr(arena, ExprAstId(item_id.0))?;
        self.plan.push_expr_ref(expr)?;
      }
    }
    self.plan.range_tail(start)
  }

  pub(super) fn bind_window_order(
    &mut self,
    arena: &AstArena<'_>,
    window: &WindowDef<'_>,
  ) -> Result<Range<u32>> {
    let start = self.plan.mark_sort_key();
    for &item_id in arena.list_slice(window.order_li) {
      let Node::OrderBy(item) = arena.node(item_id) else {
        continue;
      };
      let expr = self.bind_order_item(arena, item)?;
      self.plan.push_sort_key(expr)?;
    }
    self.plan.sort_range_tail(start)
  }

  pub(super) fn bind_order_item(
    &mut self,
    arena: &AstArena<'_>,
    item: &OrderByItem<'_>,
  ) -> Result<SortKey> {
    let expr = self.bind_expr(arena, item.expr)?;
    Ok(SortKey {
      expr,
      dir: item.dir,
      null_order: item.null_order,
    })
  }

  pub(super) fn bind_frame(
    &mut self,
    arena: &AstArena<'_>,
    frame: Option<FrameClause>,
  ) -> Result<Option<WindowFrame>> {
    let Some(frame) = frame else {
      return Ok(None);
    };
    let start = self.bind_frame_bound(arena, frame.start)?;
    let end = match frame.end {
      Some(bound) => Some(self.bind_frame_bound(arena, bound)?),
      None => None,
    };
    Ok(Some(WindowFrame {
      unit: frame.unit,
      start,
      end,
      exclusion: frame.exclusion,
    }))
  }

  pub(super) fn bind_frame_bound(
    &mut self,
    arena: &AstArena<'_>,
    bound: FrameBound,
  ) -> Result<FrameBoundKind> {
    Ok(match bound {
      FrameBound::UnboundedPreceding => FrameBoundKind::UnboundedPreceding,
      FrameBound::Preceding(expr) => FrameBoundKind::Preceding(match expr {
        Some(expr) => Some(self.bind_expr(arena, expr)?),
        None => None,
      }),
      FrameBound::CurrentRow => FrameBoundKind::CurrentRow,
      FrameBound::Following(expr) => FrameBoundKind::Following(match expr {
        Some(expr) => Some(self.bind_expr(arena, expr)?),
        None => None,
      }),
      FrameBound::UnboundedFollowing => FrameBoundKind::UnboundedFollowing,
    })
  }

  /// Builds the error reported when an aggregate gets the wrong argument count.
  pub(super) fn aggregate_arg_error(
    &self,
    arena: &AstArena<'_>,
    arg_li: NodeList,
    func: AggFunc,
  ) -> Error {
    Error::UndefinedFunction(Box::new(anydb_plan::UndefinedFunctionError {
      name: String::from(func.name()).into(),
      arg_li: self.arg_name_li(arena, arg_li).into(),
    }))
  }

  /// Returns the bound argument at `index`, or an undefined-function error.
  pub(super) fn aggregate_value(
    &self,
    arena: &AstArena<'_>,
    arg_li: NodeList,
    arg_item_li: &[Option<ExprId>],
    index: usize,
    func: AggFunc,
  ) -> Result<ExprId> {
    arg_item_li
      .get(index)
      .copied()
      .flatten()
      .ok_or_else(|| self.aggregate_arg_error(arena, arg_li, func))
  }

  /// Coerces an aggregate argument to a numeric type.
  pub(super) fn coerce_numeric(&mut self, expr: ExprId) -> Result<ExprId> {
    let ty = self.ty_of(expr);
    if ty.sql_type == SqlType::Unknown {
      return self.cast_expr(expr, SqlType::Numeric, CastContext::Implicit);
    }
    if !ty.sql_type.is_numeric() {
      return Err(Error::TypeMismatch(Box::new(
        anydb_plan::TypeMismatchError {
          from: ty.sql_type.name(),
          to: SqlType::Numeric.name(),
        },
      )));
    }
    Ok(expr)
  }

  /// Resolves one named `WINDOW` definition in the current `SELECT`.
  fn find_named_window<'a>(
    &self,
    arena: &'a AstArena<'_>,
    name: &str,
  ) -> Option<&'a WindowDef<'a>> {
    for level in self.window_def_level_li.iter().rev() {
      for id in arena.list_slice(*level) {
        let Node::Window(window) = arena.node(*id) else {
          continue;
        };
        if window
          .name
          .as_ref()
          .is_some_and(|candidate| candidate.name.eq_ignore_ascii_case(name))
        {
          return Some(window);
        }
      }
    }
    None
  }

  /// Expands a bare relation alias used as a whole-row value.
  ///
  /// Returns `None` when the name resolves to a real column, so an ordinary
  /// column reference keeps its normal meaning.
  pub(super) fn whole_row_ref(
    &self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
  ) -> Option<Vec<BoundColumn>> {
    let Expr::ColumnRef { field_li, .. } = arena.expr(expr) else {
      return None;
    };
    let part_li = name_text(arena, *field_li);
    let [name] = part_li.as_slice() else {
      return None;
    };
    if self.resolve_column(arena, *field_li).is_ok() {
      return None;
    }
    self
      .expand_star(Some(name))
      .ok()
      .filter(|col_li| !col_li.is_empty())
  }

  /// Builds `json_build_object(...)` or `jsonb_build_object(...)` for one row.
  pub(super) fn build_row_object(
    &mut self,
    col_li: Vec<BoundColumn>,
    json: bool,
  ) -> Result<ExprId> {
    let start = self.plan.expr_arg_li.len();
    for col in col_li {
      let key_slot = self.make_slot(Slot::Literal(BoundValue::Text(String::from(
        col.name.as_str(),
      ))))?;
      let key = self.make_expr(
        ExprNode::Param(key_slot),
        ExprTy {
          sql_type: SqlType::Text,
          nullable: false,
        },
      )?;
      let value = self.make_expr(
        ExprNode::Column(col.slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      )?;
      self.plan.expr_arg_li.push(key);
      self.plan.expr_arg_li.push(value);
    }
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let (func, ret) = if json {
      (FuncId::JsonBuildObject, SqlType::Json)
    } else {
      (FuncId::JsonbBuildObject, SqlType::Jsonb)
    };
    self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: ret,
        nullable: false,
      },
    )
  }
}

pub(super) fn is_any(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
  )
}

pub(super) fn variadic_arg_count_valid(func_id: FuncId, arg_cnt: usize) -> bool {
  match func_id {
    FuncId::ToTsvector
    | FuncId::ToTsquery
    | FuncId::PlaintoTsquery
    | FuncId::PhrasetoTsquery
    | FuncId::WebsearchToTsquery => (1..=2).contains(&arg_cnt),
    FuncId::TsRank | FuncId::TsRankCd => (2..=3).contains(&arg_cnt),
    FuncId::JsonbSet | FuncId::JsonbInsert => (3..=4).contains(&arg_cnt),
    FuncId::WidthBucket => (2..=4).contains(&arg_cnt),
    FuncId::JsonbBuildObject => arg_cnt % 2 == 0,
    FuncId::StringToArray | FuncId::ArrayToString => (2..=3).contains(&arg_cnt),
    FuncId::GenerateSeries => (2..=3).contains(&arg_cnt),
    FuncId::Substr | FuncId::Substring => (2..=3).contains(&arg_cnt),
    FuncId::Lpad | FuncId::Rpad => (2..=3).contains(&arg_cnt),
    FuncId::Btrim | FuncId::Ltrim | FuncId::Rtrim => (1..=2).contains(&arg_cnt),
    FuncId::Like | FuncId::LikeInsensitive => (2..=3).contains(&arg_cnt),
    FuncId::Age => (1..=2).contains(&arg_cnt),
    FuncId::Trunc => (1..=2).contains(&arg_cnt),
    FuncId::Greatest | FuncId::Least => arg_cnt >= 1,
    _ => true,
  }
}
