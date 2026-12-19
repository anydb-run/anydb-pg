//! Function overload resolution and `COALESCE`/`NULLIF`.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_pg_parser::{
  AstArena, Distinct, Expr, ExprAstId, FromKind, Node, NodeId, NodeList, SelectCore, SetExpr, Stmt,
};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_type,
  ir::{AggFunc, BoundValue, ExprTy, Slot},
};
use anydb_plugin_spi::PluginFuncDef;

use super::{
  Binder, CallMod,
  agg::{is_any, variadic_arg_count_valid},
  scalar::order_named_arg,
};
mod plugin;

use crate::binder::{
  name_text,
  select::{star_qualifier, target_name},
  sys_func::PgSysFunc,
};

/// PostgreSQL type-conversion functions that share the target type name.
fn pg_cast_func_type(name: &str) -> Option<SqlType> {
  match name {
    "date" => Some(SqlType::Date),
    "timestamp" => Some(SqlType::Timestamp),
    _ => None,
  }
}

pub(super) struct BuiltinFuncCall {
  pub(super) func: FuncId,
  pub(super) func_name: String,
  pub(super) arg_li: NodeList,
  pub(super) order_li: Vec<Option<NodeId>>,
}

pub(super) struct PluginFuncCall<'a> {
  pub(super) schema_name: Option<String>,
  pub(super) func_name: String,
  pub(super) name_li: Vec<&'a str>,
  pub(super) arg_li: NodeList,
}

pub(super) enum PreparedFuncCall<'a> {
  Done(ExprId),
  Coalesce(Vec<ExprAstId>),
  NullIf(Vec<ExprAstId>),
  Builtin {
    call: BuiltinFuncCall,
    expr_arg_li: Vec<ExprAstId>,
  },
  Plugin {
    call: PluginFuncCall<'a>,
    expr_arg_li: Vec<ExprAstId>,
  },
  /// PostgreSQL cast-style function such as `date(text)` or `timestamp(text)`.
  Cast {
    expr: ExprAstId,
    to: SqlType,
  },
}

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn prepare_func_call<'a>(
    &mut self,
    arena: &'a AstArena<'a>,
    name: NodeList,
    arg_li: NodeList,
    modifier: CallMod,
  ) -> Result<PreparedFuncCall<'a>> {
    let name_li = name_text(arena, name);
    let func_name = name_li
      .last()
      .map(|name| name.to_ascii_lowercase())
      .unwrap_or_default();
    let schema_name = if name_li.len() == 2 {
      Some(name_li[0].to_ascii_lowercase())
    } else {
      None
    };
    if name_li.len() > 2 {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: name_li.join(".").into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    }
    if let Some(schema) = &schema_name
      && !schema.eq_ignore_ascii_case("pg_catalog")
      && !schema.eq_ignore_ascii_case("public")
      && !schema.eq_ignore_ascii_case("information_schema")
      && self
        .catalog
        .schema_by_name(self.ctx.db_id, schema)
        .is_none()
    {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: name_li.join(".").into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    }
    if schema_name
      .as_deref()
      .is_some_and(|schema| schema.eq_ignore_ascii_case("information_schema"))
      && let Some(result) = self.bind_information_schema_func(arena, &func_name, arg_li)
    {
      return result.map(PreparedFuncCall::Done);
    }
    let allow_builtin = schema_name
      .as_deref()
      .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("public"));
    if let Some(over) = modifier.over {
      return self
        .bind_window(arena, &func_name, arg_li, modifier, over)
        .map(PreparedFuncCall::Done);
    }
    if allow_builtin && func_name == "enum_range" {
      return self
        .bind_enum_range(arena, arg_li)
        .map(PreparedFuncCall::Done);
    }
    // PostgreSQL declares `format(VARIADIC "any")`; the PostgreSQL-specific
    // implementation also supports positional specifiers and renders `reg*`
    // arguments as catalog names.
    if allow_builtin && func_name == "format" {
      return self
        .bind_pg_sys_func(arena, PgSysFunc::Format, arg_li)
        .map(PreparedFuncCall::Done);
    }
    if allow_builtin && func_name == "coalesce" {
      return self.prepare_coalesce_or_nullif(arena, arg_li, "COALESCE", true);
    }
    if allow_builtin && func_name == "nullif" {
      return self.prepare_coalesce_or_nullif(arena, arg_li, "NULLIF", false);
    }
    if allow_builtin && let Some(to) = pg_cast_func_type(&func_name) {
      let node_li = arena.list_slice(arg_li);
      let [item_id] = node_li else {
        return Err(Error::UndefinedFunction(Box::new(
          anydb_plan::UndefinedFunctionError {
            name: func_name.into(),
            arg_li: self.arg_name_li(arena, arg_li).into(),
          },
        )));
      };
      let Node::Expr(_) = arena.node(*item_id) else {
        return Err(Error::UndefinedFunction(Box::new(
          anydb_plan::UndefinedFunctionError {
            name: func_name.into(),
            arg_li: self.arg_name_li(arena, arg_li).into(),
          },
        )));
      };
      return Ok(PreparedFuncCall::Cast {
        expr: ExprAstId(item_id.0),
        to,
      });
    }
    if allow_builtin && func_name == "row_to_json" {
      // `row_to_json(alias)` converts one whole row into a JSON object.
      let node_li = arena.list_slice(arg_li);
      if let [id] = node_li
        && matches!(arena.node(*id), Node::Expr(_))
        && let Some(col_li) = self.whole_row_ref(arena, ExprAstId(id.0))
      {
        return self
          .build_row_object(col_li, true)
          .map(PreparedFuncCall::Done);
      }
      // `row_to_json((SELECT alias FROM (SELECT ...) alias))` wraps a
      // correlated row constructor. Flatten the inner select list instead of
      // requiring a composite value.
      if let [id] = node_li
        && let Node::Expr(expr) = arena.node(*id)
        && matches!(expr, Expr::Subquery { .. })
      {
        return self
          .bind_row_to_json_subquery(arena, ExprAstId(id.0))
          .map(PreparedFuncCall::Done);
      }
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: func_name.into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    }
    if allow_builtin && let Some(func) = AggFunc::from_name(&func_name) {
      return self
        .bind_aggregate(arena, func, arg_li, modifier)
        .map(PreparedFuncCall::Done);
    }
    // PostgreSQL spells a few engine-neutral built-ins with a `pg_` prefix.
    let builtin_name = match func_name.as_str() {
      "pg_sleep" => "sleep",
      "pg_notify" => "notify",
      other => other,
    };
    if allow_builtin
      && let Some(func) = FuncId::from_name(builtin_name)
      && !func.is_internal()
    {
      let order_li = order_named_arg(arena, arg_li, func.arg_name_li(), &func_name)?;
      let mut expr_arg_li = Vec::with_capacity(order_li.len());
      for node_id in order_li.iter().flatten() {
        match arena.node(*node_id) {
          Node::Expr(_) => expr_arg_li.push(ExprAstId(node_id.0)),
          Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
          _ => {}
        }
      }
      return Ok(PreparedFuncCall::Builtin {
        call: BuiltinFuncCall {
          func,
          func_name,
          arg_li,
          order_li,
        },
        expr_arg_li,
      });
    }
    if allow_builtin && let Some(func) = PgSysFunc::from_name(&func_name) {
      return self
        .bind_pg_sys_func(arena, func, arg_li)
        .map(PreparedFuncCall::Done);
    }

    let raw_cnt = arena.list_slice(arg_li).len();
    let named_li = self
      .catalog
      .func_arg_name_li(schema_name.as_deref(), &func_name, raw_cnt)
      .unwrap_or_default();
    let named_ref_li: Vec<&str> = named_li.iter().map(String::as_str).collect();
    let order_li = order_named_arg(arena, arg_li, &named_ref_li, &func_name)?;
    let mut expr_arg_li = Vec::with_capacity(order_li.len());
    for slot in &order_li {
      match slot {
        Some(node_id) => match arena.node(*node_id) {
          Node::Expr(_) => expr_arg_li.push(ExprAstId(node_id.0)),
          Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
          _ => {}
        },
        None => {
          return Err(Error::UndefinedFunction(Box::new(
            anydb_plan::UndefinedFunctionError {
              name: func_name.into(),
              arg_li: self.arg_name_li(arena, arg_li).into(),
            },
          )));
        }
      }
    }
    Ok(PreparedFuncCall::Plugin {
      call: PluginFuncCall {
        schema_name,
        func_name,
        name_li,
        arg_li,
      },
      expr_arg_li,
    })
  }

  fn prepare_coalesce_or_nullif<'a>(
    &self,
    arena: &'a AstArena<'a>,
    arg_li: NodeList,
    label: &str,
    is_coalesce: bool,
  ) -> Result<PreparedFuncCall<'a>> {
    if arena
      .list_slice(arg_li)
      .iter()
      .any(|item| matches!(arena.node(*item), Node::NamedArg(_)))
    {
      return Err(Error::NamedArgument {
        message: format!("{label} does not support named arguments").into(),
      });
    }
    let expr_li = arena
      .list_slice(arg_li)
      .iter()
      .filter(|&&item_id| matches!(arena.node(item_id), Node::Expr(_)))
      .map(|&item_id| ExprAstId(item_id.0))
      .collect();
    if is_coalesce {
      Ok(PreparedFuncCall::Coalesce(expr_li))
    } else {
      Ok(PreparedFuncCall::NullIf(expr_li))
    }
  }

  pub(super) fn finish_builtin_func(
    &mut self,
    arena: &AstArena<'_>,
    call: BuiltinFuncCall,
    bound_arg_li: Vec<ExprId>,
  ) -> Result<ExprId> {
    let BuiltinFuncCall {
      mut func,
      func_name,
      arg_li,
      order_li,
    } = call;
    let mut signature = func.signature();
    let mut bound_iter = bound_arg_li.into_iter();
    let mut arg_id_li = Vec::with_capacity(order_li.len());
    for (index, slot) in order_li.iter().enumerate() {
      match slot {
        Some(node_id) => {
          if matches!(arena.node(*node_id), Node::Expr(_))
            && let Some(expr) = bound_iter.next()
          {
            arg_id_li.push(expr);
          }
        }
        None => {
          let Some((node, sql_type)) = func.arg_default(index) else {
            return Err(Error::UndefinedFunction(Box::new(
              anydb_plan::UndefinedFunctionError {
                name: func_name.into(),
                arg_li: self.arg_name_li(arena, arg_li).into(),
              },
            )));
          };
          arg_id_li.push(self.make_expr(
            node,
            ExprTy {
              sql_type,
              nullable: false,
            },
          )?);
        }
      }
    }
    let arg_cnt = arg_id_li.len();
    if func == FuncId::DateTrunc {
      return self.bind_date_trunc(arg_id_li);
    }
    if func == FuncId::Extract {
      return self.bind_extract(arg_id_li);
    }
    if func == FuncId::DatePart {
      return self.bind_date_part(arg_id_li);
    }
    let fixed = signature.arg_li.len();
    if (arg_cnt < fixed && !signature.variadic)
      || (arg_cnt > fixed && !signature.variadic)
      || !variadic_arg_count_valid(func, arg_cnt)
    {
      let arg_li = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: func_name.into(),
          arg_li: arg_li.into(),
        },
      )));
    }
    if func == FuncId::DateBin
      && arg_id_li.len() >= 3
      && self.ty_of(arg_id_li[1]).sql_type == SqlType::Timestamp
      && self.ty_of(arg_id_li[2]).sql_type != SqlType::TimestampTz
    {
      func = FuncId::DateBinTs;
      signature = func.signature();
    } else if func == FuncId::Timezone
      && arg_id_li.len() == 2
      && self.ty_of(arg_id_li[1]).sql_type == SqlType::Timestamp
    {
      func = FuncId::TimestampToTz;
      signature = func.signature();
    } else if func == FuncId::Substring
      && arg_id_li.len() == 2
      && matches!(
        self.ty_of(arg_id_li[1]).sql_type,
        SqlType::Text
          | SqlType::Varchar
          | SqlType::Bpchar
          | SqlType::Char
          | SqlType::Name
          | SqlType::Unknown
      )
    {
      func = FuncId::PgSubstringRegex;
      signature = func.signature();
    }
    // PostgreSQL resolves every `greatest`/`least` argument to one common
    // supertype before comparing, so the runtime never mixes widths.
    let mut extremum_ty = SqlType::Unknown;
    match func {
      FuncId::Greatest | FuncId::Least if !arg_id_li.is_empty() => {
        let mut common = SqlType::Unknown;
        let mut merged = true;
        for &expr in &arg_id_li {
          match common_type(common, self.ty_of(expr).sql_type) {
            Ok(next) => common = next,
            Err(_) => {
              merged = false;
              break;
            }
          }
        }
        if !merged {
          // A text literal can only join the other side through an explicit
          // cast, which `unify_pair` already applies.
          let mut acc = arg_id_li[0];
          for slot in arg_id_li.iter_mut().skip(1) {
            let (left, right, ty) = self.unify_pair(acc, *slot, CastContext::Implicit, None)?;
            *slot = right;
            acc = left;
            common = ty;
          }
          arg_id_li[0] = acc;
        }
        // PostgreSQL types an unadorned decimal literal as `numeric`, while
        // our parser tags it `float8`. When such a literal meets an integer
        // or numeric argument, keep PostgreSQL's `numeric` common type so
        // the later explicit cast truncates instead of rounding.
        if common == SqlType::Float8
          && arg_id_li.iter().any(|expr| self.is_float_literal(*expr))
          && arg_id_li.iter().any(|expr| {
            let ty = self.ty_of(*expr).sql_type;
            ty != SqlType::Unknown && !matches!(ty, SqlType::Float4 | SqlType::Float8)
          })
          && arg_id_li.iter().all(|expr| {
            !matches!(
              self.ty_of(*expr).sql_type,
              SqlType::Float4 | SqlType::Float8
            ) || self.is_float_literal(*expr)
          })
        {
          common = SqlType::Numeric;
        }
        if common != SqlType::Unknown {
          for expr in &mut arg_id_li {
            let context = if self.is_text_literal(*expr) {
              CastContext::Explicit
            } else if common == SqlType::Numeric && self.is_float_literal(*expr) {
              CastContext::Assignment
            } else {
              CastContext::Implicit
            };
            *expr = self.cast_expr(*expr, common, context)?;
          }
        }
        extremum_ty = common;
      }
      FuncId::Abs => {
        if let Some(arg) = arg_id_li.first_mut() {
          *arg = self.coerce_numeric(*arg)?;
        }
      }
      FuncId::Mod if arg_id_li.len() >= 2 => {
        let (left, right, common) = self.unify_pair(
          arg_id_li[0],
          arg_id_li[1],
          CastContext::Implicit,
          Some(SqlType::Numeric),
        )?;
        if common != SqlType::Unknown && !common.is_numeric() {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: common.name(),
              to: SqlType::Numeric.name(),
            },
          )));
        }
        arg_id_li[0] = left;
        arg_id_li[1] = right;
      }
      _ => {}
    }
    // `json` already is a JSON text document, so `to_json` keeps it as-is
    // and `to_jsonb` parses it instead of quoting it as a string scalar.
    if arg_id_li.len() == 1 && self.ty_of(arg_id_li[0]).sql_type == SqlType::Json {
      match func {
        FuncId::ToJson => return Ok(arg_id_li[0]),
        FuncId::ToJsonb => {
          arg_id_li[0] =
            self.cast_expr_mod(arg_id_li[0], SqlType::Jsonb, -1, CastContext::Assignment)?;
        }
        _ => {}
      }
    }
    self.strip_fts_config(func, &arg_id_li)?;
    // `trunc` and `round` keep a `numeric` first argument exact; only the
    // optional scale becomes `int4`. Widening to `float8` would lose digits.
    let numeric_math = matches!(func, FuncId::Trunc | FuncId::Round)
      && arg_id_li
        .first()
        .is_some_and(|expr| self.ty_of(*expr).sql_type == SqlType::Numeric);
    if numeric_math && let Some(scale) = arg_id_li.get_mut(1) {
      *scale = self.cast_expr(*scale, SqlType::Int4, CastContext::Implicit)?;
    }
    if !numeric_math {
      for (index, &target) in signature.arg_li.iter().enumerate() {
        if let Some(expr) = arg_id_li.get_mut(index) {
          let arg_ty = self.ty_of(*expr).sql_type;
          // A polymorphic array parameter only accepts an array; PostgreSQL
          // reports no matching overload for a scalar argument.
          if matches!(target, SqlType::AnyArray | SqlType::AnyCompatibleArray)
            && !arg_ty.is_array()
            && !matches!(
              arg_ty,
              SqlType::AnyArray | SqlType::AnyCompatibleArray | SqlType::Unknown
            )
          {
            return Err(Error::TypeMismatch(Box::new(
              anydb_plan::TypeMismatchError {
                from: arg_ty.name(),
                to: target.name(),
              },
            )));
          }
          if !is_any(target)
            && !(matches!(func, FuncId::OctetLength | FuncId::BitLength)
              && arg_ty == SqlType::Bytea)
          {
            *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
          }
        }
      }
      if signature.variadic
        && let Some(&target) = signature.arg_li.last()
        && !is_any(target)
      {
        let var_target = if matches!(func, FuncId::TsRank | FuncId::TsRankCd) {
          SqlType::Int4
        } else if matches!(func, FuncId::JsonbSet | FuncId::JsonbInsert) {
          SqlType::Bool
        } else if matches!(func, FuncId::Lpad | FuncId::Rpad) {
          SqlType::Text
        } else {
          target
        };
        for expr in arg_id_li.iter_mut().skip(fixed) {
          *expr = self.cast_expr(*expr, var_target, CastContext::Implicit)?;
        }
      }
    }
    // Catalog vectors are zero-based arrays; a set-returning function's
    // `anyarray` parameter accepts them through an implicit array cast so
    // evaluation sees real elements instead of the vector text form.
    if matches!(func, FuncId::Unnest | FuncId::GenerateSubscripts)
      && let Some(expr) = arg_id_li.first_mut()
    {
      let arg_ty = self.ty_of(*expr).sql_type;
      if matches!(arg_ty, SqlType::Int2Vector | SqlType::OidVector) {
        *expr = self.cast_expr(*expr, arg_ty.array_of(), CastContext::Implicit)?;
      }
    }
    let ret = if func == FuncId::StringToArray {
      // The result array always has text elements, not the first argument's
      // type.
      SqlType::TextArray
    } else if func == FuncId::Unnest {
      // `unnest` is a set-returning function whose result type is the array
      // element type. The projection executor expands the rows.
      arg_id_li
        .first()
        .and_then(|expr| self.ty_of(*expr).sql_type.array_element())
        .unwrap_or(SqlType::Text)
    } else if func == FuncId::GenerateSubscripts {
      // A target-list call yields one integer row per array subscript; the
      // projection executor expands the array this call returns.
      SqlType::Int4
    } else if func == FuncId::GenerateSeries {
      // A target-list call yields one integer row per series value; the
      // projection executor expands the array this call returns.
      SqlType::Int4
    } else if matches!(func, FuncId::Greatest | FuncId::Least) {
      // The result follows the common supertype of every argument.
      if extremum_ty != SqlType::Unknown {
        extremum_ty
      } else {
        arg_id_li
          .iter()
          .map(|expr| self.ty_of(*expr).sql_type)
          .find(|ty| *ty != SqlType::Unknown)
          .unwrap_or(SqlType::Text)
      }
    } else if matches!(func, FuncId::JsonbArrayElements | FuncId::JsonArrayElements) {
      // A set-returning call in a target list yields one element per row;
      // the projection executor expands the array the runtime returns.
      if func == FuncId::JsonArrayElements {
        SqlType::Json
      } else {
        SqlType::Jsonb
      }
    } else if matches!(
      func,
      FuncId::JsonbArrayElementsText
        | FuncId::JsonArrayElementsText
        | FuncId::JsonObjectKeys
        | FuncId::JsonbObjectKeys
    ) {
      SqlType::Text
    } else if numeric_math {
      SqlType::Numeric
    } else if is_any(signature.ret) {
      arg_id_li
        .first()
        .map(|expr| self.ty_of(*expr).sql_type)
        .unwrap_or(SqlType::Text)
    } else {
      signature.ret
    };
    let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
    Ok(node)
  }

  /// Flattens `row_to_json((SELECT r FROM (SELECT cols) r))` into a JSON
  /// object over the derived select list.
  ///
  /// The derived select has no `FROM`, so its expressions bind in the current
  /// scope. This is the shape Listmonk uses to emit one subscriber list row.
  #[inline(never)]
  pub(super) fn bind_row_to_json_subquery(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
  ) -> Result<ExprId> {
    let Expr::Subquery { query, .. } = arena.expr(expr) else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("row_to_json").into(),
          arg_li: String::new().into(),
        },
      )));
    };
    let not_row = || {
      Error::UndefinedFunction(Box::new(anydb_plan::UndefinedFunctionError {
        name: String::from("row_to_json").into(),
        arg_li: String::new().into(),
      }))
    };
    let Stmt::Select(outer) = arena.stmt(*query) else {
      return Err(not_row());
    };
    // Flattening drops every clause except the select list, so refuse any
    // query whose semantics depend on filtering, grouping or limiting.
    if outer.with.is_some() || outer.limit.is_some() || outer.offset.is_some() {
      return Err(not_row());
    }
    let Node::SetExpr(SetExpr::Select(core)) = arena.node(outer.body) else {
      return Err(not_row());
    };
    if !select_core_is_plain(arena, core) {
      return Err(not_row());
    }
    let target_li = arena.list_slice(core.target_li);
    let [target_id] = target_li else {
      return Err(not_row());
    };
    let Node::Target(target) = arena.node(*target_id) else {
      return Err(not_row());
    };
    let Expr::ColumnRef { field_li, .. } = arena.expr(target.expr) else {
      return Err(not_row());
    };
    let part_li = name_text(arena, *field_li);
    let [row_name] = part_li.as_slice() else {
      return Err(not_row());
    };
    let from_li = arena.list_slice(core.from_li);
    let [from_id] = from_li else {
      return Err(not_row());
    };
    let Node::From(item) = arena.node(*from_id) else {
      return Err(not_row());
    };
    let Some(alias) = item.alias.as_ref() else {
      return Err(not_row());
    };
    if alias.name.as_str() != *row_name {
      return Err(not_row());
    }
    let FromKind::Subquery(inner_query) = &item.kind else {
      return Err(not_row());
    };
    let Stmt::Select(inner_stmt) = arena.stmt(*inner_query) else {
      return Err(not_row());
    };
    if inner_stmt.with.is_some() || inner_stmt.limit.is_some() || inner_stmt.offset.is_some() {
      return Err(not_row());
    }
    let Node::SetExpr(SetExpr::Select(inner)) = arena.node(inner_stmt.body) else {
      return Err(not_row());
    };
    if !arena.list_slice(inner.from_li).is_empty() || !select_core_is_plain(arena, inner) {
      return Err(not_row());
    }
    let mut pair_li = Vec::new();
    for &tid in arena.list_slice(inner.target_li) {
      let Node::Target(target) = arena.node(tid) else {
        continue;
      };
      if star_qualifier(arena, target.expr).is_some() {
        let Some(col_li) = self.whole_row_ref(arena, target.expr) else {
          return Err(not_row());
        };
        for col in col_li {
          let key = self.json_key(col.name.as_str())?;
          let value = self.make_expr(
            ExprNode::Column(col.slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          pair_li.push(key);
          pair_li.push(value);
        }
        continue;
      }
      let key = self.json_key(&target_name(arena, target))?;
      let value = self.bind_expr(arena, target.expr)?;
      pair_li.push(key);
      pair_li.push(value);
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(pair_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::JsonBuildObject,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::Json,
        nullable: false,
      },
    )
  }

  /// Builds one JSON object key literal.
  fn json_key(&mut self, key: &str) -> Result<ExprId> {
    let slot = self.make_slot(Slot::Literal(BoundValue::Text(String::from(key))))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: false,
      },
    )
  }

  pub(super) fn finish_coalesce(&mut self, mut value_li: Vec<ExprId>) -> Result<ExprId> {
    if value_li.is_empty() {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("coalesce").into(),
          arg_li: String::new().into(),
        },
      )));
    }
    let mut result = SqlType::Unknown;
    for expr in &value_li {
      result = common_type(result, self.ty_of(*expr).sql_type)?;
    }
    for expr in &mut value_li {
      *expr = self.cast_expr(*expr, result, CastContext::Implicit)?;
    }
    let nullable = value_li.iter().all(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(value_li);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Coalesce(range),
      ExprTy {
        sql_type: result,
        nullable,
      },
    )
  }

  pub(super) fn finish_nullif(&mut self, value_li: Vec<ExprId>) -> Result<ExprId> {
    if value_li.len() != 2 {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("nullif").into(),
          arg_li: String::new().into(),
        },
      )));
    }
    let left = value_li
      .first()
      .copied()
      .ok_or(Error::Internal("nullif left"))?;
    let right = value_li
      .get(1)
      .copied()
      .ok_or(Error::Internal("nullif right"))?;
    let (left, right, result) = self.unify_pair(left, right, CastContext::Implicit, None)?;
    self.make_expr(
      ExprNode::NullIf(left, right),
      ExprTy {
        sql_type: result,
        nullable: true,
      },
    )
  }
}

/// Whether a select core carries no clause that flattening would drop.
fn select_core_is_plain(arena: &AstArena<'_>, core: &SelectCore) -> bool {
  matches!(core.distinct, Distinct::All)
    && core.where_clause.is_none()
    && arena.list_slice(core.group_li).is_empty()
    && !core.group_distinct
    && core.having.is_none()
}
