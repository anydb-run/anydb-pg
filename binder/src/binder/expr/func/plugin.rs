use anydb_pg_sysview::{ANYDB_SCHEMA, CRON_SCHEMA, is_system_schema};

use super::*;
use crate::binder::to_base_ty;

impl<C: CatalogView> Binder<'_, C> {
  #[inline(never)]
  pub(in super::super) fn finish_plugin_func(
    &mut self,
    arena: &AstArena<'_>,
    call: PluginFuncCall<'_>,
    mut arg_id_li: Vec<ExprId>,
  ) -> Result<ExprId> {
    let PluginFuncCall {
      schema_name,
      func_name,
      name_li,
      arg_li,
    } = call;
    let arg_ty_li: Vec<SqlType> = arg_id_li
      .iter()
      .map(|expr| self.ty_of(*expr).sql_type)
      .collect();
    let Some(plugin_fn) = self.resolve_plugin_func(schema_name.as_deref(), &func_name, &arg_ty_li)
    else {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: if schema_name.is_some() {
            name_li.join(".")
          } else {
            func_name
          }
          .into(),
          arg_li: arg_str.into(),
        },
      )));
    };
    let fixed = plugin_fn.arg_ty_li.len();
    if arg_id_li.len() < fixed || (!plugin_fn.variadic && arg_id_li.len() > fixed) {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: func_name.into(),
          arg_li: arg_str.into(),
        },
      )));
    }
      for (index, &raw_target) in plugin_fn.arg_ty_li.iter().enumerate() {
      let target = to_base_ty(raw_target);
      if let Some(expr) = arg_id_li.get_mut(index)
        && !is_any(target)
      {
        *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
      }
    }
    let raw_ret_ty = to_base_ty(plugin_fn.ret_ty);
    let ret = if plugin_fn.out_col_li.len() > 1 {
      SqlType::Record
    } else if plugin_fn.out_col_li.len() == 1 && raw_ret_ty != SqlType::Record {
      to_base_ty(plugin_fn.out_col_li[0].ty)
    } else if is_any(raw_ret_ty) {
      arg_id_li
        .first()
        .map(|expr| self.ty_of(*expr).sql_type)
        .unwrap_or(SqlType::Text)
    } else {
      raw_ret_ty
    };
    let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: range,
      },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.canonicalize(node, &plugin_fn.name)?;
    self.attach_set_returning(node, &plugin_fn)?;
    Ok(node)
  }

  /// Resolves a plugin or user SQL function respecting `schema` and `search_path`.
  pub(crate) fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    if let Some(schema) = schema {
      return self
        .catalog
        .resolve_plugin_func(Some(schema), name, arg_ty_li);
    }
    for entry in &self.ctx.search_path {
      let raw = entry.as_str();
      let candidate = if raw == "\"$user\"" || raw == "$user" {
        let user = self.ctx.user_name.as_str();
        if is_system_schema(user)
          || user.eq_ignore_ascii_case(ANYDB_SCHEMA)
          || user.eq_ignore_ascii_case(CRON_SCHEMA)
        {
          continue;
        }
        user
      } else {
        raw
      };
      if let Some(found) = self
        .catalog
        .resolve_plugin_func(Some(candidate), name, arg_ty_li)
      {
        return Some(found);
      }
    }
    self.catalog.resolve_plugin_func(None, name, arg_ty_li)
  }
}
