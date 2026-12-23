//! Set-returning functions in `FROM`.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprNode};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, PlanNode, ProjectItem, TableFunc, TableFuncNode},
};
use hipstr::LocalHipStr;

use super::{
  super::expr::order_named_arg, Binder, BoundColumn, FromOut, RelationBinding, ResolvedRelation,
  name_text,
};
use crate::binder::to_base_ty;

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_table_func_from(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    ordinality: bool,
  ) -> Result<FromOut> {
    // Arguments may reference an enclosing FROM item, which makes the whole
    // function lateral. Track that usage independently of the outer counter.
    let saved = self.uses_outer;
    self.uses_outer = false;
    let result = self.bind_table_func_inner(arena, expr, ordinality);
    let uses_outer = self.uses_outer;
    self.uses_outer = saved || uses_outer;
    result.map(|mut out| {
      out.uses_outer = uses_outer;
      out
    })
  }

  fn bind_table_func_inner(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    ordinality: bool,
  ) -> Result<FromOut> {
    let (schema_opt, name, raw_arg_li) = match arena.expr(expr) {
      Expr::Func { name, arg_li, .. } => {
        let part_li = name_text(arena, *name);
        let schema_opt = if part_li.len() >= 2 {
          part_li
            .get(part_li.len() - 2)
            .map(|s| s.to_ascii_lowercase())
        } else {
          None
        };
        let fn_name = part_li
          .last()
          .map(|name| name.to_ascii_lowercase())
          .unwrap_or_default();
        (schema_opt, fn_name, *arg_li)
      }
      _ => return Err(Error::Unsupported("set-returning function")),
    };
    let builtin_tf = schema_opt
      .as_deref()
      .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("public"));
    // PostgreSQL exposes certain system views as zero-argument set-returning
    // functions (`pg_show_all_settings()` -> `pg_settings`,
    // `pg_available_extensions()` -> `pg_available_extensions`); bind those
    // directly to the underlying system view so both introspection styles
    // observe identical columns and rows.
    if builtin_tf
      && arena.list_slice(raw_arg_li).is_empty()
      && let Some(view_name) = sysview_table_func(&name)
    {
      let part_li = vec![view_name];
      let relation = self.resolve_relation(&part_li)?;
      return match self.relation_of(&relation)? {
        ResolvedRelation::Virtual(table) => self.scan_sys_view(&table),
        ResolvedRelation::View(view) => self.scan_view(view),
        ResolvedRelation::Table(_) => Err(Error::UndefinedTable {
          name: String::from(view_name).into(),
        }),
      };
    }
    let func = match name.as_str() {
      "unnest" if builtin_tf => TableFunc::Unnest,
      "generate_series" if builtin_tf => TableFunc::GenerateSeries,
      "generate_subscripts" if builtin_tf => TableFunc::GenerateSubscripts,
      "jsonb_each" if builtin_tf => TableFunc::JsonbEach,
      "json_each" if builtin_tf => TableFunc::JsonEach,
      "jsonb_each_text" | "json_each_text" if builtin_tf => TableFunc::JsonbEachText,
      "jsonb_array_elements" | "json_array_elements" if builtin_tf => TableFunc::JsonbArrayElements,
      "jsonb_array_elements_text" | "json_array_elements_text" if builtin_tf => {
        TableFunc::JsonbArrayElementsText
      }
      "jsonb_object_keys" | "json_object_keys" if builtin_tf => TableFunc::JsonbObjectKeys,
      "json_to_record" if builtin_tf => TableFunc::JsonToRecord,
      "json_to_recordset" if builtin_tf => TableFunc::JsonToRecordset,
      "jsonb_to_record" if builtin_tf => TableFunc::JsonbToRecord,
      "jsonb_to_recordset" if builtin_tf => TableFunc::JsonbToRecordset,
      _ => TableFunc::ExtSrf,
    };
    // User-defined and extension routines declare their parameter names in the
    // catalog; only built-in table functions use the static table below. This
    // keeps `schema.func("b" := 2, "a" := 1)` in `LATERAL` from binding the
    // named values in lexical order.
    let catalog_name_li = if func == TableFunc::ExtSrf {
      self.catalog.func_arg_name_li(
        schema_opt.as_deref(),
        &name,
        arena.list_slice(raw_arg_li).len(),
      )
    } else {
      None
    };
    let catalog_ref_li: Vec<&str> = catalog_name_li
      .as_ref()
      .map(|name_li| name_li.iter().map(String::as_str).collect())
      .unwrap_or_default();
    let name_ref_li = if catalog_name_li.is_some() {
      catalog_ref_li.as_slice()
    } else {
      table_func_arg_name_li(&name)
    };
    let order_li = order_named_arg(arena, raw_arg_li, name_ref_li, &name)?;
    let mut arg_id_li = Vec::with_capacity(order_li.len());
    let last_supplied = order_li.iter().rposition(Option::is_some);
    for (index, slot) in order_li.into_iter().enumerate() {
      let Some(node_id) = slot else {
        // A built-in table function may omit trailing parameters it defaults
        // itself (`generate_series` step); a routine-backed SRF keeps the
        // omission an error because its defaults are not exposed to the binder.
        if func != TableFunc::ExtSrf && last_supplied.is_none_or(|last| index > last) {
          continue;
        }
        return Err(Error::UndefinedFunction(Box::new(
          anydb_plan::UndefinedFunctionError {
            name: name.clone().into(),
            arg_li: self.arg_name_li(arena, raw_arg_li).into(),
          },
        )));
      };
      match arena.node(node_id) {
        Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(node_id.0))?),
        Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
        _ => {}
      }
    }
    // The `json` variants share the `jsonb` evaluation path: PostgreSQL's
    // `json_each`, `json_each_text` and `json_object_keys` accept both spellings
    // because `json` is implicitly castable to `jsonb`.
    if matches!(name.as_str(), "json_each_text" | "json_object_keys")
      && let Some(arg) = arg_id_li.first_mut()
    {
      *arg = self.cast_expr(*arg, SqlType::Jsonb, CastContext::Assignment)?;
    }
    // A zero-based catalog vector satisfies an `anyarray` parameter through
    // an implicit array cast, so the executor expands real elements.
    if matches!(func, TableFunc::Unnest | TableFunc::GenerateSubscripts) {
      // A catalog vector is array-like; every argument needs the packed array
      // form so a multi-argument `unnest` expands each one independently.
      for arg in &mut arg_id_li {
        let arg_ty = self.ty_of(*arg).sql_type;
        if matches!(arg_ty, SqlType::Int2Vector | SqlType::OidVector) {
          *arg = self.cast_expr(*arg, arg_ty.array_of(), CastContext::Implicit)?;
        }
      }
    }
    let ext_def = if func == TableFunc::ExtSrf {
      let arg_ty_li: Vec<SqlType> = arg_id_li
        .iter()
        .map(|arg| self.ty_of(*arg).sql_type)
        .collect();
      let Some(def) = self
        .resolve_plugin_func(schema_opt.as_deref(), &name, &arg_ty_li)
        .filter(|d| d.returns_set)
      else {
        return self.bind_scalar_from(arena, expr, &name, ordinality);
      };
      let fixed = def.arg_ty_li.len();
      if arg_id_li.len() < fixed || (!def.variadic && arg_id_li.len() > fixed) {
        return Err(Error::UndefinedFunction(Box::new(
          anydb_plan::UndefinedFunctionError {
            name: name.into(),
            arg_li: String::new().into(),
          },
        )));
      }
      for (index, &raw_target) in def.arg_ty_li.iter().enumerate() {
        let target = to_base_ty(raw_target);
        if let Some(arg) = arg_id_li.get_mut(index)
          && !matches!(
            target,
            SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
          )
        {
          *arg = self.cast_expr(*arg, target, CastContext::Implicit)?;
        }
      }
      Some(def)
    } else {
      None
    };
    let arg_ty_li: Vec<SqlType> = arg_id_li
      .iter()
      .map(|arg| self.ty_of(*arg).sql_type)
      .collect();
    let start = self.plan.mark_expr_ref();
    let arg_cnt = arg_id_li.len();
    for arg in arg_id_li {
      self.plan.push_expr_ref(arg)?;
    }
    let arg_li = self.plan.range_tail(start)?;
    let mut col_li = Vec::new();
    if let Some(def) = &ext_def {
      if !def.out_col_li.is_empty() {
        for (idx, col) in def.out_col_li.iter().enumerate() {
          col_li.push(BoundColumn {
            name: LocalHipStr::from(col.name.as_ref()),
            sql_type: to_base_ty(col.ty),
            typmod: -1,
            nullable: true,
            slot: u32::try_from(idx).unwrap_or(u32::MAX),
            hidden: false,
            system: false,
            elem_type: None,
            enum_type_oid: None,
            record_key: 0,
          });
        }
      } else {
        col_li.push(BoundColumn {
          name: LocalHipStr::from(name.as_str()),
          sql_type: to_base_ty(def.ret_ty),
          typmod: -1,
          nullable: true,
          slot: 0,
          hidden: false,
          system: false,
          elem_type: None,
          enum_type_oid: None,
          record_key: 0,
        });
      }
    } else if func == TableFunc::JsonEach {
      col_li.push(BoundColumn {
        name: LocalHipStr::from("key"),
        sql_type: SqlType::Text,
        typmod: -1,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
      col_li.push(BoundColumn {
        name: LocalHipStr::from("value"),
        sql_type: SqlType::Json,
        typmod: -1,
        nullable: true,
        slot: 1,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    } else if matches!(
      func,
      TableFunc::JsonToRecord
        | TableFunc::JsonToRecordset
        | TableFunc::JsonbToRecord
        | TableFunc::JsonbToRecordset
    ) {
      // The mandatory column definition list replaces this placeholder during
      // alias application.
      col_li.push(BoundColumn {
        name: LocalHipStr::from(name.as_str()),
        sql_type: SqlType::Record,
        typmod: -1,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    } else if matches!(func, TableFunc::JsonbEach | TableFunc::JsonbEachText) {
      let value_ty = if func == TableFunc::JsonbEachText {
        SqlType::Text
      } else {
        SqlType::Jsonb
      };
      col_li.push(BoundColumn {
        name: LocalHipStr::from("key"),
        sql_type: SqlType::Text,
        typmod: -1,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
      col_li.push(BoundColumn {
        name: LocalHipStr::from("value"),
        sql_type: value_ty,
        typmod: -1,
        nullable: true,
        slot: 1,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    } else if matches!(
      func,
      TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText
    ) {
      let value_ty = if func == TableFunc::JsonbArrayElementsText {
        SqlType::Text
      } else {
        SqlType::Jsonb
      };
      col_li.push(BoundColumn {
        name: LocalHipStr::from("value"),
        sql_type: value_ty,
        typmod: -1,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    } else if func == TableFunc::JsonbObjectKeys {
      col_li.push(BoundColumn {
        name: LocalHipStr::from("jsonb_object_keys"),
        sql_type: SqlType::Text,
        typmod: -1,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    } else if func == TableFunc::Unnest {
      for index in 0..arg_cnt.max(1) {
        let elem_ty = arg_ty_li
          .get(index)
          .and_then(|ty| ty.array_element())
          .unwrap_or(SqlType::Text);
        col_li.push(BoundColumn {
          name: LocalHipStr::from(if index == 0 {
            String::from("unnest")
          } else {
            format!("unnest{}", index + 1)
          }),
          sql_type: elem_ty,
          typmod: -1,
          nullable: true,
          slot: u32::try_from(index).unwrap_or(u32::MAX),
          hidden: false,
          system: false,
          elem_type: None,
          enum_type_oid: None,
          record_key: 0,
        });
      }
    } else if func == TableFunc::GenerateSubscripts {
      col_li.push(BoundColumn {
        name: LocalHipStr::from("generate_subscripts"),
        sql_type: SqlType::Int4,
        typmod: -1,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    } else if func == TableFunc::GenerateSeries {
      // `generate_series` keeps the argument domain: timestamps stay
      // timestamps, numerics stay numeric and everything else is a bigint.
      let out_ty = match arg_ty_li.first().copied() {
        Some(SqlType::Timestamp) => SqlType::Timestamp,
        Some(SqlType::TimestampTz) | Some(SqlType::Date) => SqlType::TimestampTz,
        Some(SqlType::Numeric) => SqlType::Numeric,
        Some(SqlType::Float4) => SqlType::Float4,
        Some(SqlType::Float8) => SqlType::Float8,
        _ => SqlType::Int8,
      };
      col_li.push(BoundColumn {
        name: LocalHipStr::from("generate_series"),
        sql_type: out_ty,
        typmod: -1,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    } else {
      for index in 0..arg_cnt.max(1) {
        col_li.push(BoundColumn {
          name: LocalHipStr::from(if index == 0 {
            String::from(name.as_str())
          } else {
            format!("{name}{}", index + 1)
          }),
          sql_type: SqlType::Text,
          typmod: -1,
          nullable: true,
          slot: u32::try_from(index).unwrap_or(u32::MAX),
          hidden: false,
          system: false,
          elem_type: None,
          enum_type_oid: None,
          record_key: 0,
        });
      }
    }
    if ordinality {
      let slot = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from("ordinality")),
        sql_type: SqlType::Int8,
        typmod: -1,
        nullable: false,
        slot,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    let plan = self.make_node(PlanNode::TableFunc(Box::new(TableFuncNode {
      func,
      ext_func_name: ext_def.as_ref().map(|d| LocalHipStr::from(d.name.as_ref())),
      arg_li,
      ordinality,
      col_len,
      col_def_li: Vec::new(),
    })))?;
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(name.as_str()),
        table_name: Some(String::from(name.as_str())),
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  fn bind_scalar_from(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    name: &str,
    ordinality: bool,
  ) -> Result<FromOut> {
    let scalar_expr = self.bind_expr(arena, expr)?;
    let ty = self.ty_of(scalar_expr);
    let col_name_id = self.make_name(name)?;
    let single = self.make_node(PlanNode::SingleRow)?;
    let item_start = self.plan.mark_project_item();
    self.plan.push_project_item(ProjectItem {
      expr: scalar_expr,
      name_id: col_name_id,
    })?;
    let mut col_li = vec![BoundColumn {
      name: LocalHipStr::from(name),
      sql_type: ty.sql_type,
      typmod: self.expr_typmod(scalar_expr),
      nullable: ty.nullable,
      slot: 0,
      hidden: false,
      system: false,
      elem_type: None,
      enum_type_oid: None,
      record_key: 0,
    }];
    if ordinality {
      let ord_expr = self.make_expr(
        ExprNode::Int8(1),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )?;
      let ord_name = self.make_name("ordinality")?;
      self.plan.push_project_item(ProjectItem {
        expr: ord_expr,
        name_id: ord_name,
      })?;
      col_li.push(BoundColumn {
        name: LocalHipStr::from("ordinality"),
        sql_type: SqlType::Int8,
        typmod: -1,
        nullable: false,
        slot: 1,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    }
    let item_li = self.plan.project_range_tail(item_start)?;
    let mut plan = self.make_node(PlanNode::Project {
      input: single,
      item_li,
    })?;
    let record_key = self.expr_record_key(scalar_expr);
    if self.plan.as_ref().is_set_returning(scalar_expr) && record_key != 0 {
      let field_li = self
        .record_field_li(record_key)
        .ok_or(Error::Internal(
          "record fields missing for set-returning function",
        ))?
        .to_vec();
      let col_ref = self.make_expr(
        ExprNode::Column(0),
        ExprTy {
          sql_type: ty.sql_type,
          nullable: ty.nullable,
        },
      )?;
      let outer_start = self.plan.mark_project_item();
      col_li.clear();
      for (idx, field) in field_li.into_iter().enumerate() {
        let field_expr = self.make_record_field(col_ref, idx, field.sql_type, field.nullable)?;
        let field_name_id = self.make_name(field.name.as_str())?;
        self.plan.push_project_item(ProjectItem {
          expr: field_expr,
          name_id: field_name_id,
        })?;
        col_li.push(BoundColumn {
          name: field.name,
          sql_type: field.sql_type,
          typmod: -1,
          nullable: field.nullable,
          slot: u32::try_from(idx).unwrap_or(u32::MAX),
          hidden: false,
          system: false,
          elem_type: None,
          enum_type_oid: None,
          record_key: 0,
        });
      }
      if ordinality {
        let ord_ref = self.make_expr(
          ExprNode::Column(1),
          ExprTy {
            sql_type: SqlType::Int8,
            nullable: false,
          },
        )?;
        let ord_name = self.make_name("ordinality")?;
        self.plan.push_project_item(ProjectItem {
          expr: ord_ref,
          name_id: ord_name,
        })?;
        col_li.push(BoundColumn {
          name: LocalHipStr::from("ordinality"),
          sql_type: SqlType::Int8,
          typmod: -1,
          nullable: false,
          slot: u32::try_from(col_li.len()).unwrap_or(u32::MAX),
          hidden: false,
          system: false,
          elem_type: None,
          enum_type_oid: None,
          record_key: 0,
        });
      }
      let outer_li = self.plan.project_range_tail(outer_start)?;
      plan = self.make_node(PlanNode::Project {
        input: plan,
        item_li: outer_li,
      })?;
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(name),
        table_name: Some(String::from(name)),
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  pub(super) fn bind_rows_from(
    &mut self,
    arena: &AstArena<'_>,
    list: NodeList,
    ordinality: bool,
  ) -> Result<FromOut> {
    let start = self.plan.mark_expr_ref();
    let mut arg_cnt = 0;
    for &item_id in arena.list_slice(list) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        let arg = self.bind_expr(arena, ExprAstId(item_id.0))?;
        self.plan.push_expr_ref(arg)?;
        arg_cnt += 1;
      }
    }
    let arg_li = self.plan.range_tail(start)?;
    let plan = self.make_node(PlanNode::TableFunc(Box::new(TableFuncNode {
      func: TableFunc::RowsFrom,
      ext_func_name: None,
      arg_li,
      ordinality,
      col_len: arg_cnt + u32::from(ordinality),
      col_def_li: Vec::new(),
    })))?;
    let mut col_li = Vec::new();
    for index in 0..arg_cnt.max(1) {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(format!("column{}", index + 1)),
        sql_type: SqlType::Text,
        typmod: -1,
        nullable: true,
        slot: index,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    }
    if ordinality {
      let slot = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from("ordinality")),
        sql_type: SqlType::Int8,
        typmod: -1,
        nullable: false,
        slot,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from("rows_from"),
        table_name: None,
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }
}

/// Declared argument names of the built-in table functions.
fn table_func_arg_name_li(name: &str) -> &'static [&'static str] {
  match name {
    "aclexplode" => &["acl"],
    "generate_series" => &["start", "stop", "step"],
    "generate_subscripts" => &["array", "dim"],
    "unnest" => &["anyarray"],
    "json_each"
    | "json_each_text"
    | "jsonb_each"
    | "jsonb_each_text"
    | "json_object_keys"
    | "jsonb_object_keys"
    | "jsonb_array_elements"
    | "jsonb_array_elements_text"
    | "json_array_elements"
    | "json_array_elements_text"
    | "json_to_record"
    | "json_to_recordset"
    | "jsonb_to_record"
    | "jsonb_to_recordset" => &["from_json"],
    _ => &[],
  }
}

/// System view backing a zero-argument catalog set-returning function.
fn sysview_table_func(name: &str) -> Option<&'static str> {
  match name {
    "pg_show_all_settings" => Some("pg_settings"),
    "pg_available_extensions" => Some("pg_available_extensions"),
    _ => None,
  }
}
