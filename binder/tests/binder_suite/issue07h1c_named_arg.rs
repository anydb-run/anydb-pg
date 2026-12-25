//! `07h1c`: named-argument resolution for system functions and `LATERAL`
//! routine-backed set-returning functions.

use anydb_base::{DatabaseId, RoleId, SchemaId, SqlType, TableId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_expr::{ExprId, ExprNode};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  BoundValue, CatalogView, Error, PlanIr, PlanNode, RoleContext, SchemaMeta, SchemaSnapshot,
  SequenceMeta, Slot, TableSnapshot, ViewMeta,
};
use anydb_spi_plugin::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_spi_type::SqlType as AnydbSpiTypeSqlType;

use crate::support::ctx;

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int4);").expect("schema");
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn bind_routine(catalog: &RoutineCatalog, sql: &str) -> Result<PlanIr, Error> {
  bind_sql(catalog, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn literal_text(plan: &PlanIr, id: ExprId) -> Option<&str> {
  let node = plan.expr_node_li.get(id.index())?;
  match node {
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(text)) => Some(text.as_str()),
      _ => None,
    },
    _ => None,
  }
}

fn call_arg_li(plan: &PlanIr, name: &str) -> Option<Vec<ExprId>> {
  let mut id = plan.root();
  loop {
    match plan.node(id)? {
      PlanNode::Project { item_li, .. } => {
        let item = plan.project_item_li.get(item_li.start as usize)?;
        let node = plan.expr_node_li.get(item.expr.index())?;
        if let ExprNode::FuncCall { arg_li, .. } = node
          && plan.func_name(item.expr) == Some(name)
        {
          return plan
            .expr_arg_li
            .get(arg_li.start as usize..arg_li.end as usize)
            .map(<[ExprId]>::to_vec);
        }
        return None;
      }
      PlanNode::Filter { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => id = *input,
      _ => return None,
    }
  }
}

#[test]
fn set_config_reorder_named_arg_into_declared_slot() -> Result<(), Error> {
  let plan = bind("SELECT set_config(is_local => true, new_value => '1', setting_name => 'x')")?;
  let arg_li = call_arg_li(&plan, "set_config").ok_or(Error::Internal("set_config call"))?;
  assert_eq!(arg_li.len(), 3);
  assert_eq!(literal_text(&plan, arg_li[0]), Some("x"));
  assert_eq!(literal_text(&plan, arg_li[1]), Some("1"));
  assert_eq!(
    plan.expr_node_li.get(arg_li[2].index()),
    Some(&ExprNode::Bool(true))
  );
  assert_eq!(
    arg_li
      .iter()
      .map(|arg| plan.expr_ty(*arg).sql_type)
      .collect::<Vec<_>>(),
    [SqlType::Text, SqlType::Text, SqlType::Bool]
  );
  Ok(())
}

#[test]
fn system_function_named_arg_validate_name_and_default() -> Result<(), Error> {
  // `current_setting` fills its `missing_ok` default in the host when the
  // caller omits the trailing parameter.
  let cur = bind("SELECT current_setting(setting_name => 'work_mem')")?;
  assert_eq!(cur.output_li().len(), 1);
  assert_eq!(cur.output_li()[0].sql_type, SqlType::Text);
  for sql in [
    "SELECT set_config(nope => 'v', setting_name => 'x', new_value => '1')",
    "SELECT set_config(setting_name => 'x', setting_name => 'y', new_value => '1')",
    "SELECT set_config(setting_name => 'x', '1', true)",
    "SELECT current_setting(missing_ok => true)",
  ] {
    assert!(
      matches!(bind(sql), Err(Error::NamedArgument { .. })),
      "{sql}"
    );
  }
  // `set_config` declares three required parameters, so omitting `is_local`
  // is not a valid call.
  assert!(matches!(
    bind("SELECT set_config(setting_name => 'x', new_value => '1')"),
    Err(Error::UndefinedFunction { .. })
  ));
  // A trailing parameter with an overload default may be omitted by name.
  for (sql, expected_ty) in [
    (
      "SELECT pg_relation_size(relation => 'public.t')",
      SqlType::Int8,
    ),
    (
      "SELECT has_database_privilege(database => 'anydb', privilege => 'connect')",
      SqlType::Bool,
    ),
    (
      "SELECT has_database_privilege(user => 'alice', database => 'anydb', privilege => 'connect')",
      SqlType::Bool,
    ),
  ] {
    let plan = bind(sql)?;
    assert_eq!(plan.output_li().len(), 1, "{sql}");
    assert_eq!(plan.output_li()[0].sql_type, expected_ty, "{sql}");
  }
  Ok(())
}

#[test]
fn builtin_srf_fill_omitted_trailing_default() -> Result<(), Error> {
  // `generate_series` defaults `step` at runtime, so a named call may omit it
  // while still reordering the parameters it does pass.
  let plan = bind("SELECT * FROM generate_series(stop => 3, start => 1)")?;
  let tf = plan
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::TableFunc(tf) => Some(tf),
      _ => None,
    })
    .ok_or(Error::Internal("table function"))?;
  assert_eq!(tf.arg_li.end - tf.arg_li.start, 2);
  // `stop` is required, so omitting it cannot fall back to a default.
  assert!(matches!(
    bind("SELECT * FROM generate_series(start => 1, step => 2)"),
    Err(Error::UndefinedFunction { .. })
  ));
  Ok(())
}

#[test]
fn vector_subscript_keep_declared_element_type() -> Result<(), Error> {
  // A parenthesized cast keeps the subscript on the vector value; a bare
  // `::int2vector[0]` is parsed as an array-dimension suffix by the type-name
  // grammar.
  for (sql, ty) in [
    ("SELECT ('1 2'::int2vector)[0]", SqlType::Int2),
    ("SELECT ('25 23'::oidvector)[0]", SqlType::Oid),
  ] {
    let plan = bind(sql)?;
    assert_eq!(plan.output_li()[0].sql_type, ty, "{sql}");
  }
  Ok(())
}

/// Binder catalog exposing one routine-backed set-returning function.
struct RoutineCatalog {
  base: SchemaSnapshot,
}

impl CatalogView for RoutineCatalog {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.base.database_by_id(db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.base.database_by_name(name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self.base.schema_by_name(db_id, name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self.base.schema_by_id(schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.base.table_by_name(schema_id, name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self.base.table_by_id(table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self.base.view_by_name(schema_id, name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self.base.sequence_by_name(schema_id, name)
  }

  fn func_arg_name_li(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_cnt: usize,
  ) -> Option<Vec<String>> {
    if name.eq_ignore_ascii_case("set_func")
      && arg_cnt <= 2
      && schema.is_none_or(|schema| schema.eq_ignore_ascii_case("s"))
    {
      return Some(vec![String::from("a"), String::from("b")]);
    }
    None
  }

  fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    if !name.eq_ignore_ascii_case("set_func")
      || arg_ty_li.len() != 2
      || schema.is_some_and(|schema| !schema.eq_ignore_ascii_case("s"))
    {
      return None;
    }
    Some(PluginFuncDef::static_set(
      "set_func",
      &[AnydbSpiTypeSqlType::Int4, AnydbSpiTypeSqlType::Int4],
      AnydbSpiTypeSqlType::Int4,
      &[],
    ))
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self.base.enum_by_name(schema_id, name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self.base.enum_by_oid(oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    self.base.is_role_member(user, target_role)
  }

  fn plugin_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }

  fn plugin_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }
}

#[test]
fn lateral_set_returning_routine_reorder_named_arg() -> Result<(), Error> {
  let catalog = RoutineCatalog {
    base: SchemaSnapshot::from_ddl("CREATE SCHEMA s; CREATE TABLE public.t (id int4);")?,
  };
  let plan = bind_routine(
    &catalog,
    "SELECT id, set_func FROM public.t, LATERAL s.set_func(\"b\" := 2, \"a\" := 1)",
  )?;
  let tf = plan
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::TableFunc(tf) => Some(tf),
      _ => None,
    })
    .ok_or(Error::Internal("table function"))?;
  let arg_li = plan
    .expr_ref_li
    .get(tf.arg_li.start as usize..tf.arg_li.end as usize)
    .ok_or(Error::Internal("table function arguments"))?;
  assert_eq!(arg_li.len(), 2);
  assert_eq!(
    plan.expr_node_li.get(arg_li[0].index()),
    Some(&ExprNode::Int4(1))
  );
  assert_eq!(
    plan.expr_node_li.get(arg_li[1].index()),
    Some(&ExprNode::Int4(2))
  );
  Ok(())
}

#[test]
fn lateral_set_returning_routine_reject_bad_name() -> Result<(), Error> {
  let catalog = RoutineCatalog {
    base: SchemaSnapshot::from_ddl("CREATE SCHEMA s; CREATE TABLE public.t (id int4);")?,
  };
  for sql in [
    "SELECT * FROM public.t, LATERAL s.set_func(\"nope\" := 2, \"a\" := 1)",
    "SELECT * FROM public.t, LATERAL s.set_func(\"a\" := 1, \"a\" := 2)",
    "SELECT * FROM public.t, LATERAL s.set_func(\"a\" := 1, 2)",
  ] {
    assert!(
      matches!(
        bind_routine(&catalog, sql),
        Err(Error::NamedArgument { .. })
      ),
      "{sql}"
    );
  }
  Ok(())
}
