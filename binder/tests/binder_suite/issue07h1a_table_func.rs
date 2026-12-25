//! `07h1a`: `json[b]_to_record[set]`, independent `json_each` and named arguments.

use anydb_base::{RoleId, SqlType};
use anydb_expr::ExprNode;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, PlanNode, RoleContext, SchemaSnapshot, TableFunc};

use crate::support::ctx;

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema =
    SchemaSnapshot::from_ddl("CREATE TABLE doc (id int4 PRIMARY KEY, jdoc json, jb jsonb);")?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn table_func(plan: &PlanIr) -> Option<&anydb_plan::TableFuncNode> {
  plan.node_li.iter().find_map(|node| match node {
    PlanNode::TableFunc(tf) => Some(tf.as_ref()),
    _ => None,
  })
}

#[test]
fn json_to_record_applies_the_column_definition_list() -> Result<(), Error> {
  let plan = bind("SELECT a, b FROM json_to_record('{\"a\":1,\"b\":\"x\"}') AS t(a int4, b text)")?;
  let tf = table_func(&plan).ok_or(Error::Internal("table function"))?;
  assert_eq!(tf.func, TableFunc::JsonToRecord);
  assert_eq!(tf.col_def_li.len(), 2);
  assert_eq!(tf.col_def_li[0].0.as_str(), "a");
  assert_eq!(tf.col_def_li[0].1, SqlType::Int4);
  assert_eq!(tf.col_def_li[1].0.as_str(), "b");
  assert_eq!(tf.col_def_li[1].1, SqlType::Text);
  assert_eq!(
    plan
      .output_li()
      .iter()
      .map(|col| col.sql_type)
      .collect::<Vec<_>>(),
    [SqlType::Int4, SqlType::Text]
  );
  Ok(())
}

#[test]
fn jsonb_to_recordset_requires_and_applies_the_column_list() -> Result<(), Error> {
  let plan = bind("SELECT a FROM jsonb_to_recordset('[{\"a\":1},{\"a\":2}]') AS t(a int8)")?;
  let tf = table_func(&plan).ok_or(Error::Internal("table function"))?;
  assert_eq!(tf.func, TableFunc::JsonbToRecordset);
  assert_eq!(tf.col_def_li.len(), 1);
  assert_eq!(tf.col_def_li[0].1, SqlType::Int8);

  let missing = bind("SELECT * FROM jsonb_to_record('{}') AS t");
  assert!(
    matches!(
      missing,
      Err(Error::InvalidParameter(
        "a column definition list is required for functions returning record"
      ))
    ),
    "unexpected error: {missing:?}"
  );
  Ok(())
}

#[test]
fn json_each_keeps_json_values_without_a_jsonb_cast() -> Result<(), Error> {
  let plan = bind("SELECT key, value FROM json_each('{\"b\":2}'::json)")?;
  let tf = table_func(&plan).ok_or(Error::Internal("table function"))?;
  assert_eq!(tf.func, TableFunc::JsonEach);
  assert_eq!(tf.col_len, 2);
  assert_eq!(
    plan
      .output_li()
      .iter()
      .map(|col| col.sql_type)
      .collect::<Vec<_>>(),
    [SqlType::Text, SqlType::Json]
  );
  Ok(())
}

#[test]
fn reg_array_literals_cast_to_their_catalog_types() -> Result<(), Error> {
  let plan = bind("SELECT '{public}'::regnamespace[], '{pg_class}'::regtype[]")?;
  assert_eq!(
    plan
      .output_li()
      .iter()
      .map(|col| col.sql_type)
      .collect::<Vec<_>>(),
    [SqlType::RegnamespaceArray, SqlType::RegtypeArray]
  );
  Ok(())
}

#[test]
fn builtin_named_arguments_fill_defaults_and_reject_bad_names() -> Result<(), Error> {
  let plan = bind("SELECT jsonb_strip_nulls(from_json => '{\"a\":null}'::jsonb)")?;
  let call = plan.expr_node_li.iter().find_map(|node| match node {
    ExprNode::FuncCall { arg_li, .. } => Some(arg_li.clone()),
    _ => None,
  });
  let arg_li = call.ok_or(Error::Internal("jsonb_strip_nulls call"))?;
  assert_eq!(arg_li.len(), 2);
  let default_id = *plan
    .expr_arg_li
    .get(usize::try_from(arg_li.start + 1).unwrap_or(0))
    .ok_or(Error::Internal("default argument"))?;
  assert_eq!(
    plan.expr_node_li.get(default_id.index()),
    Some(&ExprNode::Bool(false))
  );

  let unknown = bind("SELECT jsonb_strip_nulls(nope => '{}'::jsonb)");
  assert!(matches!(unknown, Err(Error::NamedArgument { .. })));

  let repeated =
    bind("SELECT jsonb_strip_nulls(from_json => '{}'::jsonb, from_json => '{}'::jsonb)");
  assert!(matches!(repeated, Err(Error::NamedArgument { .. })));

  let late_positional = bind("SELECT jsonb_set(target => '{}'::jsonb, '{a}', '1'::jsonb)");
  assert!(matches!(late_positional, Err(Error::NamedArgument { .. })));
  Ok(())
}
