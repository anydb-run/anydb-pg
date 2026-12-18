//! Issue 07e: Listmonk-driven front-end shapes.

use anydb_base::{RoleId, SqlType};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, RoleContext, SchemaSnapshot};

use crate::support::ctx;

fn schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');\
     CREATE TABLE t (a int4, b int4, v int4);\
     CREATE TABLE u (id int4 PRIMARY KEY);",
  )
}

fn bind(sql: &str) -> Result<PlanIr, Error> {
  bind_sql(&schema()?, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn func_cnt(plan: &PlanIr, id: FuncId) -> usize {
  plan
    .expr_node_li
    .iter()
    .filter(|node| matches!(node, ExprNode::FuncCall { id: found, .. } if *found == id))
    .count()
}

fn coalesce_cnt(plan: &PlanIr) -> usize {
  plan
    .expr_node_li
    .iter()
    .filter(|node| matches!(node, ExprNode::Coalesce(_)))
    .count()
}

#[test]
fn enum_range_folds_into_text_array() -> Result<(), Error> {
  let plan = bind("SELECT enum_range(NULL::mood)::TEXT[]")?;
  assert_eq!(plan.output_li()[0].sql_type, SqlType::TextArray);
  assert_eq!(func_cnt(&plan, FuncId::ArrayMake), 1);
  Ok(())
}

#[test]
fn tuple_any_over_unnest_cross_product_uses_array_any() -> Result<(), Error> {
  let plan = bind(
    "SELECT * FROM t WHERE (a, b) = ANY(\
       SELECT x, y FROM UNNEST(ARRAY[1, 2]) AS x, UNNEST(ARRAY[3, 4]) AS y)",
  )?;
  assert_eq!(func_cnt(&plan, FuncId::ArrayAnyOp), 2);
  Ok(())
}

#[test]
fn qualified_cross_product_targets_keep_their_unnest_order() -> Result<(), Error> {
  let plan = bind(
    "SELECT * FROM t WHERE (a, b) = ANY(\
       SELECT ax.x, bx.x FROM UNNEST(ARRAY[1, 2]) ax(x), UNNEST(ARRAY[3, 4]) bx(x))",
  )?;
  assert_eq!(func_cnt(&plan, FuncId::ArrayAnyOp), 2);
  Ok(())
}

#[test]
fn reversed_qualified_cross_product_targets_are_not_rewritten() -> Result<(), Error> {
  let plan = bind(
    "SELECT * FROM t WHERE (b, a) = ANY(\
       SELECT bx.x, ax.x FROM UNNEST(ARRAY[1, 2]) ax(x), UNNEST(ARRAY[3, 4]) bx(x))",
  )?;
  assert_eq!(func_cnt(&plan, FuncId::ArrayAnyOp), 0);
  Ok(())
}

#[test]
fn nullable_cross_product_arrays_are_coalesced_to_empty() -> Result<(), Error> {
  let plan = bind(
    "SELECT * FROM t WHERE (a, b) = ANY(\
       SELECT ax.x, bx.x FROM UNNEST($1::INT[]) ax(x), UNNEST($2::INT[]) bx(x))",
  )?;
  assert_eq!(func_cnt(&plan, FuncId::ArrayAnyOp), 2);
  assert_eq!(coalesce_cnt(&plan), 2);
  Ok(())
}

#[test]
fn ordinality_unnest_is_not_a_plain_cross_product() -> Result<(), Error> {
  let plan = bind(
    "SELECT * FROM t WHERE (a, b) = ANY(\
       SELECT ax.x, bx.x FROM UNNEST(ARRAY[1, 2]) WITH ORDINALITY ax(x, n), \
       UNNEST(ARRAY[3, 4]) bx(x))",
  )?;
  assert_eq!(func_cnt(&plan, FuncId::ArrayAnyOp), 0);
  Ok(())
}

#[test]
fn parameter_pair_defers_type_until_a_typed_column_constrains_it() -> Result<(), Error> {
  let plan = bind("SELECT $1 = $2, a = $1 FROM t")?;
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Int4);
  assert_eq!(plan.param_li()[1].sql_type, SqlType::Text);
  Ok(())
}

#[test]
fn insert_select_parameter_takes_the_target_type() -> Result<(), Error> {
  let plan = bind("INSERT INTO u (id) (SELECT $1)")?;
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Int4);
  Ok(())
}

#[test]
fn scalar_comparison_parameters_default_to_text() -> Result<(), Error> {
  let plan = bind("SELECT $1 = $2")?;
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Text);
  assert_eq!(plan.param_li()[1].sql_type, SqlType::Text);
  Ok(())
}

#[test]
fn update_assignment_scalar_subquery_binds() -> Result<(), Error> {
  let plan = bind("UPDATE t SET v = (SELECT count(*) FROM u) WHERE a = $1")?;
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Int4);
  Ok(())
}
