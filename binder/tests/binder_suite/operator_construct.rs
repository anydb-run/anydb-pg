//! `OPERATOR(schema.op)` and polymorphic array element binding.

use anydb_base::{RoleId, SqlType};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, RoleContext, SchemaSnapshot};

use crate::support::ctx;

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int8, note text);")?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn has_binary(plan: &PlanIr, want: BinaryOp) -> bool {
  plan
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::Binary { op, .. } if *op == want))
}

fn has_not(plan: &PlanIr) -> bool {
  plan
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::Not(_)))
}

#[test]
fn operator_construct_binds_pg_catalog_spellings() -> Result<(), Error> {
  for sql in [
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~~) 'a%'",
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~~*) 'a%'",
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~) '^a'",
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~*) '^a'",
    "SELECT note OPERATOR(pg_catalog.||) note FROM t",
    "SELECT id FROM t WHERE id OPERATOR(pg_catalog.=) 1",
  ] {
    bind(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
  }
  Ok(())
}

#[test]
fn negated_operator_construct_adds_not() -> Result<(), Error> {
  let like = bind("SELECT id FROM t WHERE note OPERATOR(pg_catalog.~~) 'a%'")?;
  assert!(has_binary(&like, BinaryOp::Like));
  assert!(!has_not(&like));

  let not_like = bind("SELECT id FROM t WHERE note OPERATOR(pg_catalog.!~~) 'a%'")?;
  assert!(has_binary(&not_like, BinaryOp::Like));
  assert!(has_not(&not_like));

  let regex = bind("SELECT id FROM t WHERE note OPERATOR(pg_catalog.!~) '^a'")?;
  assert!(has_binary(&regex, BinaryOp::RegexMatch));
  assert!(has_not(&regex));
  Ok(())
}

#[test]
fn array_constructor_reports_concrete_element_type() -> Result<(), Error> {
  for (sql, want) in [
    ("SELECT ARRAY[1, 2, 3]", SqlType::Int4Array),
    ("SELECT ARRAY[1::int8, 2::int8]", SqlType::Int8Array),
    ("SELECT ARRAY['a', 'b']", SqlType::TextArray),
    ("SELECT ARRAY[true, false]", SqlType::BoolArray),
    ("SELECT ARRAY[1.5, 2.5]", SqlType::NumericArray),
  ] {
    let plan = bind(sql)?;
    let out = plan.output_li().first().expect("one output column");
    assert_eq!(out.sql_type, want, "{sql}");
  }
  Ok(())
}

#[test]
fn current_schemas_subscript_is_usable_as_text() -> Result<(), Error> {
  bind("SELECT replace((current_schemas(true))[1], 'pg_temp_', 'x')")?;
  bind("SELECT (current_schemas(true))[1] = 'public'")?;
  Ok(())
}
