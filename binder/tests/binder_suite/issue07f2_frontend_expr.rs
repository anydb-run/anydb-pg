//! Issue 07f2: JSON/array operators, parser fixes and expression type
//! inference for the shared PG front end.

use anydb_base::{RoleId, SqlType};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{BoundValue, Error, PlanIr, RoleContext, SchemaSnapshot, Slot};

use crate::support::{ctx, func_call, out_type};

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE win (id int4 PRIMARY KEY, v int4);\
     CREATE TABLE big (id int4, v int8);\
     CREATE TABLE jb (id int8, doc jsonb, jdoc json, arr int4[]);",
  )?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn arg_literal_text(plan: &PlanIr, index: u32) -> Option<&str> {
  let id = *plan.expr_arg_li.get(index as usize)?;
  let ExprNode::Param(slot) = plan.expr_node_li.get(id.index())? else {
    return None;
  };
  match plan.slot_li.get(*slot as usize)? {
    Slot::Literal(BoundValue::Text(text)) => Some(text.as_str()),
    _ => None,
  }
}

#[test]
fn json_and_array_operators_keep_their_result_types() -> Result<(), Error> {
  for (sql, expected) in [
    ("SELECT doc -> 'a' FROM jb", SqlType::Jsonb),
    ("SELECT doc ->> 'a' FROM jb", SqlType::Text),
    ("SELECT doc -> 0 FROM jb", SqlType::Jsonb),
    ("SELECT doc ->> -1 FROM jb", SqlType::Text),
    ("SELECT doc #> '{a,b}' FROM jb", SqlType::Jsonb),
    ("SELECT doc #>> '{a,b}' FROM jb", SqlType::Text),
    ("SELECT doc @> '{\"a\":1}' FROM jb", SqlType::Bool),
    ("SELECT doc <@ '{\"a\":1}' FROM jb", SqlType::Bool),
    ("SELECT doc ?& ARRAY['a', 'b'] FROM jb", SqlType::Bool),
    ("SELECT doc ?| ARRAY['a', 'b'] FROM jb", SqlType::Bool),
    ("SELECT doc - 'a' FROM jb", SqlType::Jsonb),
    ("SELECT doc - 0 FROM jb", SqlType::Jsonb),
    ("SELECT doc - ARRAY['a'] FROM jb", SqlType::Jsonb),
    ("SELECT doc #- '{a}' FROM jb", SqlType::Jsonb),
    ("SELECT jdoc -> 'a' FROM jb", SqlType::Json),
    ("SELECT jdoc ->> 'a' FROM jb", SqlType::Text),
    ("SELECT arr @> ARRAY[1] FROM jb", SqlType::Bool),
    ("SELECT arr <@ ARRAY[1] FROM jb", SqlType::Bool),
    ("SELECT arr && ARRAY[1] FROM jb", SqlType::Bool),
    ("SELECT ARRAY[1, 2] || ARRAY[3] FROM jb", SqlType::Int4Array),
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(expected), "{sql}");
  }
  let concat = bind("SELECT ARRAY[1, 2] || ARRAY[3]")?;
  assert!(func_call(&concat, FuncId::ArrayConcat).is_some());
  Ok(())
}

#[test]
fn trim_preserves_direction_and_argument_order() -> Result<(), Error> {
  for (sql, func) in [
    ("SELECT trim(BOTH 'x' FROM 'xxa')", FuncId::Trim),
    ("SELECT trim(LEADING 'x' FROM 'xxa')", FuncId::Ltrim),
    ("SELECT trim(TRAILING 'x' FROM 'xxa')", FuncId::Rtrim),
    ("SELECT trim('xxa')", FuncId::Trim),
  ] {
    let plan = bind(sql)?;
    let (start, end) = func_call(&plan, func).ok_or_else(|| Error::Internal("missing trim"))?;
    assert!(end > start, "{sql}");
    assert_eq!(out_type(&plan, 0), Some(SqlType::Text), "{sql}");
  }
  let plan = bind("SELECT trim(BOTH 'x' FROM 'xxa')")?;
  let (start, end) =
    func_call(&plan, FuncId::Trim).ok_or_else(|| Error::Internal("missing trim"))?;
  assert_eq!(arg_literal_text(&plan, start), Some("xxa"));
  assert_eq!(arg_literal_text(&plan, start + 1), Some("x"));
  assert_eq!(end - start, 2);
  Ok(())
}

#[test]
fn bpchar_operations_trim_trailing_spaces() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE bp (a char(5), b char(5));")?;
  for sql in [
    "SELECT a FROM bp WHERE a = 'x'",
    "SELECT a FROM bp WHERE 'x' = a",
    "SELECT a FROM bp WHERE a = b",
    "SELECT a::text FROM bp",
    "SELECT a FROM bp WHERE a LIKE 'x%'",
    "SELECT a FROM bp WHERE a IN ('x', 'y')",
    "INSERT INTO bp VALUES ('x', 'y')",
  ] {
    let plan = bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)?;
    assert!(func_call(&plan, FuncId::Rtrim).is_some(), "{sql}");
  }
  Ok(())
}

#[test]
fn interval_literals_keep_their_trailing_unit() -> Result<(), Error> {
  let plan = bind("SELECT interval '5' day")?;
  let literal = plan
    .slot_li
    .iter()
    .find_map(|slot| match slot {
      Slot::Literal(BoundValue::Text(text)) => Some(text.as_str()),
      _ => None,
    })
    .ok_or_else(|| Error::Internal("missing interval literal"))?;
  assert_eq!(literal, "5 days");
  Ok(())
}

#[test]
fn schema_qualified_builtin_types_resolve() -> Result<(), Error> {
  for (sql, expected) in [
    ("SELECT 1::pg_catalog.int4", SqlType::Int4),
    (
      "SELECT 'pg_catalog'::pg_catalog.regnamespace",
      SqlType::Regnamespace,
    ),
    ("SELECT 'int4'::pg_catalog.regtype", SqlType::Regtype),
    ("SELECT 'abs'::pg_catalog.regproc", SqlType::Regproc),
    (
      "SELECT 'abs(int4)'::pg_catalog.regprocedure",
      SqlType::Regprocedure,
    ),
    ("SELECT 'alice'::pg_catalog.regrole", SqlType::Regrole),
    (
      "SELECT 'pg_catalog.english'::pg_catalog.regconfig",
      SqlType::Regconfig,
    ),
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(expected), "{sql}");
  }
  Ok(())
}

#[test]
fn quantified_subqueries_and_quantifiers_bind() -> Result<(), Error> {
  for sql in [
    "SELECT id FROM win WHERE id = ANY(SELECT id FROM big)",
    "SELECT id FROM win WHERE id <> ALL(SELECT id FROM big)",
    "SELECT id FROM big WHERE v = ANY(ARRAY[1, 2, 3])",
    "SELECT id FROM win WHERE v < ANY(ARRAY[1, 2, 3])",
    "SELECT id FROM win WHERE v > ALL(ARRAY[1, 2, 3])",
    "SELECT id FROM win WHERE v = ALL(ARRAY[1, 2, 3])",
    "SELECT id FROM win WHERE CAST(v AS text) LIKE ANY(ARRAY['1%', '2%'])",
    "SELECT id FROM win WHERE CAST(v AS text) ILIKE ANY(ARRAY['1%', '2%'])",
  ] {
    bind(sql)?;
  }
  let plan = bind("SELECT id FROM big WHERE v = ANY(ARRAY[1, 2, 3])")?;
  let func = func_call(&plan, FuncId::ArrayAnyOp).ok_or_else(|| Error::Internal("missing any"))?;
  assert_eq!(func.1 - func.0, 3);
  Ok(())
}

#[test]
fn aggregate_and_json_constructors_keep_postgresql_types() -> Result<(), Error> {
  for (sql, expected) in [
    ("SELECT array_agg(id) FROM win", SqlType::Int4Array),
    ("SELECT json_agg(w) FROM win w", SqlType::Json),
    ("SELECT jsonb_agg(w) FROM win w", SqlType::Jsonb),
    (
      "SELECT json_object_agg(w.id, w.v) FROM win w",
      SqlType::Json,
    ),
    (
      "SELECT jsonb_object_agg(w.id, w.v) FROM win w",
      SqlType::Jsonb,
    ),
    ("SELECT row_to_json(w) FROM win w", SqlType::Json),
    ("SELECT count(w) FROM win w", SqlType::Int8),
    ("SELECT json_build_array(1, 'a')", SqlType::Json),
    ("SELECT regexp_match('a', 'a')", SqlType::TextArray),
    (
      "SELECT regexp_split_to_array('a,b', ',')",
      SqlType::TextArray,
    ),
    ("SELECT age(now())", SqlType::Interval),
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(expected), "{sql}");
  }
  Ok(())
}

#[test]
fn untyped_literals_and_unnest_take_context_types() -> Result<(), Error> {
  assert_eq!(out_type(&bind("SELECT 'x'")?, 0), Some(SqlType::Text));
  assert_eq!(
    out_type(&bind("SELECT '2024-01-01' AT TIME ZONE 'UTC'")?, 0),
    Some(SqlType::TimestampTz)
  );
  for (sql, expected) in [
    (
      "SELECT COALESCE(jsonb_agg(w), '[]') FROM win w",
      SqlType::Jsonb,
    ),
    (
      "SELECT COALESCE(array_agg(w.id), '{}') FROM win w",
      SqlType::Int4Array,
    ),
    ("SELECT u FROM unnest(ARRAY[1, 2]) AS u", SqlType::Int4),
    (
      "SELECT g FROM generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, '1 day') AS g",
      SqlType::Timestamp,
    ),
    (
      "SELECT g FROM generate_series('2024-01-01'::timestamptz, '2024-01-02'::timestamptz, '1 day') AS g",
      SqlType::TimestampTz,
    ),
    (
      "SELECT g FROM generate_series(1.0::numeric, 2.0::numeric, 0.5::numeric) AS g",
      SqlType::Numeric,
    ),
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(expected), "{sql}");
  }
  Ok(())
}

#[test]
fn aliased_group_by_and_named_window_bind() -> Result<(), Error> {
  let plan = bind("SELECT s.id, s.v FROM win s GROUP BY s.id")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int4));
  assert_eq!(out_type(&plan, 1), Some(SqlType::Int4));

  let plan = bind("SELECT sum(v) OVER w FROM win WINDOW w AS (PARTITION BY id)")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int8));

  // A window over a grouped query rewrites its argument and partition keys
  // through the grouping projection.
  let plan = bind("SELECT id, sum(v) OVER w FROM win GROUP BY id WINDOW w AS (PARTITION BY id)")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int4));
  assert_eq!(out_type(&plan, 1), Some(SqlType::Int8));
  Ok(())
}

#[test]
fn interval_arithmetic_binds_to_interval() -> Result<(), Error> {
  for sql in [
    "SELECT interval '1 day' * 2",
    "SELECT 2 * interval '1 day'",
    "SELECT interval '1 day' / 2",
    "SELECT interval '1 day' * '2'",
    "SELECT interval '1 day' * $1",
    "SELECT -interval '1 day'",
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(SqlType::Interval), "{sql}");
  }
  Ok(())
}

#[test]
fn window_array_agg_keeps_the_element_type() -> Result<(), Error> {
  let plan = bind("SELECT array_agg(id) OVER () FROM win")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int4Array));
  Ok(())
}

#[test]
fn trunc_numeric_keeps_the_numeric_type() -> Result<(), Error> {
  let plan = bind("SELECT trunc(1.29::numeric, 1)")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Numeric));
  // Decimal literals are exact numeric, so `trunc` keeps numeric.
  let plan = bind("SELECT trunc(1.5)")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Numeric));
  Ok(())
}

#[test]
fn set_operations_resolve_untyped_branches() -> Result<(), Error> {
  for (sql, expected) in [
    ("SELECT '1' UNION SELECT 2", SqlType::Int4),
    ("SELECT NULL UNION SELECT 1", SqlType::Int4),
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(expected), "{sql}");
  }
  Ok(())
}

#[test]
fn view_infers_schema_qualified_cast_types() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE VIEW v AS SELECT 1::pg_catalog.int4 AS a, \
     CAST('x' AS pg_catalog.text[]) AS b",
  )?;
  let view = schema
    .view_li()
    .first()
    .ok_or_else(|| Error::Internal("missing view"))?;
  assert_eq!(view.col_li[0].sql_type, SqlType::Int4);
  assert_eq!(view.col_li[1].sql_type, SqlType::TextArray);
  Ok(())
}

#[test]
fn not_like_any_keeps_the_negated_operator() -> Result<(), Error> {
  for (sql, func) in [
    (
      "SELECT id FROM win WHERE CAST(v AS text) NOT LIKE ANY(ARRAY['1%'])",
      FuncId::ArrayAnyOp,
    ),
    (
      "SELECT id FROM win WHERE CAST(v AS text) NOT LIKE ALL(ARRAY['1%'])",
      FuncId::ArrayAllOp,
    ),
  ] {
    let plan = bind(sql)?;
    let (start, _) = func_call(&plan, func).ok_or_else(|| Error::Internal("missing quantifier"))?;
    let code_id = *plan
      .expr_arg_li
      .get(start as usize + 2)
      .ok_or_else(|| Error::Internal("missing operator code"))?;
    assert!(
      matches!(
        plan.expr_node_li.get(code_id.index()),
        Some(ExprNode::Int4(8))
      ),
      "{sql}"
    );
  }
  Ok(())
}

#[test]
fn quantified_arg_li_use_three_arguments() -> Result<(), Error> {
  let plan = bind("SELECT id FROM win WHERE id = ANY(SELECT id FROM big)")?;
  let (start, end) =
    func_call(&plan, FuncId::ArrayAnyOp).ok_or_else(|| Error::Internal("missing any"))?;
  assert_eq!(end - start, 3);
  assert!(matches!(
    plan
      .expr_node_li
      .get(plan.expr_arg_li[start as usize].index()),
    Some(ExprNode::Column(_))
  ));
  Ok(())
}

#[test]
fn row_ord_cmp_binds_the_single_evaluation_operator() -> Result<(), Error> {
  for (sql, want) in [
    ("SELECT id FROM big WHERE (id, v) < (1, 2)", FuncId::RowLt),
    ("SELECT id FROM big WHERE (id, v) <= (1, 2)", FuncId::RowLe),
    ("SELECT id FROM big WHERE (id, v) > (1, 2)", FuncId::RowGt),
    ("SELECT id FROM big WHERE (id, v) >= (1, 2)", FuncId::RowGe),
    (
      "SELECT id FROM big WHERE (id, random()) < (1, 0.5)",
      FuncId::RowLt,
    ),
    (
      "SELECT id FROM big WHERE (hashtext('a'), id) < (1, 2)",
      FuncId::RowLt,
    ),
    (
      "SELECT id FROM big WHERE (random(), id) < (0.5, 2)",
      FuncId::RowLt,
    ),
    (
      "SELECT id FROM big WHERE (nextval('s'), id) < (1, 2)",
      FuncId::RowLt,
    ),
  ] {
    let plan = bind(sql)?;
    let (start, end) =
      func_call(&plan, want).ok_or_else(|| Error::Internal("missing row operator"))?;
    assert!(end > start, "row operator has no operands for {sql}");
    assert_eq!(
      (end - start) % 2,
      0,
      "row operator operands are not pairs for {sql}"
    );
  }
  let plan = bind("SELECT id FROM big WHERE (id, v) < (1, 2)")?;
  assert_eq!(
    func_call(&plan, FuncId::RowLt).map(|(start, end)| end - start),
    Some(4)
  );
  Ok(())
}
