//! Issue 07 binding: string overloads, niladic date functions, calendar
//! arithmetic, LIKE ESCAPE, greatest/least and window aggregate types.

use anydb_base::{RoleId, SqlType};
use anydb_expr::FuncId;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, RoleContext, SchemaSnapshot};

use crate::support::{ctx, func_call, out_type};

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE win (id int4, v int4);\
     CREATE TABLE big (id int4, v int8);",
  )?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

#[test]
fn string_overloads_accept_optional_trailing_arguments() -> Result<(), Error> {
  for sql in [
    "SELECT substr('abcdef', 2, 3)",
    "SELECT substring('abcdef' from 2 for 3)",
    "SELECT lpad('7', 3, '0')",
    "SELECT rpad('7', 3, '0')",
    "SELECT ltrim('xxa', 'x')",
    "SELECT rtrim('axx', 'x')",
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(SqlType::Text), "{sql}");
  }
  let plan = bind("SELECT substr('abcdef', 2, 3)")?;
  let (start, end) =
    func_call(&plan, FuncId::Substr).ok_or_else(|| Error::Internal("missing substr"))?;
  assert_eq!(end - start, 3);
  Ok(())
}

#[test]
fn niladic_date_functions_keep_postgresql_types() -> Result<(), Error> {
  let plan =
    bind("SELECT current_date, current_time, current_timestamp, localtime, localtimestamp")?;
  let ty_li: Vec<Option<SqlType>> = (0..5).map(|index| out_type(&plan, index)).collect();
  assert_eq!(
    ty_li,
    vec![
      Some(SqlType::Date),
      Some(SqlType::Time),
      Some(SqlType::TimestampTz),
      Some(SqlType::Time),
      Some(SqlType::Timestamp),
    ]
  );
  Ok(())
}

#[test]
fn calendar_arithmetic_selects_temporal_result_types() -> Result<(), Error> {
  let plan = bind(
    "SELECT date '2020-01-02' + 1, \
            date '2020-01-02' - date '2020-01-01', \
            timestamp '2020-01-02 00:00:00' + interval '1 day', \
            interval '2 hours' + interval '30 minutes', \
            time '23:00:00' + interval '2 hours'",
  )?;
  let ty_li: Vec<Option<SqlType>> = (0..5).map(|index| out_type(&plan, index)).collect();
  assert_eq!(
    ty_li,
    vec![
      Some(SqlType::Date),
      Some(SqlType::Int4),
      Some(SqlType::Timestamp),
      Some(SqlType::Interval),
      Some(SqlType::Time),
    ]
  );
  Ok(())
}

#[test]
fn like_escape_binds_a_third_argument() -> Result<(), Error> {
  let plan = bind(r"SELECT 'a%c' LIKE 'a\%c' ESCAPE '\'")?;
  let (start, end) =
    func_call(&plan, FuncId::Like).ok_or_else(|| Error::Internal("missing like"))?;
  assert_eq!(end - start, 3);
  assert_eq!(out_type(&plan, 0), Some(SqlType::Bool));
  Ok(())
}

#[test]
fn greatest_and_least_accept_several_arguments() -> Result<(), Error> {
  let plan = bind("SELECT greatest(1, 3, 2), least(1, 3, 2)")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int4));
  assert_eq!(out_type(&plan, 1), Some(SqlType::Int4));
  let (start, end) =
    func_call(&plan, FuncId::Greatest).ok_or_else(|| Error::Internal("missing greatest"))?;
  assert_eq!(end - start, 3);

  let null_first = bind("SELECT greatest(null, 5)")?;
  assert_eq!(out_type(&null_first, 0), Some(SqlType::Int4));
  Ok(())
}

#[test]
fn greatest_and_least_coerce_arguments_to_one_supertype() -> Result<(), Error> {
  let plan = bind("SELECT greatest(1, 2.5), least(1, 2.5)")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Numeric));
  assert_eq!(out_type(&plan, 1), Some(SqlType::Numeric));
  let (start, end) =
    func_call(&plan, FuncId::Greatest).ok_or_else(|| Error::Internal("missing greatest"))?;
  for id in &plan.expr_arg_li[start as usize..end as usize] {
    let ty = plan.expr_ty_li.get(id.index()).map(|item| item.sql_type);
    assert_eq!(ty, Some(SqlType::Numeric));
  }

  let casted = bind("SELECT greatest(1, 2.5)::int")?;
  assert_eq!(out_type(&casted, 0), Some(SqlType::Int4));

  // An explicitly narrowed float argument keeps the float common type.
  let narrowed = bind("SELECT greatest(1, 2.5, 3.5::float4)")?;
  assert_eq!(out_type(&narrowed, 0), Some(SqlType::Float8));
  Ok(())
}

#[test]
fn typed_array_casts_keep_the_element_type() -> Result<(), Error> {
  let plan = bind("SELECT '{1,2,3}'::int2[], '{}'::text[]")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int2Array));
  assert_eq!(out_type(&plan, 1), Some(SqlType::TextArray));
  Ok(())
}

#[test]
fn polymorphic_arrays_keep_the_concrete_element_type() -> Result<(), Error> {
  let plan = bind("SELECT array_length(ARRAY[1, 2], 1)")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int4));

  let plan = bind(
    "SELECT array_append(CASE WHEN true THEN (ARRAY['a', 'b'])[1:] \
       ELSE ARRAY['a', 'b'] END, 'x')",
  )?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::TextArray));
  Ok(())
}

#[test]
fn polymorphic_array_casts_reject_scalars() {
  assert!(matches!(
    bind("SELECT 1::anyarray"),
    Err(Error::TypeMismatch(err)) if err.from == "int4" && err.to == "anyarray"
  ));
  assert!(matches!(
    bind("SELECT array_length(1, 1)"),
    Err(Error::TypeMismatch(err)) if err.from == "int4" && err.to == "anyarray"
  ));
}

#[test]
fn window_sum_widens_integer_inputs_to_int8() -> Result<(), Error> {
  let plan = bind("SELECT sum(v) OVER (ORDER BY id) FROM win")?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int8));

  let big = bind("SELECT sum(v) OVER () FROM big")?;
  assert_eq!(out_type(&big, 0), Some(SqlType::Numeric));
  Ok(())
}
