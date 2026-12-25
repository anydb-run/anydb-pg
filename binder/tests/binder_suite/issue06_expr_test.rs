//! Issue 06 binding: `AT TIME ZONE`, subscripting, JSONB and array built-ins.

use anydb_base::{RoleId, SqlType};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{AggFunc, BoundValue, Error, PlanIr, RoleContext, SchemaSnapshot, Slot};

use crate::support::{ctx, func_call};

fn bind(sql: &str) -> Result<PlanIr, Error> {
  bind_with_tz(sql, "UTC")
}

fn bind_with_tz(sql: &str, tz: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE jb (id int8, k text, doc jsonb, jdoc json);\
     CREATE TABLE nums (v int8);\
     CREATE TABLE ts_tbl (ts timestamp, tstz timestamptz);",
  )?;
  bind_sql(
    &schema,
    ctx().with_time_zone(tz),
    RoleContext::role(RoleId::new(1)),
    sql,
  )
}

fn sys_call(plan: &PlanIr, name: &str) -> Option<(u32, u32)> {
  plan
    .expr_node_li
    .iter()
    .enumerate()
    .find_map(|(index, node)| match node {
      ExprNode::FuncCall { id, arg_li }
        if *id == FuncId::ExtFunc
          && plan.func_name(anydb_expr::ExprId(u32::try_from(index).ok()?)) == Some(name) =>
      {
        Some((arg_li.start, arg_li.end))
      }
      _ => None,
    })
}

#[test]
fn pg_sleep_and_pg_notify_map_to_engine_neutral_id() -> Result<(), Error> {
  let sleep = bind("SELECT pg_sleep(0)")?;
  assert!(func_call(&sleep, FuncId::Sleep).is_some());

  let notify = bind("SELECT pg_notify('chan', 'payload')")?;
  assert!(func_call(&notify, FuncId::Notify).is_some());
  Ok(())
}

#[test]
fn jsonb_build_object_keeps_every_argument() -> Result<(), Error> {
  let plan = bind("SELECT jsonb_build_object('a', 1, 'b', 2)")?;
  let (start, end) =
    func_call(&plan, FuncId::JsonbBuildObject).ok_or_else(|| Error::Internal("missing call"))?;
  assert_eq!(end - start, 4);
  Ok(())
}

#[test]
fn at_time_zone_selects_result_type() -> Result<(), Error> {
  let plan = bind("SELECT '2024-01-01 12:00:00+00'::timestamptz AT TIME ZONE 'UTC'")?;
  let (start, end) =
    func_call(&plan, FuncId::Timezone).ok_or_else(|| Error::Internal("missing call"))?;
  assert_eq!(end - start, 2);
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Timestamp);

  let to_tz = bind("SELECT timestamp '2024-01-01 12:00:00' AT TIME ZONE 'UTC'")?;
  let (s2, e2) =
    func_call(&to_tz, FuncId::TimestampToTz).ok_or_else(|| Error::Internal("missing tz"))?;
  assert_eq!(e2 - s2, 2);
  assert_eq!(to_tz.output_li()[0].sql_type, SqlType::TimestampTz);

  let at_local = bind_with_tz(
    "SELECT ts AT LOCAL, tstz AT LOCAL FROM ts_tbl",
    "America/New_York",
  )?;
  assert_eq!(at_local.output_li()[0].sql_type, SqlType::TimestampTz);
  assert_eq!(at_local.output_li()[1].sql_type, SqlType::Timestamp);
  assert!(at_local.slot_li.iter().any(|s| matches!(
    s,
    Slot::Literal(BoundValue::Text(t)) if t == "America/New_York"
  )));
  Ok(())
}

#[test]
fn date_bin_preserves_timestamp_vs_timestamptz() -> Result<(), Error> {
  let ts_plan = bind(
    "SELECT date_bin(interval '15 minutes', timestamp '2024-01-01 00:17:00', \
     timestamp '2024-01-01 00:00:00')",
  )?;
  assert!(func_call(&ts_plan, FuncId::DateBinTs).is_some());
  assert_eq!(ts_plan.output_li()[0].sql_type, SqlType::Timestamp);

  let tz_plan = bind(
    "SELECT date_bin(interval '15 minutes', timestamptz '2024-01-01 00:17:00+00', \
     timestamptz '2024-01-01 00:00:00+00')",
  )?;
  assert!(func_call(&tz_plan, FuncId::DateBin).is_some());
  assert_eq!(tz_plan.output_li()[0].sql_type, SqlType::TimestampTz);
  Ok(())
}

#[test]
fn array_and_jsonb_subscripts_bind() -> Result<(), Error> {
  let array = bind("SELECT (ARRAY[10, 20, 30])[2]")?;
  assert!(func_call(&array, FuncId::ArrayGet).is_some());
  let slice = bind("SELECT (ARRAY[10, 20, 30])[2:3]")?;
  assert!(func_call(&slice, FuncId::ArraySlice).is_some());
  let jsonb = bind("SELECT (doc)['a']['b'] FROM jb")?;
  assert!(func_call(&jsonb, FuncId::JsonbGet).is_some());
  // PostgreSQL only supports subscripting on `jsonb`; a plain `json` value
  // must be rejected instead of being retyped.
  assert!(matches!(
    bind("SELECT (jdoc)['a']['b'] FROM jb"),
    Err(Error::Unsupported("cannot subscript type json"))
  ));
  Ok(())
}

#[test]
fn jsonb_aggregates_bind() -> Result<(), Error> {
  let agg = bind("SELECT jsonb_agg(id) FROM jb")?;
  assert_eq!(
    agg.agg_item_li.first().map(|item| item.func),
    Some(AggFunc::JsonbAgg)
  );
  let object = bind("SELECT jsonb_object_agg(k, id) FROM jb")?;
  assert_eq!(
    object.agg_item_li.first().map(|item| item.func),
    Some(AggFunc::JsonbObjectAgg)
  );
  let win_obj = bind("SELECT jsonb_object_agg(k, id) OVER (ORDER BY id) FROM jb")?;
  assert!(
    win_obj
      .window_item_li
      .first()
      .is_some_and(|item| item.offset.is_some())
  );
  let win_str = bind("SELECT string_agg(k, ',') OVER (ORDER BY id) FROM jb")?;
  assert!(
    win_str
      .window_item_li
      .first()
      .is_some_and(|item| item.offset.is_some())
  );
  Ok(())
}

#[test]
fn advisory_lock_arg_casts_and_void_return() -> Result<(), Error> {
  let lock1 = bind("SELECT pg_advisory_lock(42)")?;
  assert_eq!(lock1.output_li()[0].sql_type, SqlType::Void);
  let (s1, e1) =
    sys_call(&lock1, "pg_advisory_lock").ok_or_else(|| Error::Internal("missing 1-arg"))?;
  assert_eq!(e1 - s1, 1);

  let lock2 = bind("SELECT pg_advisory_xact_lock(7, 9)")?;
  assert_eq!(lock2.output_li()[0].sql_type, SqlType::Void);
  let (s2, e2) =
    sys_call(&lock2, "pg_advisory_xact_lock").ok_or_else(|| Error::Internal("missing 2-arg"))?;
  assert_eq!(e2 - s2, 2);
  let arg_slice = lock2
    .expr_arg_li
    .get(s2 as usize..e2 as usize)
    .ok_or_else(|| Error::Internal("missing args"))?;
  assert_eq!(
    lock2.expr_ty_li[arg_slice[0].index()].sql_type,
    SqlType::Int4
  );
  assert_eq!(
    lock2.expr_ty_li[arg_slice[1].index()].sql_type,
    SqlType::Int4
  );

  let try_lock = bind("SELECT pg_try_advisory_lock(1, 2)")?;
  assert_eq!(try_lock.output_li()[0].sql_type, SqlType::Bool);
  Ok(())
}
