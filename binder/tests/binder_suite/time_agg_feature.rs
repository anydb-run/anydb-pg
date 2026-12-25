//! Binder coverage for calendar overload selection and ordered-set aggregates.

use anydb_base::{RoleId, SqlType};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  AggregateNode, PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot, ir::AggFunc,
};
use anydb_sql_ir::SortDir;

use crate::support::ctx;

fn schema() -> SchemaSnapshot {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE t (ts timestamptz, tsn timestamp, iv interval, v int8, g int8);",
  )
  .expect("schema")
}

fn try_bind(sql: &str) -> Result<PlanIr, anydb_plan::Error> {
  bind_sql(&schema(), ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn bind(sql: &str) -> PlanIr {
  try_bind(sql).expect("bind")
}

fn func_in_plan(plan: &PlanIr, id: FuncId) -> bool {
  plan
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::FuncCall { id: other, .. } if *other == id))
}

fn find_aggregate(plan: &PlanIr) -> &AggregateNode {
  fn walk(plan: &PlanIr, id: PlanId) -> Option<&AggregateNode> {
    match plan.node(id)? {
      PlanNode::Aggregate(agg) => Some(agg),
      PlanNode::Project { input, .. }
      | PlanNode::Filter { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. } => walk(plan, *input),
      _ => None,
    }
  }
  walk(plan, plan.root()).expect("aggregate")
}

#[test]
fn date_trunc_selects_the_runtime_variant_and_result_type() {
  let plan = bind("SELECT date_trunc('day', ts) FROM t");
  assert!(func_in_plan(&plan, FuncId::DateTrunc));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::TimestampTz);

  let plan = bind("SELECT date_trunc('day', tsn) FROM t");
  assert!(func_in_plan(&plan, FuncId::DateTruncTs));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Timestamp);

  let plan = bind("SELECT date_trunc('hour', iv) FROM t");
  assert!(func_in_plan(&plan, FuncId::DateTruncInterval));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Interval);

  let plan = bind("SELECT date_trunc('day', ts, 'Asia/Shanghai') FROM t");
  assert!(func_in_plan(&plan, FuncId::DateTruncTz));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::TimestampTz);
}

#[test]
fn extract_returns_numeric_and_picks_the_wall_clock_variant() {
  let plan = bind("SELECT extract(hour FROM ts) FROM t");
  assert!(func_in_plan(&plan, FuncId::Extract));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Numeric);

  let plan = bind("SELECT extract(hour FROM tsn) FROM t");
  assert!(func_in_plan(&plan, FuncId::ExtractTs));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Numeric);
}

#[test]
fn ordered_set_aggregates_bind_their_fraction_and_ordering() {
  let plan = bind("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM t");
  let agg = find_aggregate(&plan);
  let item = &plan.agg_item_li[agg.agg_li.start as usize];
  assert_eq!(item.func, AggFunc::PercentileCont);
  assert!(item.arg.is_some());
  assert!(item.delim.is_some());
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Float8);

  let plan = bind("SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY v) FROM t");
  let agg = find_aggregate(&plan);
  let item = &plan.agg_item_li[agg.agg_li.start as usize];
  assert_eq!(item.func, AggFunc::PercentileDisc);
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Int8);
}

#[test]
fn at_time_zone_accepts_an_interval_offset() {
  let plan = bind("SELECT ts AT TIME ZONE INTERVAL '+08:00' FROM t");
  assert!(func_in_plan(&plan, FuncId::Timezone));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Timestamp);

  let plan = bind("SELECT tsn AT TIME ZONE INTERVAL '+08:00' FROM t");
  assert!(func_in_plan(&plan, FuncId::TimestampToTz));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::TimestampTz);
}

#[test]
fn date_part_and_date_trunc_align_with_pg_overloads() {
  let plan = bind("SELECT date_part('hour', ts) FROM t");
  assert!(func_in_plan(&plan, FuncId::DatePart));
  let plan = bind("SELECT date_part('hour', tsn) FROM t");
  assert!(func_in_plan(&plan, FuncId::DatePartTs));
  let plan = bind("SELECT date_trunc('day', date '2024-01-01') FROM t");
  assert!(func_in_plan(&plan, FuncId::DateTrunc));
  assert_eq!(plan.output_li()[0].sql_type, SqlType::TimestampTz);
}

#[test]
fn ordered_set_direction_and_interval_result_are_preserved() {
  let plan = bind("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v DESC) FROM t");
  let agg = find_aggregate(&plan);
  let item = &plan.agg_item_li[agg.agg_li.start as usize];
  assert_eq!(item.within_group_dir, Some(SortDir::Desc));
  let plan = bind("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY iv) FROM t");
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Interval);
}

#[test]
fn ordered_set_fraction_must_be_grouped() {
  let err = try_bind("SELECT percentile_cont(v) WITHIN GROUP (ORDER BY v) FROM t GROUP BY g");
  assert!(
    matches!(err, Err(anydb_plan::Error::Grouping { ref name }) if name.as_ref() == "v"),
    "unexpected error: {err:?}"
  );
}
