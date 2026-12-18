//! Shared binder rule coverage for the PostgreSQL front end.
//!
//! The PostgreSQL AST binder shares numeric promotion, aggregate and window
//! result typing, window-name lookup and conflict-constraint lookup with the
//! generic `IrBinder`. These tests pin the shared rules and the SQL paths that
//! call them.

use anydb_base::{ColId, SqlType};
use anydb_plan::{
  Error, IrBinder, PlanNode, agg_result_type, common_numeric_type,
  ir::{AggFunc, WindowFunc},
  window_func, window_result_type,
};
use anydb_sql_ir::{
  FrameExclusion, FrameUnit, FromItem, FuncCall, Ident, IrExpr, IrStmt, NullOrder, ObjectName,
  OrderByItem, QueryStmt, SelectCore, SelectItem, SetExpr, SortDir, WindowFrameBound, WindowSpec,
};

use crate::support::{bind, ctx, role, snapshot};

fn schema() -> anydb_plan::SchemaSnapshot {
  snapshot(
    "CREATE TABLE m (\
       i2 int2, i4 int4, i8 int8, u4 u32, u8 u64, w128 i128, uw128 u128, \
       f4 float4, f8 float8, n numeric, t text, vc varchar, b bool, \
       id int8 GENERATED ALWAYS AS IDENTITY, u int8 UNIQUE);\
     CREATE TABLE cf (\
       id int8 GENERATED ALWAYS AS IDENTITY, k int8, v int8, \
       CONSTRAINT cf_k_key UNIQUE (k));",
  )
}

#[test]
fn shared_rules_cover_numeric_promotion_and_result_types() {
  assert_eq!(
    common_numeric_type(SqlType::Int4, SqlType::Uint4),
    SqlType::Int8
  );
  assert_eq!(
    common_numeric_type(SqlType::Int8, SqlType::Uint8),
    SqlType::Int128
  );
  assert_eq!(
    common_numeric_type(SqlType::Int128, SqlType::Uint128),
    SqlType::Numeric
  );
  assert_eq!(
    common_numeric_type(SqlType::Int2, SqlType::Int8),
    SqlType::Int8
  );
  assert_eq!(
    common_numeric_type(SqlType::Float4, SqlType::Int4),
    SqlType::Float8
  );
  assert_eq!(
    common_numeric_type(SqlType::Numeric, SqlType::Float8),
    SqlType::Float8
  );
  assert_eq!(
    common_numeric_type(SqlType::Unknown, SqlType::Text),
    SqlType::Text
  );
  assert_eq!(
    common_numeric_type(SqlType::Int4, SqlType::Int4),
    SqlType::Int4
  );

  assert_eq!(agg_result_type(AggFunc::Sum, SqlType::Int2), SqlType::Int8);
  assert_eq!(
    agg_result_type(AggFunc::Sum, SqlType::Int8),
    SqlType::Numeric
  );
  assert_eq!(
    agg_result_type(AggFunc::Avg, SqlType::Int4),
    SqlType::Numeric
  );
  assert_eq!(
    agg_result_type(AggFunc::Avg, SqlType::Float4),
    SqlType::Float8
  );
  assert_eq!(
    agg_result_type(AggFunc::ArrayAgg, SqlType::Unknown),
    SqlType::TextArray
  );
  assert_eq!(
    agg_result_type(AggFunc::BitOr, SqlType::Unknown),
    SqlType::Int8
  );
  assert_eq!(
    agg_result_type(AggFunc::PercentileCont, SqlType::Interval),
    SqlType::Interval
  );
  assert_eq!(
    agg_result_type(AggFunc::PercentileDisc, SqlType::Int4),
    SqlType::Int4
  );

  assert_eq!(
    window_result_type(WindowFunc::RowNumber, None),
    SqlType::Int8
  );
  assert_eq!(
    window_result_type(WindowFunc::PercentRank, None),
    SqlType::Float8
  );
  assert_eq!(
    window_result_type(WindowFunc::Lag, Some(SqlType::Int4)),
    SqlType::Int4
  );
  assert_eq!(
    window_result_type(WindowFunc::Aggregate(AggFunc::Sum), Some(SqlType::Int2)),
    SqlType::Int8
  );
  assert_eq!(window_func("row_number"), Some(WindowFunc::RowNumber));
  assert_eq!(
    window_func("count"),
    Some(WindowFunc::Aggregate(AggFunc::Count))
  );
  assert_eq!(window_func("percentile_cont"), None);
  assert_eq!(window_func("missing"), None);
}

#[test]
fn pg_aggregate_result_types_call_shared_rules() {
  let schema = schema();
  let plan = bind(
    &schema,
    "SELECT count(*), sum(i2), sum(i8), avg(i2), avg(f4), min(t), array_agg(i2), bit_or(i2) \
     FROM m",
  )
  .expect("aggregate query");
  let types: Vec<SqlType> = plan.output_li().iter().map(|col| col.sql_type).collect();
  assert_eq!(
    types,
    vec![
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Numeric,
      SqlType::Numeric,
      SqlType::Float8,
      SqlType::Text,
      SqlType::Int2Array,
      SqlType::Int2,
    ]
  );
}

#[test]
fn pg_window_result_types_and_names_call_shared_rules() {
  let schema = schema();
  let plan = bind(
    &schema,
    "SELECT row_number() OVER (), rank() OVER (), percent_rank() OVER (), \
            lag(i4) OVER (), first_value(f8) OVER (), \
            sum(i2) OVER (), sum(i8) OVER (), avg(f4) OVER () FROM m",
  )
  .expect("window query");
  let types: Vec<SqlType> = plan.output_li().iter().map(|col| col.sql_type).collect();
  assert_eq!(
    types,
    vec![
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Float8,
      SqlType::Int4,
      SqlType::Float8,
      SqlType::Int8,
      SqlType::Numeric,
      SqlType::Float8,
    ]
  );

  let error = bind(&schema, "SELECT percentile_cont(0.5) OVER () FROM m")
    .expect_err("ordered-set aggregate is not a window function");
  assert!(matches!(error, Error::UndefinedFunction(_)), "{error:?}");
  assert_eq!(error.sqlstate(), "42883");
}

#[test]
fn pg_case_and_coalesce_use_shared_numeric_promotion() {
  let schema = schema();
  let plan = bind(
    &schema,
    "SELECT CASE WHEN b THEN i2 ELSE i8 END, \
            COALESCE(i4, n), \
            COALESCE(i4, u4), \
            CASE WHEN b THEN i8 ELSE u8 END, \
            COALESCE(w128, uw128) FROM m",
  )
  .expect("promotion query");
  let types: Vec<SqlType> = plan.output_li().iter().map(|col| col.sql_type).collect();
  assert_eq!(
    types,
    vec![
      SqlType::Int8,
      SqlType::Numeric,
      SqlType::Int8,
      SqlType::Int128,
      SqlType::Numeric,
    ]
  );
}

#[test]
fn pg_conflict_constraint_lookup_is_shared_and_keeps_error_codes() {
  let schema = schema();
  let plan = bind(
    &schema,
    "INSERT INTO cf (k) VALUES (1) ON CONFLICT ON CONSTRAINT cf_k_key DO NOTHING",
  )
  .expect("named constraint arbiter");
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    panic!("expected INSERT plan");
  };
  assert_eq!(insert.deferred_auto_id_li.len(), 1);
  assert_eq!(insert.deferred_auto_id_li[0].col_id, ColId::new(1));

  let error = bind(
    &schema,
    "INSERT INTO cf (k) VALUES (1) ON CONFLICT ON CONSTRAINT missing DO NOTHING",
  )
  .expect_err("missing constraint");
  assert!(matches!(error, Error::ConstraintNotFound(_)), "{error:?}");
  assert_eq!(error.sqlstate(), "42704");
}

fn col_expr(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

#[test]
fn generic_binder_lowers_window_calls_with_shared_rules() {
  let schema = schema();
  let window_spec = WindowSpec {
    partition_by_li: vec![col_expr("i4")],
    order_by_li: vec![OrderByItem {
      expr: col_expr("i4"),
      direction: SortDir::Desc,
      null_order: NullOrder::Default,
    }],
    unit: FrameUnit::Rows,
    start: Some(WindowFrameBound::UnboundedPreceding),
    end: Some(WindowFrameBound::CurrentRow),
    exclusion: FrameExclusion::NoOthers,
  };
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![
        SelectItem {
          expr: IrExpr::FuncCall(Box::new(FuncCall {
            name: ObjectName::simple("row_number"),
            arg_li: Vec::new(),
            distinct: false,
            filter: None,
            order_by_li: Vec::new(),
            over: Some(Box::new(WindowSpec {
              order_by_li: vec![OrderByItem {
                expr: col_expr("i4"),
                direction: SortDir::Asc,
                null_order: NullOrder::Default,
              }],
              ..WindowSpec::default()
            })),
          })),
          alias: None,
        },
        SelectItem {
          expr: IrExpr::FuncCall(Box::new(FuncCall {
            name: ObjectName::simple("sum"),
            arg_li: vec![col_expr("i2")],
            distinct: false,
            filter: None,
            order_by_li: Vec::new(),
            over: Some(Box::new(window_spec)),
          })),
          alias: None,
        },
      ],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("m"),
        alias: None,
      }],
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  let plan = IrBinder::<_, anydb_sql_dialect::PgDialect>::new(&schema, ctx(), role())
    .bind(&stmt)
    .expect("generic window bind");
  let types: Vec<SqlType> = plan.output_li().iter().map(|col| col.sql_type).collect();
  assert_eq!(types, vec![SqlType::Int8, SqlType::Int8]);
  assert_eq!(plan.window_item_li.len(), 2);
  assert_eq!(plan.window_item_li[0].func, WindowFunc::RowNumber);
  assert_eq!(
    plan.window_item_li[1].func,
    WindowFunc::Aggregate(AggFunc::Sum)
  );
  let frame = plan.window_item_li[1].frame.expect("explicit frame");
  assert_eq!(frame.unit, FrameUnit::Rows);
  assert!(plan.node_li.iter().any(|node| matches!(
    node,
    PlanNode::Window(window) if window.window_li.end - window.window_li.start == 2
  )));
}

#[test]
fn pg_expression_subquery_cte_and_catalog_paths_stay_on_shared_emitters() {
  let schema = schema();
  let sql = "SELECT i4 BETWEEN SYMMETRIC 1 AND 5, i4 NOT BETWEEN 1 AND 5, \
             i4 IN (1, 2, 3), i4 IN (SELECT i4 FROM m), EXISTS (SELECT 1 FROM m), \
             CASE WHEN b THEN i4 ELSE i8 END, (SELECT max(i4) FROM m) FROM m";
  let plan = bind(&schema, sql).expect("expression query");
  let types: Vec<SqlType> = plan.output_li().iter().map(|col| col.sql_type).collect();
  assert_eq!(
    types,
    vec![
      SqlType::Bool,
      SqlType::Bool,
      SqlType::Bool,
      SqlType::Bool,
      SqlType::Bool,
      SqlType::Int8,
      SqlType::Int4,
    ]
  );

  let plan = bind(&schema, "WITH c(x) AS (SELECT i4 FROM m) SELECT x FROM c").expect("cte query");
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Int4);

  let plan =
    bind(&schema, "SELECT relname FROM pg_catalog.pg_class").expect("system catalog query");
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Name);

  let error = bind(&schema, "SELECT i4 IN (SELECT i4, i8 FROM m) FROM m")
    .expect_err("IN subquery must have one output column");
  assert!(matches!(error, Error::ColumnCount { .. }), "{error:?}");
  assert_eq!(error.sqlstate(), "42804");
}
