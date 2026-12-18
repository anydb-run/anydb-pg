//! Pushdown metadata, RLS barriers, join ordering and runtime filters.

use anydb_base::{ColId, KeyBound, OwnedDatum, RoleId, SQLSTATE_UNDEFINED_OBJECT, SqlType};
use anydb_expr::ExprNode;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  Error, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
  opt::{
    AnalyzePlan, ColumnStat, CountMinSketch, Histogram, JoinEdge, JoinKindPlan, LocalExec,
    REQ_TYPE_ANALYZE, REQ_TYPE_DAG, ReadStrategy, RelStat, ReorderAlgorithm, ReplicaRead,
    RuntimeFilterKind, SplitterCtx, StaleRead, TiKvExec, TiKvPushdownSplitter, literal_key_bytes,
    prune_scan, reorder,
  },
};
use anydb_sql_dialect::PgDialect;

use crate::optimizer_support::{bind, ctx, filter_pred, first_node, plain_schema};

fn find_literal(
  plan: &PlanIr,
  root: anydb_expr::ExprId,
  wanted: i64,
) -> Option<anydb_expr::ExprId> {
  let _ = root;
  let ir = plan.expr_ir();
  for index in 0..ir.node_li().len() {
    let Ok(index) = u32::try_from(index) else {
      break;
    };
    let id = anydb_expr::ExprId(index);
    match ir.node(id)? {
      ExprNode::Int1(value) if i64::from(*value) == wanted => return Some(id),
      ExprNode::Int2(value) if i64::from(*value) == wanted => return Some(id),
      ExprNode::Int4(value) if i64::from(*value) == wanted => return Some(id),
      ExprNode::Int8(value) if *value == wanted => return Some(id),
      _ => {}
    }
  }
  None
}

#[test]
fn joins_never_reach_the_coprocessor() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT p.id FROM plain p JOIN plain q ON p.id = q.id",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_join);
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::Join)));
  Ok(())
}

#[test]
fn cop_cache_forbids_store_batch() {
  let strategy = ReadStrategy::cop_cache().with_store_batch(true);
  assert!(strategy.is_cop_cache());
  assert!(!strategy.is_store_batch());
  assert!(strategy.is_consistent());

  let strategy = ReadStrategy::cop_cache()
    .with_replica_read(ReplicaRead::LeaderAndFollower)
    .with_stale_read(StaleRead::MaxTs);
  assert_eq!(strategy.replica_read, ReplicaRead::LeaderAndFollower);
  assert_eq!(strategy.stale_read, StaleRead::MaxTs);
}

#[test]
fn splitter_read_strategy_honors_cop_cache() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id FROM plain")?;
  let ctx = SplitterCtx {
    cop_cache: true,
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert!(split.read.is_cop_cache());
  assert!(!split.read.is_store_batch());
  Ok(())
}

#[test]
fn pushdown_plan_populates_request_metadata() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id, score FROM plain")?;
  let ctx = SplitterCtx {
    busy_threshold_ms: 50,
    rc_check_ts: true,
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert_eq!(split.req_type, REQ_TYPE_DAG);
  assert_eq!(split.out_field_li, vec![SqlType::Int8, SqlType::Float8]);
  assert_eq!(split.output_offset_li, vec![0, 1]);
  assert_eq!(split.read.busy_threshold_ms, 50);
  assert!(split.read.rc_check_ts);
  Ok(())
}

#[test]
fn analyze_plan_uses_analyze_request_type_and_stats_policy() {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(1)],
    ColId::new(1),
    512,
    vec![SqlType::Int8],
  );
  assert_eq!(plan.req_type, REQ_TYPE_ANALYZE);
  assert!(plan.not_fill_cache);
  assert_eq!(plan.request_source, "internal_stats");
  assert_eq!(plan.output_offset_li, vec![0]);
  assert!(!plan.is_index());
}

#[test]
fn histogram_and_count_min_sketch_estimate_selectivity() {
  let sample_li = vec![1.0, 1.0, 2.0, 3.0, 4.0, 5.0, 5.0, 9.0];
  let histogram = Histogram::equi_height(sample_li.clone(), 4);
  assert!(histogram.selectivity_range(Some(1.0), Some(5.0)) > 0.5);
  assert_eq!(histogram.selectivity_range(Some(100.0), Some(200.0)), 0.0);

  let mut sketch = CountMinSketch::new(64, 4);
  for _ in 0..7 {
    sketch.add(b"alpha", 1);
  }
  sketch.add(b"beta", 1);
  assert!(sketch.estimate(b"alpha") >= 7);
  assert!(sketch.estimate(b"beta") >= 1);

  let stat = ColumnStat::from_sample(SqlType::Int8, &sample_li, 8, 4);
  assert!(stat.selectivity_eq(1.0) > 0.0);
}

#[test]
fn join_reordering_uses_dp_under_eight_relations() -> Result<(), Error> {
  let rel_li = [
    RelStat::new(1000.0, 100, false),
    RelStat::new(10.0, 10, true),
    RelStat::new(500.0, 50, false),
  ];
  let edge_li = [
    JoinEdge::new(0, 1, 0.01, true),
    JoinEdge::new(1, 2, 0.02, true),
  ];
  let plan = reorder(&rel_li, &edge_li).ok_or(Error::InvalidPlan("join plan"))?;
  assert_eq!(plan.algorithm, ReorderAlgorithm::DynamicProgramming);
  assert_eq!(plan.leaf_cnt(), 3);
  assert!(matches!(
    plan.left.as_ref().map(|left| left.kind),
    Some(JoinKindPlan::HashJoin | JoinKindPlan::MergeJoin)
  ));
  Ok(())
}

#[test]
fn join_reordering_falls_back_to_greedy_above_eight() -> Result<(), Error> {
  let rel_li: Vec<_> = (0..9)
    .map(|index| RelStat::new(100.0 + index as f64, 10, false))
    .collect();
  let edge_li: Vec<_> = (0..8)
    .map(|index| JoinEdge::new(index, index + 1, 0.1, true))
    .collect();
  let plan = reorder(&rel_li, &edge_li).ok_or(Error::InvalidPlan("join plan"))?;
  assert_eq!(plan.algorithm, ReorderAlgorithm::Greedy);
  assert_eq!(plan.leaf_cnt(), 9);
  Ok(())
}

#[test]
fn rls_scan_filter_is_kept_in_range_pruning() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL PRIMARY KEY);\
     CREATE POLICY docs_read ON docs USING (id >= 42);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;",
  )?;
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "SELECT id FROM docs",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(
    split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })),
    "exec={:?} local={:?}",
    split.exec_li,
    split.local_li
  );
  assert!(
    split
      .range_li
      .iter()
      .any(|range| matches!(range.begin, KeyBound::Included(_))),
    "RLS predicate must prune the scan"
  );
  Ok(())
}

#[test]
fn non_leakproof_user_filter_stays_above_the_rls_barrier() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL PRIMARY KEY);\
     CREATE POLICY docs_read ON docs USING (id >= 42);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;",
  )?;
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "SELECT id FROM docs WHERE id + 1 > 5",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(
    split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })),
    "the leakproof policy predicate may still prune"
  );
  assert!(
    split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })),
    "the non-leakproof arithmetic predicate must stay local: exec={:?} local={:?}",
    split.exec_li,
    split.local_li
  );
  Ok(())
}

#[test]
fn float_guard_and_local_filter_block_limit_pushdown() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id FROM plain WHERE score > 1.0 LIMIT 5")?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::Limit)));
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Limit { .. })));
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })));
  Ok(())
}

#[test]
fn join_is_a_pipeline_barrier() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT p.id FROM plain p JOIN plain q ON p.id = q.id WHERE p.id > 1 LIMIT 3",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_join);
  assert!(split.exec_li.is_empty(), "no operator may cross a join");
  assert!(split.has_local(|local| matches!(local, LocalExec::Join)));
  assert!(split.has_local(|local| matches!(local, LocalExec::Limit)));
  Ok(())
}

#[test]
fn memcomparable_ranges_order_numerically() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT id FROM plain WHERE id >= 5 AND id < 10")?;
  let pred = filter_pred(&plan, plan.root()).ok_or(Error::InvalidPlan("missing filter"))?;
  let reference = plan.as_ref();
  let scan = first_node(&plan, |node| matches!(node, PlanNode::Scan(_)))
    .and_then(|node| match node {
      PlanNode::Scan(scan) => Some(scan.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing scan"))?;
  let key_slot = scan.key_slot.unwrap_or(0);
  let pruned = prune_scan(&reference, Some(pred), key_slot, None)?;
  let range = pruned
    .range_li
    .first()
    .ok_or(Error::InvalidPlan("missing range"))?;
  let low = literal_key_bytes(
    &reference,
    SqlType::Int8,
    find_literal(&plan, pred, 5).ok_or(Error::InvalidPlan("literal 5"))?,
  )
  .ok_or(Error::InvalidPlan("literal 5"))?;
  let high = literal_key_bytes(
    &reference,
    SqlType::Int8,
    find_literal(&plan, pred, 10).ok_or(Error::InvalidPlan("literal 10"))?,
  )
  .ok_or(Error::InvalidPlan("literal 10"))?;
  assert!(low < high, "memcomparable encoding must order 5 before 10");
  assert_eq!(range.begin, KeyBound::Included(low));
  assert_eq!(range.end, KeyBound::Excluded(high));
  Ok(())
}
#[test]
fn static_in_list_emits_runtime_filter() -> Result<(), Error> {
  let schema = plain_schema()?;
  let value_li: Vec<String> = (1..=128).map(|value| value.to_string()).collect();
  let sql = format!("SELECT id FROM plain WHERE id IN ({})", value_li.join(","));
  let plan = bind(&schema, &sql)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  let hint = split
    .runtime_filter
    .ok_or(Error::InvalidPlan("missing runtime filter"))?;
  assert_eq!(hint.kind, RuntimeFilterKind::StaticIn);
  assert!(hint.is_enabled());
  assert!(hint.build_row_cnt >= 128);
  Ok(())
}

#[test]
fn runtime_filter_disabled_for_null_and_not_in() -> Result<(), Error> {
  let schema = plain_schema()?;
  let mut value_li: Vec<String> = (1..=128).map(|value| value.to_string()).collect();
  value_li.push(String::from("NULL"));
  let sql = format!("SELECT id FROM plain WHERE id IN ({})", value_li.join(","));
  let plan = bind(&schema, &sql)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.runtime_filter.is_none());

  let value_li: Vec<String> = (1..=128).map(|value| value.to_string()).collect();
  let sql = format!(
    "SELECT id FROM plain WHERE id NOT IN ({})",
    value_li.join(",")
  );
  let plan = bind(&schema, &sql)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.runtime_filter.is_none());
  Ok(())
}

#[test]
fn runtime_filter_disabled_for_non_binary_collation() -> Result<(), Error> {
  let schema = plain_schema()?;
  let value_li: Vec<String> = (1..=128).map(|value| format!("'name{value}'")).collect();
  let sql = format!(
    "SELECT id FROM plain WHERE name IN ({})",
    value_li.join(",")
  );
  let plan = bind(&schema, &sql)?;
  let ctx = SplitterCtx {
    collation_is_binary: false,
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert!(split.runtime_filter.is_none());
  Ok(())
}

#[test]
fn vector_desc_is_not_pushed() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT id FROM plain ORDER BY emb <-> $1 DESC LIMIT 5",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(!split.has_exec(|exec| matches!(
    exec,
    TiKvExec::TopN {
      vector_metric: Some(_),
      ..
    }
  )));
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  Ok(())
}

#[test]
fn pg19_virtual_catalogs_and_unknown_type_sqlstate() -> Result<(), Error> {
  let schema = plain_schema()?;
  assert!(bind(&schema, "SELECT gss_authenticated FROM pg_stat_gssapi").is_ok());
  assert!(bind(&schema, "SELECT usename FROM pg_user").is_ok());
  assert!(bind(&schema, "SELECT seqrelid FROM pg_sequence").is_ok());
  assert!(bind(&schema, "SELECT datlocale FROM pg_database").is_ok());

  let error = SchemaSnapshot::from_ddl("CREATE TABLE bad (x no_such_type);").err();
  assert_eq!(
    error.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_OBJECT)
  );
  Ok(())
}

#[test]
fn hash_join_emits_runtime_filter_hint() -> Result<(), Error> {
  let rel_li = [
    RelStat::new(1000.0, 100, false),
    RelStat::new(500.0, 50, false),
  ];
  let edge_li = [JoinEdge::new(0, 1, 0.01, true)];
  let plan = reorder(&rel_li, &edge_li).ok_or(Error::InvalidPlan("join plan"))?;
  assert_eq!(plan.kind, JoinKindPlan::HashJoin);
  let hint = plan
    .runtime_filter
    .ok_or(Error::InvalidPlan("missing hash join hint"))?;
  assert_eq!(hint.kind, RuntimeFilterKind::HashJoinBuild);
  Ok(())
}

#[test]
fn auto_parameterized_pk_prefix_prunes_with_runtime_value() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE l (o int8 NOT NULL, ln int8 NOT NULL, v int8, PRIMARY KEY (o, ln));",
  )?;
  let plan = bind(&schema, "SELECT count(*) FROM l WHERE o = $1")?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(split.range_li.len(), 1);
  assert_eq!(split.range_li[0], anydb_base::KeyRange::all());

  let split = TiKvPushdownSplitter::<PgDialect>::new(
    plan.as_ref(),
    SplitterCtx {
      param_value_li: vec![OwnedDatum::Int8(1)],
      ..SplitterCtx::default()
    },
  )
  .split(plan.root())?;
  assert_eq!(split.range_li.len(), 1);
  let range = &split.range_li[0];
  assert_ne!(*range, anydb_base::KeyRange::all());
  assert!(range.begin.as_key().is_some_and(|key| key.ends_with(&[1])));
  assert!(range.end.as_key().is_some_and(|key| key.ends_with(&[2])));
  Ok(())
}
