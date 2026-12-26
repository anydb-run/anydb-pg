//! Range pruning, RLS barriers, join ordering and runtime filters.

use core::num::{NonZeroU32, NonZeroUsize};

use anydb_base::{ColId, KeyBound, KeyRange, RoleId, SQLSTATE_UNDEFINED_OBJECT, SqlType};
use anydb_expr::{ExprNode, ParamValue};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  Error, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
  opt::{
    AnalyzePlan, ColumnStat, JoinEdge, JoinKindPlan, RelStat, ReorderAlgorithm, RuntimeFilterKind,
    keyrange::prune_scan_with_params, literal_key_bytes, prune_scan, reorder,
  },
};
use equi_depth::Histogram;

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
fn analyze_index_preserves_leading_columns() {
  let cols = vec![ColId::new(3), ColId::new(1)];
  let plan = AnalyzePlan::index(1024, 8, cols.clone(), NonZeroU32::new(512).unwrap());
  assert_eq!(plan.index_id, Some(8));
  assert_eq!(plan.column_id_li, cols);
}

#[test]
fn histogram_and_count_min_sketch_estimate_selectivity() {
  let sample_li = vec![1.0, 1.0, 2.0, 3.0, 4.0, 5.0, 5.0, 9.0];
  let histogram = Histogram::build(sample_li.clone(), NonZeroUsize::new(4).unwrap());
  assert!(histogram.selectivity_range(Some(1.0), Some(5.0)) > 0.5);
  assert_eq!(histogram.selectivity_range(Some(100.0), Some(200.0)), 0.0);

  let stat = ColumnStat::from_sample(SqlType::Int8, &sample_li, 8, 4);
  assert_eq!(stat.selectivity_eq(1.0), 0.25);
  assert_eq!(stat.selectivity_eq(2.0), 0.125);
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
  let scan = first_node(&plan, |node| matches!(node, PlanNode::Scan(_)))
    .and_then(|node| match node {
      PlanNode::Scan(scan) => Some(scan.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing scan"))?;
  let pruned = prune_scan(
    &plan.as_ref(),
    scan.filter,
    scan.key_slot.unwrap_or_default(),
  )?;
  assert!(
    pruned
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
  let scan = first_node(&plan, |node| matches!(node, PlanNode::Scan(_)))
    .and_then(|node| match node {
      PlanNode::Scan(scan) => Some(scan.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing scan"))?;
  let pruned = prune_scan(
    &plan.as_ref(),
    scan.filter,
    scan.key_slot.unwrap_or_default(),
  )?;
  assert!(
    pruned
      .range_li
      .iter()
      .any(|range| matches!(range.begin, KeyBound::Included(_))),
    "the leakproof policy predicate may still prune"
  );
  assert!(
    filter_pred(&plan, plan.root()).is_some(),
    "the user predicate must remain above the RLS scan"
  );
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
  let key_slot = scan.key_slot.unwrap_or_default();
  let pruned = prune_scan(&reference, Some(pred), key_slot)?;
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
fn pg19_virtual_catalogs_and_unknown_type_sqlstate() -> Result<(), Error> {
  let schema = plain_schema()?;
  for (sql, expected_col) in [
    (
      "SELECT gss_authenticated FROM pg_stat_gssapi",
      "gss_authenticated",
    ),
    ("SELECT usename FROM pg_user", "usename"),
    ("SELECT seqrelid FROM pg_sequence", "seqrelid"),
    ("SELECT datlocale FROM pg_database", "datlocale"),
  ] {
    let plan = bind(&schema, sql)?;
    assert_eq!(plan.output_li().len(), 1, "{sql}");
    assert_eq!(plan.as_ref().output_name(0), Some(expected_col), "{sql}");
  }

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
  let pred = filter_pred(&plan, plan.root()).ok_or(Error::InvalidPlan("missing filter"))?;
  let scan = first_node(&plan, |node| matches!(node, PlanNode::Scan(_)))
    .and_then(|node| match node {
      PlanNode::Scan(scan) => Some(scan.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing scan"))?;
  let key_slot = scan.key_slot.unwrap_or_default();
  let reference = plan.as_ref();

  let unpruned = prune_scan_with_params(&reference, Some(pred), key_slot, &[None])?;
  assert_eq!(unpruned.range_li.len(), 1);
  assert_eq!(unpruned.range_li[0], KeyRange::all());

  let pruned = prune_scan_with_params(
    &reference,
    Some(pred),
    key_slot,
    &[Some(ParamValue::Int(1))],
  )?;
  assert_eq!(pruned.range_li.len(), 1);
  let range = &pruned.range_li[0];
  assert_ne!(*range, KeyRange::all());
  assert!(range.begin.as_key().is_some_and(|key| key.ends_with(&[1])));
  assert!(range.end.as_key().is_some_and(|key| key.ends_with(&[2])));
  Ok(())
}
