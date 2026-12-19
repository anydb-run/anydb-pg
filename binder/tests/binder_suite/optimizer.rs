//! TiKV 9 range pruning, pushdown legality, read strategy and join ordering.

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyBound, KeyRange, OrgId, SchemaId, ScopeId, SqlType, TableId,
  TierPolicy,
};
use anydb_catalog::IndexMeta;
use anydb_expr::{ColumnHint, FuncId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::{
  Error, PlanIr, PlanNode, SchemaSnapshot,
  ir::{IndexScanNode, ScanNode},
  opt::{
    LocalExec, SCOPE_COL_ID, SCOPE_KEY_PREFIX, SplitterCtx, TiKvExec, TiKvPushdownSplitter,
    analyze_aggregate, detect_partition_top_n, normalize, prune_scan, register_scope_col,
    scope_range,
  },
};
use anydb_sql_dialect::PgDialect;
use hipstr::LocalHipStr;

use crate::{
  optimizer_support::{bind, filter_pred, first_node, plain_schema},
  support::{SharedTableSpec, shared_table},
};

fn mode_a_schema() -> Result<SchemaSnapshot, Error> {
  let mut snapshot = SchemaSnapshot::from_ddl("")?;
  snapshot.with_table(shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(100),
    name: "shared",
    scope_id: ScopeId::new(7),
    phys_table_id: 1_024,
    col_li: &[("id", SqlType::Int8), ("v", SqlType::Int8)],
  }));
  Ok(snapshot)
}

fn scope_bytes(scope: u64) -> Vec<u8> {
  let mut out = vec![SCOPE_KEY_PREFIX];
  out.extend_from_slice(&scope.to_be_bytes());
  out
}

#[test]
fn mode_a_ranges_are_clamped_into_the_scope() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT id FROM shared WHERE id >= 5 AND id < 9")?;
  let pred = filter_pred(&plan, plan.root()).ok_or(Error::InvalidPlan("missing filter"))?;
  let reference = plan.as_ref();
  let pruned = prune_scan(&reference, Some(pred), 0, Some(ScopeId::new(7)))?;
  assert!(!pruned.range_li.is_empty());
  let prefix = scope_bytes(7);
  let scope = scope_range(ScopeId::new(7));
  for range in &pruned.range_li {
    let begin = range
      .begin
      .as_key()
      .ok_or(Error::InvalidPlan("open begin"))?;
    let end = range.end.as_key().ok_or(Error::InvalidPlan("open end"))?;
    assert!(
      begin.starts_with(&prefix),
      "begin={begin:?} ranges={:?}",
      pruned.range_li
    );
    assert!(
      end.starts_with(&prefix),
      "end={end:?} ranges={:?}",
      pruned.range_li
    );
    if let (KeyBound::Included(begin), KeyBound::Excluded(end)) =
      (scope.begin.clone(), scope.end.clone())
    {
      assert!(begin <= range.begin.as_key().unwrap_or_default().to_vec());
      assert!(range.end.as_key().unwrap_or_default() < end.as_slice());
    }
  }
  Ok(())
}

#[test]
fn range_normalization_merges_overlapping_intervals() {
  let range_li = normalize(vec![
    KeyRange::new(b"a", b"c"),
    KeyRange::new(b"b", b"d"),
    KeyRange::new(b"x", b"z"),
  ]);
  assert_eq!(range_li.len(), 2);
}

#[test]
fn scope_column_is_registered_at_position_zero() {
  let mut primary = vec![ColId::new(3), ColId::new(4)];
  register_scope_col(&mut primary, Some(ScopeId::new(7)));
  assert_eq!(primary.first(), Some(&SCOPE_COL_ID));

  let mut plain = vec![ColId::new(3)];
  register_scope_col(&mut plain, None);
  assert_eq!(plain.first(), Some(&ColId::new(3)));
}

#[test]
fn table_scan_exec_carries_scope_and_primary_columns() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT id FROM shared")?;
  let reference = plan.as_ref();
  let split =
    TiKvPushdownSplitter::<PgDialect>::new(reference, SplitterCtx::default()).split(plan.root())?;
  assert_eq!(split.scope_id, Some(ScopeId::new(7)));
  let scan = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::TableScan {
        primary_col_id_li,
        scope_id,
        ..
      } => Some((primary_col_id_li, scope_id)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing table scan"))?;
  assert_eq!(*scan.1, Some(ScopeId::new(7)));
  assert_eq!(scan.0.first(), Some(&SCOPE_COL_ID));
  assert_eq!(split.primary_col_id_li.len(), 1);
  assert_eq!(split.primary_col_id_li.first(), Some(&SCOPE_COL_ID));
  Ok(())
}

#[test]
fn projectless_table_scan_reports_output_offset() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let plan = plan.with_root(node);
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(split.output_offset_li, vec![0, 1, 2]);
  assert!(split.primary_col_id_li.is_empty());
  Ok(())
}

#[test]
fn projectless_index_scan_reports_scope_handle_and_offset() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let plan = plan.with_root(node);
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(split.output_offset_li, vec![0, 1]);
  assert_eq!(split.primary_col_id_li.first(), Some(&SCOPE_COL_ID));
  let index = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::IndexScan {
        primary_col_id_li,
        primary_col_id_len,
        ..
      } => Some((primary_col_id_li, *primary_col_id_len)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing index scan"))?;
  assert_eq!(index.0.first(), Some(&SCOPE_COL_ID));
  assert_eq!(index.1, 2);
  Ok(())
}

#[test]
fn include_index_routes_to_local_kv_scan() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..0,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let plan = plan.with_root(node);
  let mut meta = IndexMeta::new(
    IndexId::new(1),
    LocalHipStr::from(String::from("idx")).as_str(),
    10_000,
    vec![ColId::new(1)],
  );
  meta.include_col_li = vec![ColId::new(2)];
  let ctx = SplitterCtx {
    index_meta: Some(meta),
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::IndexScan { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::KvScan)));
  Ok(())
}

#[test]
fn index_without_include_pushes_index_scan() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..0,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let plan = plan.with_root(node);
  let ctx = SplitterCtx::default();
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  let index = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::IndexScan {
        primary_col_id_len,
        scope_id,
        ..
      } => Some((*primary_col_id_len, *scope_id)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing index scan"))?;
  assert_eq!(index.0, 2);
  assert_eq!(index.1, Some(ScopeId::new(3)));
  Ok(())
}

#[test]
fn integer_avg_pushes_with_an_exact_decimal_partial_state() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT avg(v) FROM shared")?;
  let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
    .and_then(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let analysis = analyze_aggregate(&plan.as_ref(), &agg, &[]);
  assert!(analysis.pushable);
  assert!(analysis.partial.is_some());

  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::PartialAgg { .. })));
  Ok(())
}

#[test]
fn variance_stays_local_without_an_exact_wire_encoding() -> Result<(), Error> {
  let schema = mode_a_schema()?;
  let plan = bind(&schema, "SELECT var_samp(v) FROM shared")?;
  let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
    .and_then(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let analysis = analyze_aggregate(&plan.as_ref(), &agg, &[]);
  assert!(!analysis.pushable);
  assert_eq!(analysis.partial, None);
  Ok(())
}

#[test]
fn blacklisted_aggregates_stay_local() -> Result<(), Error> {
  let schema = plain_schema()?;
  let case_li = [
    "SELECT count(DISTINCT id) FROM plain",
    "SELECT count(*) FILTER (WHERE id > 0) FROM plain",
    "SELECT string_agg(name, ',' ORDER BY id) FROM plain",
  ];
  for sql in case_li {
    let plan = bind(&schema, sql)?;
    let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
      .and_then(|node| match node {
        PlanNode::Aggregate(agg) => Some(agg.clone()),
        _ => None,
      })
      .ok_or(Error::InvalidPlan("missing aggregate"))?;
    let analysis = analyze_aggregate(&plan.as_ref(), &agg, &[]);
    assert!(!analysis.pushable, "unexpected pushdown for {sql}");
    assert!(analysis.reason.is_some());
  }
  Ok(())
}

#[test]
fn unbounded_numeric_aggregate_stays_local() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(&schema, "SELECT sum(v) FROM plain")?;
  let agg = first_node(&plan, |node| matches!(node, PlanNode::Aggregate(_)))
    .and_then(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let hint_li = [
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Numeric),
    ColumnHint::new(SqlType::Vector),
  ];
  let analysis = analyze_aggregate(&plan.as_ref(), &agg, &hint_li);
  assert!(!analysis.pushable);
  Ok(())
}

#[test]
fn partition_top_n_disables_paging_and_keeps_stage_two() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT id FROM plain QUALIFY row_number() OVER (PARTITION BY name ORDER BY id) <= 5",
  )?;
  let window = first_node(&plan, |node| matches!(node, PlanNode::Window(_)))
    .and_then(|node| match node {
      PlanNode::Window(window) => Some(window.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing window"))?;
  let topn = detect_partition_top_n(&plan.as_ref(), &window, Some(5))
    .ok_or(Error::InvalidPlan("missing partition top-N"))?;
  assert!(!topn.partition_by.is_empty());

  let ctx = SplitterCtx {
    col_hint_li: vec![
      ColumnHint::new(SqlType::Int8).with_not_null(),
      ColumnHint::new(SqlType::Text),
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Float8),
      ColumnHint::new(SqlType::Vector),
    ],
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())?;
  let pushed = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::TopN {
        partition_by_li,
        paging_size,
        ..
      } => Some((partition_by_li.clone(), *paging_size)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing top-N"))?;
  assert!(!pushed.0.is_empty());
  assert_eq!(pushed.1, 0);
  assert_eq!(split.paging_size, 0);
  assert!(split.has_local(|local| matches!(local, LocalExec::WindowAgg)));
  assert!(split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));
  Ok(())
}

#[test]
fn vector_top_n_pushes_without_paging() -> Result<(), Error> {
  let schema = plain_schema()?;
  let plan = bind(
    &schema,
    "SELECT id FROM plain ORDER BY emb <-> emb ASC NULLS FIRST LIMIT 5",
  )?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  let topn = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::TopN {
        vector_metric,
        paging_size,
        ..
      } => Some((*vector_metric, *paging_size)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing vector top-N"))?;
  assert_eq!(topn.0, Some(FuncId::VecL2Distance));
  assert_eq!(topn.1, 0);
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  Ok(())
}
