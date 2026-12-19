//! Scan DAG pushdown and bound conversion.

use super::*;

/// Compiles the splitter's DAG once when the pushed pipeline is safe to run
/// directly under the local plan.
///
/// The local plan is never rewritten, so only operators that preserve the row
/// set and the scan column shape may run in TiKV. `Selection`, `TopN` and
/// `Limit` only remove or truncate rows, which the local plan reapplies
/// idempotently; an identity projection keeps every scan column in place. A
/// shape-changing `Projection` ends the pushed prefix. A `PartialAgg` also ends
/// the pushed prefix, but it is kept as the last TiKV operator so the local
/// `FinalAgg` merges partial states instead of scanning raw rows again.
pub(super) fn build_scan_dag_map<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: &Rc<PlanIr>,
  leaf_li: &[LeafPushdown],
  param_value_li: &[OwnedDatum],
) -> PgResult<HashMap<PlanId, CompiledDag>> {
  let mut out = HashMap::with_capacity(leaf_li.len());
  for leaf in leaf_li {
    if let Some((scan_id, compiled)) = build_scan_dag(ctx, plan_rc, &leaf.plan, param_value_li)? {
      out.insert(scan_id, compiled);
    }
  }
  Ok(out)
}

/// Compiles the splitter's DAG of one leaf when its pushed pipeline is safe.
fn build_scan_dag<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: &Rc<PlanIr>,
  pushdown: &PushdownPlan,
  param_value_li: &[OwnedDatum],
) -> PgResult<Option<(PlanId, CompiledDag)>> {
  if !pushdown.has_tikv()
    || !ctx.overlay_empty
    || pushdown.has_join
    || !matches!(pushdown.scan_route, ScanRoute::HotTiKv)
    || (ctx.engine.store.real_transport.is_none() && ctx.engine.store.copr_client.is_none())
  {
    return Ok(None);
  }
  let Some(scan_id) = pushdown.scan_plan_id else {
    return Ok(None);
  };
  // A local-only scan has no TiKV range to push; the splitter already decided
  // the index or storage source cannot serve the request.
  if pushdown.local_li.contains(&LocalExec::KvScan) {
    return Ok(None);
  }
  let plan = PlanIr::as_ref(plan_rc);
  let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
    return Ok(None);
  };
  if ctx
    .transition_table_map
    .as_ref()
    .is_some_and(|map| map.contains_key(&scan.table_id))
  {
    return Ok(None);
  }
  // A row lock must stay on the coordinator. TiKV also cannot synthesize the
  // implicit `tableoid` / `xmin` columns, so those scans only push when no
  // expression reads a system column; the DAG then leaves them `NULL`.
  if plan.lock_li.iter().any(|spec| spec.plan == scan_id) {
    return Ok(None);
  }
  let scan_col_cnt = scan.col_li.end.saturating_sub(scan.col_li.start) as usize;
  if plan_reads_sys_col(&plan, scan_col_cnt, scan.sys_col_li.len()) {
    return Ok(None);
  }
  let meta = ctx.table_meta(scan.table_id)?;
  if ctx
    .engine
    .tier2
    .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
  {
    return Ok(None);
  }
  compile_leaf_scan_dag(plan_rc, pushdown, &meta, param_value_li)
}

/// Precompiles one pushable leaf scan after the caller's catalog guards pass.
///
/// Returns `None` when the splitter's pipeline has no prefix compatible with
/// the local scan shape. A DAG compilation failure is reported instead of
/// silently falling back to a local scan, so a splitter/compiler contract
/// mismatch stays observable.
fn compile_leaf_scan_dag(
  plan_rc: &Rc<PlanIr>,
  pushdown: &PushdownPlan,
  meta: &TableMeta,
  param_value_li: &[OwnedDatum],
) -> PgResult<Option<(PlanId, CompiledDag)>> {
  let plan = PlanIr::as_ref(plan_rc);
  let Some(scan_id) = pushdown.scan_plan_id else {
    return Ok(None);
  };
  let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
    return Ok(None);
  };
  let scan_col_cnt = scan.col_li.end.saturating_sub(scan.col_li.start) as usize;
  let Some((exec_li, logical_cnt)) = dag_prefix_exec_li(&plan, pushdown, scan_col_cnt) else {
    return Ok(None);
  };
  let mut prefix = pushdown.clone();
  prefix.exec_li = exec_li;
  prefix.output_offset_li = (0..u32::try_from(logical_cnt).unwrap_or(u32::MAX)).collect();
  // A descending table scan has no TiKV DAG shape; an ascending scan is
  // equivalent only when a `Sort` on this scan's unique consumption chain or
  // a pushed `TopN` re-establishes the requested order.
  let reordered = scan_has_sort_above(&plan, scan_id)
    || prefix
      .exec_li
      .iter()
      .any(|op| matches!(op, TiKvExec::TopN { .. }));
  if let Some(TiKvExec::TableScan { desc, .. }) = prefix.exec_li.first_mut()
    && *desc
  {
    if !reordered {
      return Ok(None);
    }
    *desc = false;
  }
  let compiled = compile_dag_plan::<PgDialect>(
    plan_rc.as_ref(),
    &prefix,
    DagCompileCtx::new(meta).with_param_value_li(param_value_li),
  )
  .map_err(exec_diag)?;
  Ok(Some((scan_id, compiled)))
}

/// Appends the child plans a query node consumes.
fn push_plan_child_li(node: &PlanNode, out: &mut Vec<PlanId>) {
  match node {
    PlanNode::Join(join) => {
      out.push(join.left);
      out.push(join.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      out.push(*left);
      out.push(*right);
    }
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => out.push(*input),
    PlanNode::Aggregate(agg) => out.push(agg.input),
    PlanNode::Window(window) => out.push(window.input),
    _ => {}
  }
}

/// Whether `scan_id` has a `Sort` ancestor on its unique consumption chain.
///
/// The walk starts at the main root and every subquery root, so an orphaned
/// `Sort` left behind by sort elimination or an unrelated branch never
/// qualifies. A shared or cyclic node stops the walk and reports `false`, so a
/// descending scan is never rewritten on an unproven chain.
fn scan_has_sort_above(plan: &PlanRef<'_>, scan_id: PlanId) -> bool {
  let node_cnt = plan.node_li.len();
  if scan_id.index() >= node_cnt {
    return false;
  }
  let mut parent_of: Vec<Option<PlanId>> = vec![None; node_cnt];
  let mut ambiguous = vec![false; node_cnt];
  let mut seen = vec![false; node_cnt];
  let mut stack: Vec<PlanId> = Vec::new();
  let mut child_li: Vec<PlanId> = Vec::new();
  let mut root_li: Vec<PlanId> = Vec::with_capacity(1 + plan.slot_li.len());
  root_li.push(plan.root);
  root_li.extend(plan.slot_li.iter().filter_map(|slot| match slot {
    Slot::Subquery(reference) => Some(reference.plan),
    _ => None,
  }));
  for root in root_li {
    if root.index() >= node_cnt || seen[root.index()] {
      continue;
    }
    stack.push(root);
    while let Some(id) = stack.pop() {
      if id.index() >= node_cnt || seen[id.index()] {
        continue;
      }
      seen[id.index()] = true;
      let Some(node) = plan.node(id) else {
        continue;
      };
      child_li.clear();
      push_plan_child_li(node, &mut child_li);
      for &child in &child_li {
        let index = child.index();
        if index >= node_cnt {
          continue;
        }
        match parent_of[index] {
          None => parent_of[index] = Some(id),
          Some(parent) if parent != id => ambiguous[index] = true,
          Some(_) => {}
        }
        if !seen[index] {
          stack.push(child);
        }
      }
    }
  }
  let mut current = scan_id;
  for _ in 0..node_cnt {
    if ambiguous[current.index()] {
      return false;
    }
    let Some(parent) = parent_of[current.index()] else {
      return false;
    };
    match plan.node(parent) {
      Some(PlanNode::Sort { .. }) => return true,
      Some(_) => current = parent,
      None => return false,
    }
  }
  false
}

/// Builds the longest pushed prefix whose output shape matches the local scan.
///
/// Returns the operators and the logical output width of the prefix.
pub(super) fn dag_prefix_exec_li(
  plan: &PlanRef<'_>,
  pushdown: &PushdownPlan,
  scan_col_cnt: usize,
) -> Option<(Vec<TiKvExec>, usize)> {
  let mut out = Vec::with_capacity(pushdown.exec_li.len());
  let mut logical_cnt = scan_col_cnt;
  for op in &pushdown.exec_li {
    match op {
      TiKvExec::TableScan { .. } | TiKvExec::IndexScan { .. } | TiKvExec::IndexLookUp { .. }
        if out.is_empty() =>
      {
        out.push(op.clone());
      }
      TiKvExec::Selection { .. } if !out.is_empty() => out.push(op.clone()),
      TiKvExec::Projection { expr_li } if !out.is_empty() => {
        if !is_identity_projection(plan, expr_li, scan_col_cnt) {
          break;
        }
        logical_cnt = expr_li.len();
        out.push(op.clone());
      }
      // A partial aggregate changes the row shape and is always the last
      // pushed operator; the local `FinalAgg` above it merges the partial
      // states of every region.
      TiKvExec::PartialAgg {
        group_by_li,
        agg_li,
        ..
      } if !out.is_empty() => {
        out.push(op.clone());
        logical_cnt = group_by_li.len().saturating_add(agg_li.len());
        break;
      }
      TiKvExec::TopN { .. } | TiKvExec::Limit { .. } if !out.is_empty() => out.push(op.clone()),
      _ => break,
    }
  }
  (!out.is_empty()).then_some((out, logical_cnt))
}

/// Whether any plan expression reads an implicit system column of the scan.
///
/// System columns are appended after the user columns, so a single-scan plan
/// cannot address that slot range for any other relation.
pub(super) fn plan_reads_sys_col(
  plan: &PlanRef<'_>,
  user_col_cnt: usize,
  sys_col_cnt: usize,
) -> bool {
  if sys_col_cnt == 0 {
    return false;
  }
  let start = u32::try_from(user_col_cnt).unwrap_or(u32::MAX);
  let end = start.saturating_add(u32::try_from(sys_col_cnt).unwrap_or(u32::MAX));
  plan
    .expr
    .node_li()
    .iter()
    .any(|node| matches!(node, ExprNode::Column(slot) if *slot >= start && *slot < end))
}

/// Whether `expr_li` re-projects every scan column in its scan slot order.
pub(super) fn is_identity_projection(
  plan: &PlanRef<'_>,
  expr_li: &[ExprId],
  scan_col_cnt: usize,
) -> bool {
  expr_li.len() == scan_col_cnt
    && expr_li.iter().enumerate().all(|(slot, expr)| {
      matches!(
        plan.expr.node(*expr),
        Some(ExprNode::Column(column)) if usize::try_from(*column).ok() == Some(slot)
      )
    })
}

/// Converts splitter range bound into base-table storage key spans.
///
/// Splitter ranges are memcomparable key-column bound, while a row key uses
/// the storage handle form. An integer handle drops its index tag; a Mode A
/// range drops the leading scope datum; every other handle is already a
/// memcomparable prefix. Bounds that cannot be proven are rejected so the
/// caller keeps the locally derived range.
pub(crate) fn pushdown_row_span_li(
  store: &TableStore,
  meta: &TableMeta,
  range_li: &[KeyRange],
) -> Option<KeySpanLi> {
  if range_li.is_empty() {
    return Some(Vec::new());
  }
  let int_handle = table_has_int_handle(meta);
  let mut out = Vec::with_capacity(range_li.len());
  for range in range_li {
    let begin = match &range.begin {
      KeyBound::Unbounded => None,
      KeyBound::Included(key) | KeyBound::Excluded(key) => {
        Some(range_key_suffix(meta, int_handle, key)?)
      }
    };
    let end = match &range.end {
      KeyBound::Unbounded => None,
      KeyBound::Excluded(key) => Some(range_key_suffix(meta, int_handle, key)?),
      KeyBound::Included(key) => {
        let suffix = range_key_suffix(meta, int_handle, key)?;
        strinc(&suffix)
      }
    };
    let (start, stop) = store.row_span(begin.as_deref(), end.as_deref());
    if stop.is_empty() || start < stop {
      out.push((start, stop));
    }
  }
  Some(out)
}

/// Converts one splitter range into the secondary index storage range.
///
/// The returned bound are already prefixed with the index key prefix, so
/// [`IndexLookUpExec::with_range`] can intersect them with its own base range.
pub(crate) fn pushdown_index_range(
  meta: &TableMeta,
  index: &IndexMeta,
  range_li: &[KeyRange],
) -> Option<KeySpan> {
  let [range] = range_li else {
    return None;
  };
  if matches!(range.begin, KeyBound::Unbounded) && matches!(range.end, KeyBound::Unbounded) {
    return None;
  }
  let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id).ok()?;
  let start = match &range.begin {
    KeyBound::Unbounded => Vec::new(),
    KeyBound::Included(key) | KeyBound::Excluded(key) => {
      let mut out = prefix.clone();
      out.extend_from_slice(index_key_suffix(meta, key)?);
      out
    }
  };
  let stop = match &range.end {
    KeyBound::Unbounded => Vec::new(),
    KeyBound::Excluded(key) => {
      let mut out = prefix;
      out.extend_from_slice(index_key_suffix(meta, key)?);
      out
    }
    KeyBound::Included(key) => {
      let suffix = index_key_suffix(meta, key)?;
      strinc(suffix).map(|next| {
        let mut out = prefix;
        out.extend_from_slice(&next);
        out
      })?
    }
  };
  if !start.is_empty() && !stop.is_empty() && start >= stop {
    return None;
  }
  Some((start, stop))
}

#[cfg(test)]
mod tests {
  use core::num::NonZeroU32;
  use std::rc::Rc;

  use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy};
  use anydb_catalog::{
    ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta,
  };
  use anydb_expr::{ExprId, ExprNode};
  use anydb_kv::ExecNode;
  use anydb_plan::{
    ExprTy, PlanId, PlanIr, PlanNode, ScanNode, ScanRoute, Slot, SubqueryKind, SubqueryRef,
    opt::{PushdownPlan, REQ_TYPE_DAG, ReadStrategy, TiKvExec},
  };

  use super::*;

  fn meta() -> TableMeta {
    let mut meta = TableMeta {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(2),
      schema_id: SchemaId::new(3),
      table_id: TableId::new(4),
      name: "t".into(),
      pg_oid: FIRST_USER_OID,
      phys_table_id: 1024,
      scope_id: None,
      temporary: false,
      unlogged: false,
      replica_identity: ReplicaIdentity::Default,
      replica_identity_index_id: None,
      relallfrozen: 0,
      table_version: 1,
      identity_col: None,
      column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
      constraint_li: Vec::new(),
      foreign_key_li: Vec::new(),
      index_li: Vec::new(),
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    };
    meta.constraint_li.push(ConstraintMeta {
      name: "t_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    });
    meta
  }

  fn scan_node(table_id: TableId) -> PlanNode {
    PlanNode::Scan(Box::new(ScanNode {
      table_id,
      schema_sig: 0,
      scope_id: None,
      col_li: 0..1,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    }))
  }

  fn plan_with(nodes: Vec<PlanNode>, root: PlanId) -> PlanIr {
    let mut plan = PlanIr::new();
    plan.node_li = nodes;
    plan.col_ref_li = vec![ColId::new(1)];
    plan.expr_node_li = vec![ExprNode::Column(0)];
    plan.expr_ty_li = vec![ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    }];
    plan.root = root;
    plan
  }

  fn pushdown_with(exec_li: Vec<TiKvExec>) -> PushdownPlan {
    PushdownPlan {
      exec_li,
      local_li: Vec::new(),
      read: ReadStrategy::store_batch(),
      range_li: Vec::new(),
      paging_size: 0,
      scope_id: None,
      has_join: false,
      runtime_filter: None,
      output_offset_li: Vec::new(),
      out_field_li: vec![SqlType::Int8],
      primary_col_id_li: vec![ColId::new(1)],
      req_type: REQ_TYPE_DAG,
      scan_route: ScanRoute::HotTiKv,
      scan_plan_id: Some(PlanId(0)),
      scan_table_id: Some(TableId::new(4)),
    }
  }

  fn desc_table_scan() -> TiKvExec {
    TiKvExec::TableScan {
      desc: true,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    }
  }

  #[test]
  fn r9p5b_unrelated_subquery_sort_does_not_rewrite_desc_scan() {
    let plan = plan_with(
      vec![
        scan_node(TableId::new(4)),
        PlanNode::Sort {
          input: PlanId(2),
          key_li: 0..0,
        },
        scan_node(TableId::new(4)),
      ],
      PlanId(0),
    );
    let mut plan = plan;
    plan.slot_li.push(Slot::Subquery(SubqueryRef {
      plan: PlanId(1),
      kind: SubqueryKind::Scalar,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }));
    let plan_rc = Rc::new(plan);
    let result = compile_leaf_scan_dag(
      &plan_rc,
      &pushdown_with(vec![desc_table_scan()]),
      &meta(),
      &[],
    )
    .expect("a descending scan without an own sort must stay local");
    assert!(
      result.is_none(),
      "an unrelated subquery sort must not rewrite the descending scan"
    );
  }

  #[test]
  fn r9p5b_own_sort_allows_desc_rewrite() {
    let plan_rc = Rc::new(plan_with(
      vec![
        scan_node(TableId::new(4)),
        PlanNode::Sort {
          input: PlanId(0),
          key_li: 0..0,
        },
      ],
      PlanId(1),
    ));
    let (_, compiled) = compile_leaf_scan_dag(
      &plan_rc,
      &pushdown_with(vec![desc_table_scan()]),
      &meta(),
      &[],
    )
    .expect("compilation succeeds")
    .expect("the local sort re-establishes the requested order");
    let ExecNode::TableScan { desc, .. } = &compiled.plan.root else {
      panic!("expected a table scan root");
    };
    assert!(
      !desc,
      "the DAG scan is rewritten to ascending below a local sort"
    );
  }

  #[test]
  fn r9p5b_dag_compile_failure_is_reported() {
    let plan_rc = Rc::new(plan_with(vec![scan_node(TableId::new(4))], PlanId(0)));
    let pushdown = pushdown_with(vec![
      TiKvExec::TableScan {
        desc: false,
        primary_col_id_li: vec![ColId::new(1)],
        scope_id: None,
      },
      TiKvExec::Selection {
        pred_li: vec![ExprId(99)],
      },
    ]);
    let err = compile_leaf_scan_dag(&plan_rc, &pushdown, &meta(), &[])
      .expect_err("a DAG compilation failure must surface instead of falling back");
    assert!(!err.message.is_empty());
  }
}
