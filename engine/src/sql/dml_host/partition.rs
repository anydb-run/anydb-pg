//! Partition child enumeration and row routing for DML statements.

use core::slice;

use anydb_base::DatabaseId;
use anydb_exec::{EvalEnv, EvalScratch, eval_expr_with_env};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_partition::{BoundValue, PartPred, PartValue, PartitionDirectory};
use anydb_plan::{CatalogView, Slot};
use anydb_spi_kv::KvStore;
use anydb_sql_dialect::NoSysView;

use super::*;
use crate::engine::{EmbedCatalog, OrgId};

pub(in crate::sql) type TargetStoreSpec = (String, TableMeta, TableStore);

/// Every leaf store a statement may read or write, including partition children.
pub(super) fn collect_target_store_li<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  collect_leaf_store_li_with(
    bridge.engine,
    bridge.auth,
    bridge.catalog.as_deref(),
    table,
    handle,
  )
}

/// Every leaf store of `table`, including nested partitions, without needing a bridge.
pub(in crate::sql) fn collect_leaf_store_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  collect_leaf_store_li_with(engine, auth, None, table, handle)
}

fn collect_leaf_store_li_with<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  if engine
    .tier2
    .is_partitioned(table.org_id, table.db_id, table.table_id)
  {
    let mut out = Vec::new();
    let mut stack = engine
      .tier2
      .partition_child_li(table.org_id, table.db_id, table.table_id);
    let dir = engine.catalog.dir.borrow();
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      if engine
        .tier2
        .is_partitioned(table.org_id, table.db_id, child_id)
      {
        stack.extend(
          engine
            .tier2
            .partition_child_li(table.org_id, table.db_id, child_id),
        );
        continue;
      }
      if let Some(child_meta) = catalog
        .and_then(|cat| cat.table_by_id(child_id))
        .map(|snap| snap.meta.clone())
        .or_else(|| {
          dir
            .table_by_id(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              child_id,
            )
            .map(|embed| embed.meta.clone())
        })
      {
        let store =
          TableStore::new(child_meta.clone(), handle_col(&child_meta)).map_err(store_error_diag)?;
        out.push((route.child_name, child_meta, store));
      }
    }
    return Ok(out);
  }
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  Ok(vec![(table.name.as_str().to_owned(), table.clone(), store)])
}

/// Routes one row down to its leaf partition and returns that child's store.
pub(super) fn resolve_target_partition<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  parent: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<(TableMeta, TableStore)> {
  let mut current_meta = parent.clone();
  // Each level addresses its own `ColId`s, so a deeper level routes with the
  // row remapped by column name instead of reusing the parent identifiers.
  let mut current_row = row.to_vec();
  loop {
    let key_col_li = bridge
      .engine
      .tier2
      .partition_key_col_li(
        current_meta.org_id,
        current_meta.db_id,
        current_meta.table_id,
      )
      .unwrap_or_default();
    let mut tuple: Vec<PartValue> = Vec::with_capacity(key_col_li.len());
    for cid in key_col_li {
      let val = col_value(&current_row, cid);
      // A NOT NULL partition key must report the column violation instead of
      // failing the route as a check violation. PostgreSQL reports `23502`
      // before it tries to place the row.
      if val.is_null()
        && let Some(column) = current_meta.column(cid)
        && column.not_null
      {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(current_meta.name.as_str())
          .with_column(column.name.as_str()),
        ));
      }
      let pv = datum_to_part_value(&val).ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "no partition of relation \"{}\" found for row",
            current_meta.name.as_str()
          ),
        )
      })?;
      tuple.push(pv);
    }
    let route = bridge
      .engine
      .tier2
      .route_partition_row(
        current_meta.org_id,
        current_meta.db_id,
        current_meta.table_id,
        &[tuple],
      )
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!(
            "partition directory for \"{}\" missing",
            current_meta.name.as_str()
          ),
        )
      })?
      .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err))?;
    let child_meta = bridge
      .catalog
      .as_deref()
      .and_then(|cat| cat.table_by_id(TableId::new(route.table_id)))
      .map(|snap| snap.meta.clone())
      .or_else(|| {
        bridge
          .engine
          .catalog
          .dir
          .borrow()
          .table_by_id(
            OrgId::new(bridge.auth.tenant_id.get()),
            DatabaseId::new(bridge.auth.db_id.get()),
            TableId::new(route.table_id),
          )
          .map(|embed| embed.meta.clone())
      })
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("child partition \"{}\" does not exist", route.child_name),
        )
      })?;
    if bridge
      .engine
      .tier2
      .is_partitioned(child_meta.org_id, child_meta.db_id, child_meta.table_id)
    {
      current_row = remap_row_if_needed(&current_meta, &child_meta, &current_row);
      current_meta = child_meta;
      continue;
    }
    let handle = handle_col(&child_meta);
    let child_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
    return Ok((child_meta, child_store));
  }
}

/// Rejects a direct DML row that does not belong to the target leaf partition.
///
/// A direct write to a leaf cannot rely on `route_target`, because the leaf has
/// no child scheme of its own. Every ancestor partition must route the same
/// row back down to this exact physical table, otherwise the row would be
/// invisible to parent scans and could duplicate another leaf's key.
pub(super) fn validate_partition_boundary<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> PgResult<()> {
  let mut child_id = table.table_id;
  let mut depth = 0_u32;
  while let Some(parent_id) = bridge.engine.tier2.parent_of_child(
    OrgId::new(bridge.auth.tenant_id.get()),
    DatabaseId::new(bridge.auth.db_id.get()),
    child_id,
  ) {
    depth = depth.saturating_add(1);
    if depth > 64 {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "partition ancestor chain is too deep",
      ));
    }
    let parent_meta = bridge
      .engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(bridge.auth.tenant_id.get()),
        DatabaseId::new(bridge.auth.db_id.get()),
        parent_id,
      )
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("partition ancestor \"{parent_id:?}\" does not exist"),
        )
      })?;
    // Rebuild the ancestor-order row directly from the leaf table descriptor,
    // matching columns by name so arbitrary nested ColId layouts stay aligned.
    let ancestor_img = image::image_of(&parent_meta, table, projection, row);
    let pair_li: Vec<(ColId, OwnedDatum)> = parent_meta
      .column_li
      .iter()
      .enumerate()
      .filter(|(_, column)| !column.dropped)
      .map(|(ord, column)| {
        (
          column.col_id,
          ancestor_img
            .val_li
            .get(ord)
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        )
      })
      .collect();
    let (routed_meta, _) = resolve_target_partition(bridge, &parent_meta, &pair_li)?;
    // A nested intermediate partition has its own descriptor, so the routed
    // leaf is a descendant rather than the same physical table.
    let mut routed_id = routed_meta.table_id;
    let mut in_target_subtree = routed_id == table.table_id;
    let mut hops = 0_u32;
    while !in_target_subtree && hops < 64 {
      hops = hops.saturating_add(1);
      let Some(ancestor_id) = bridge.engine.tier2.parent_of_child(
        OrgId::new(bridge.auth.tenant_id.get()),
        DatabaseId::new(bridge.auth.db_id.get()),
        routed_id,
      ) else {
        break;
      };
      if ancestor_id == table.table_id {
        in_target_subtree = true;
        break;
      }
      routed_id = ancestor_id;
    }
    if !in_target_subtree {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "new row for relation \"{}\" does not satisfy partition bound of relation \"{}\"",
            table.name.as_str(),
            parent_meta.name.as_str()
          ),
        )
        .with_table(table.name.as_str()),
      ));
    }
    child_id = parent_id;
  }
  Ok(())
}

fn dml_part_cmp(
  plan: &PlanRef<'_>,
  expr: ExprId,
  proj: &[ColId],
  slot: &SlotValue,
  now_micro: i64,
) -> Option<(ColId, BinaryOp, PartValue)> {
  fn is_static(plan: &PlanRef<'_>, id: ExprId) -> bool {
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Param(s) => matches!(
        plan.slot_li.get(*s as usize),
        Some(Slot::Literal(_) | Slot::Param(_))
      ),
      ExprNode::Unary { arg, .. } => is_static(plan, *arg),
      ExprNode::Cast { arg, type_mod, .. } => *type_mod < 0 && is_static(plan, *arg),
      n => {
        matches!(
          n,
          ExprNode::Null | ExprNode::Bool(_) | ExprNode::Int1(_) | ExprNode::Uint1(_)
        ) || matches!(
          n,
          ExprNode::Int2(_) | ExprNode::Uint2(_) | ExprNode::Int4(_) | ExprNode::Uint4(_)
        ) || matches!(
          n,
          ExprNode::Int8(_) | ExprNode::Uint8(_) | ExprNode::Float4(_) | ExprNode::Float8(_)
        ) || matches!(
          n,
          ExprNode::Text(_) | ExprNode::Bytea(_) | ExprNode::Uuid(_)
        )
      }
    }
  }
  let ExprNode::Binary { op, left, right } = plan.expr.node(expr)? else {
    return None;
  };
  let col_at = |id| match plan.expr.node(id) {
    Some(ExprNode::Column(s)) => proj.get(*s as usize).copied(),
    _ => None,
  };
  let (col, norm_op, val_expr) = if let Some(c) = col_at(*left) {
    (c, *op, *right)
  } else {
    let c = col_at(*right)?;
    let flipped = match *op {
      BinaryOp::Lt => BinaryOp::Gt,
      BinaryOp::Le => BinaryOp::Ge,
      BinaryOp::Gt => BinaryOp::Lt,
      BinaryOp::Ge => BinaryOp::Le,
      other => other,
    };
    (c, flipped, *left)
  };
  if !matches!(
    norm_op,
    BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
  ) || !is_static(plan, val_expr)
  {
    return None;
  }
  let mut env = EvalEnv::<NoSysView>::pg();
  env.now_micro = Some(now_micro);
  env.effect = slot.effect.as_deref();
  let datum =
    eval_expr_with_env(plan, val_expr, &[], slot, &mut EvalScratch::new(plan), env).ok()?;
  let val = (!datum.is_null())
    .then(|| datum_to_part_value(&datum))
    .flatten()?;
  Some((col, norm_op, val))
}

#[derive(Default)]
struct DmlPartCond {
  eq_li: Vec<(ColId, PartValue)>,
  in_li: Vec<(ColId, Vec<PartValue>)>,
  range_li: Vec<(ColId, BinaryOp, PartValue)>,
}

impl DmlPartCond {
  fn level_pred(&self, key_col_li: &[ColId]) -> PartPred {
    let mut prefix = Vec::with_capacity(key_col_li.len());
    for &col in key_col_li {
      match self.eq_li.iter().find(|(c, _)| *c == col) {
        Some((_, val)) => prefix.push(val.clone()),
        None => break,
      }
    }
    if prefix.len() == key_col_li.len() && !key_col_li.is_empty() {
      return PartPred::Point(prefix);
    }
    if prefix.len() + 1 != key_col_li.len() {
      return PartPred::All;
    }
    let col = key_col_li[prefix.len()];
    if let Some((_, val_li)) = self.in_li.iter().find(|(c, _)| *c == col) {
      let keys = val_li
        .iter()
        .map(|v| [prefix.as_slice(), slice::from_ref(v)].concat())
        .collect();
      return PartPred::PointList(keys);
    }
    type PartBound = Option<(PartValue, bool)>;
    let (mut lo, mut hi): (PartBound, PartBound) = (None, None);
    for (_, op, val) in self.range_li.iter().filter(|(cid, ..)| *cid == col) {
      let (is_lo, inc) = (
        matches!(op, BinaryOp::Ge | BinaryOp::Gt),
        matches!(op, BinaryOp::Ge | BinaryOp::Le),
      );
      let slot = if is_lo { &mut lo } else { &mut hi };
      if slot
        .as_ref()
        .is_none_or(|(o, _)| if is_lo { val > o } else { val < o })
      {
        *slot = Some((val.clone(), inc));
      } else if let Some((o, oi)) = slot
        && val == o
      {
        *oi &= inc;
      }
    }
    if lo.is_none() && hi.is_none() {
      return PartPred::All;
    }
    let (lb, li) = lo.map_or((BoundValue::Min, true), |(v, i)| (BoundValue::Value(v), i));
    let (ub, ui) = hi.map_or((BoundValue::Max, true), |(v, i)| (BoundValue::Value(v), i));
    let (mut lower, mut upper): (Vec<_>, Vec<_>) = (
      prefix.iter().cloned().map(BoundValue::Value).collect(),
      prefix.into_iter().map(BoundValue::Value).collect(),
    );
    lower.push(lb);
    upper.push(ub);
    PartPred::Range {
      lower,
      upper,
      lower_inclusive: li,
      upper_inclusive: ui,
    }
  }
}

fn child_part_dir<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: TableId,
) -> PgResult<PartitionDirectory> {
  engine
    .tier2
    .partition_directory(org_id, db_id, table_id)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "partition directory missing"))
}

fn collect_all_leaf_phys<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  part_dir: &PartitionDirectory,
  keep: &mut HashSet<i64>,
) -> PgResult<()> {
  for part in part_dir.root().part_li() {
    if !part.meta.state.is_readable() {
      continue;
    }
    let child_id = TableId::new(part.meta.table_id);
    if engine.tier2.is_partitioned(org_id, db_id, child_id) {
      let child_dir = child_part_dir(engine, org_id, db_id, child_id)?;
      collect_all_leaf_phys(engine, org_id, db_id, &child_dir, keep)?;
    } else {
      keep.insert(part.meta.phys_table_id);
    }
  }
  Ok(())
}

/// Returns `Ok(None)` when the entire subtree has `PartPred::All` (no `prune`
/// call or leaf `HashSet` needed), or `Ok(Some(keep))` with surviving leaves.
fn collect_pruned_leaf_phys<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  part_dir: &PartitionDirectory,
  cond: &DmlPartCond,
) -> PgResult<Option<HashSet<i64>>> {
  let pred = cond.level_pred(part_dir.root().key_col_li());
  if matches!(pred, PartPred::All) {
    let part_li = part_dir.root().part_li();
    let has_sub = part_li.iter().any(|part| {
      part.meta.state.is_readable()
        && engine
          .tier2
          .is_partitioned(org_id, db_id, TableId::new(part.meta.table_id))
    });
    if !has_sub {
      return Ok(None);
    }
    let mut keep: Option<HashSet<i64>> = None;
    for (idx, part) in part_li.iter().enumerate() {
      if !part.meta.state.is_readable() {
        continue;
      }
      let child_id = TableId::new(part.meta.table_id);
      if engine.tier2.is_partitioned(org_id, db_id, child_id) {
        let child_dir = child_part_dir(engine, org_id, db_id, child_id)?;
        match collect_pruned_leaf_phys(engine, org_id, db_id, &child_dir, cond)? {
          None => {
            if let Some(set) = &mut keep {
              collect_all_leaf_phys(engine, org_id, db_id, &child_dir, set)?;
            }
          }
          Some(sub) => {
            let set = match &mut keep {
              Some(set) => set,
              None => {
                let mut set = HashSet::default();
                for prev in &part_li[..idx] {
                  if !prev.meta.state.is_readable() {
                    continue;
                  }
                  let prev_id = TableId::new(prev.meta.table_id);
                  if engine.tier2.is_partitioned(org_id, db_id, prev_id) {
                    let prev_dir = child_part_dir(engine, org_id, db_id, prev_id)?;
                    collect_all_leaf_phys(engine, org_id, db_id, &prev_dir, &mut set)?;
                  } else {
                    set.insert(prev.meta.phys_table_id);
                  }
                }
                keep.insert(set)
              }
            };
            set.extend(sub);
          }
        }
      } else if let Some(set) = &mut keep {
        set.insert(part.meta.phys_table_id);
      }
    }
    return Ok(keep);
  }
  let pruned = part_dir
    .prune(&[pred])
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let mut keep = HashSet::default();
  for child in pruned {
    let child_id = TableId::new(child.table_id);
    if engine.tier2.is_partitioned(org_id, db_id, child_id) {
      let child_dir = child_part_dir(engine, org_id, db_id, child_id)?;
      match collect_pruned_leaf_phys(engine, org_id, db_id, &child_dir, cond)? {
        None => collect_all_leaf_phys(engine, org_id, db_id, &child_dir, &mut keep)?,
        Some(sub) => keep.extend(sub),
      }
    } else {
      keep.insert(child.phys_table_id);
    }
  }
  Ok(Some(keep))
}

type PrunedLeafStore = (String, TableMeta, TableStore);

/// Prunes DML leaf stores against static partition-key predicates extracted from
/// `filter_opt`, returning `store_li` untouched when the predicate imposes no
/// partition-key constraint (`PartPred::All` on the whole tree).
pub(super) fn prune_dml_store_li<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  filter_opt: Option<ExprId>,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  store_li: Vec<PrunedLeafStore>,
) -> PgResult<Vec<PrunedLeafStore>> {
  let Some(filter) = (store_li.len() > 1).then_some(filter_opt).flatten() else {
    return Ok(store_li);
  };
  let Some(root_dir) =
    bridge
      .engine
      .tier2
      .partition_directory(table.org_id, table.db_id, table.table_id)
  else {
    return Ok(store_li);
  };
  let proj: Vec<ColId> = table
    .column_li
    .iter()
    .filter(|c| !c.dropped)
    .map(|c| c.col_id)
    .collect();
  let (mut cond, mut stack) = (DmlPartCond::default(), vec![filter]);
  while let Some(id) = stack.pop() {
    match plan_ref.expr.node(id) {
      Some(ExprNode::And(l, r)) => stack.extend([*r, *l]),
      Some(ExprNode::Or(..)) => {
        let (mut or_stack, mut branches) = (vec![id], Vec::new());
        while let Some(oid) = or_stack.pop() {
          match plan_ref.expr.node(oid) {
            Some(ExprNode::Or(l, r)) => or_stack.extend([*r, *l]),
            _ => branches.push(oid),
          }
        }
        let mut parsed = branches.iter().filter_map(|b| {
          let (c, op, v) = dml_part_cmp(plan_ref, *b, &proj, slot, bridge.stmt_now_micro)?;
          (op == BinaryOp::Eq).then_some((c, v))
        });
        if branches.len() >= 2
          && let Some((first_c, first_v)) = parsed.next()
        {
          let mut vals = vec![first_v];
          if parsed.all(|(c, v)| {
            vals.push(v);
            c == first_c
          }) && vals.len() == branches.len()
            && !cond.in_li.iter().any(|(c, _)| *c == first_c)
          {
            cond.in_li.push((first_c, vals));
          }
        }
      }
      _ => {
        if let Some((col, op, val)) = dml_part_cmp(plan_ref, id, &proj, slot, bridge.stmt_now_micro)
        {
          if op == BinaryOp::Eq && !cond.eq_li.iter().any(|(c, _)| *c == col) {
            cond.eq_li.push((col, val));
          } else if op != BinaryOp::Eq {
            cond.range_li.push((col, op, val));
          }
        }
      }
    }
  }
  if cond.eq_li.is_empty() && cond.in_li.is_empty() && cond.range_li.is_empty() {
    return Ok(store_li);
  }
  let Some(keep) =
    collect_pruned_leaf_phys(bridge.engine, table.org_id, table.db_id, &root_dir, &cond)?
  else {
    return Ok(store_li);
  };
  Ok(
    store_li
      .into_iter()
      .filter(|(_, meta, _)| keep.contains(&meta.phys_table_id))
      .collect(),
  )
}
