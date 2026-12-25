//! DML target row discovery and partition remapping.

use core::slice;

use anydb_exec::{
  EvalEnv, EvalScratch, IndexLookUpExec, PhysExec, ScanExec, SetOpExec, TableScanExec,
  eval_expr_with_env,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_partition::{BoundValue, PartPred, PartValue};
use anydb_plan::Slot;
use anydb_spi_kv::KvStore;
use anydb_sql_dialect::NoSysView;
use anydb_sql_ir::SetOpKind;
use anydb_tuple::RowKeyAad;

use super::*;
use crate::{sql::ddl::compile_index_spec, tier2::datum_to_part_value};

/// Rows fetched by one storage page.
///
/// Every unbounded table walk pages by this fixed batch instead of asking for
/// `u32::MAX` rows, so a large relation never materializes in one request.
pub(crate) const SCAN_PAGE: u32 = 1_024;

/// One decoded DML candidate row together with its physical store handle.
pub(super) struct DmlTargetRow {
  pub(super) handle: Handle,
  pub(super) val_li: Vec<(ColId, OwnedDatum)>,
}

pub(super) async fn target_input_exec<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  table: &TableMeta,
  handle: ColId,
  filter_opt: Option<ExprId>,
) -> PgResult<(Box<PhysExec<B>>, usize)> {
  let raw_store_li = super::partition::collect_target_store_li(ctx.bridge, table, handle)?;
  let store_li = prune_dml_store_li(
    ctx.bridge,
    table,
    filter_opt,
    ctx.plan_ref,
    ctx.slot,
    raw_store_li,
  );
  let pk_col_li = target_pk_col_li(table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
  let full = TableStore::new(table.clone(), handle)
    .map_err(store_error_diag)?
    .full_projection();
  let mut out_ty = input_type_li(table, &full);
  if pk_col_li.is_empty() {
    out_ty.push(SqlType::Int8);
  }
  if store_li.is_empty() {
    return Ok((values_exec(out_ty, Vec::new()), 0));
  }
  if pk_col_li.is_empty() {
    let mut txn = ctx.bridge.txn.lock().await;
    let row_li = load_dml_target_row_li(&mut txn, ctx, table, filter_opt, &store_li).await?;
    return Ok((
      values_exec(out_ty, target_input_row_li(&row_li, true)),
      row_li.len(),
    ));
  }
  if let Some(filter) = filter_opt {
    if let Some(handle_li) = extract_pk_point_handle_li(
      ctx.plan_ref,
      &[filter],
      table,
      None,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) && all_same_pk_layout(table, &store_li)?
    {
      let mut txn = ctx.bridge.txn.lock().await;
      let row_li = batch_get_target_rows(&mut txn, table, &store_li, &handle_li).await?;
      return Ok((values_exec(out_ty, target_input_row_li(&row_li, false)), 0));
    }
    if let Some(range_li) = extract_dml_pk_range_li(
      ctx.plan_ref,
      filter,
      table,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) && all_same_pk_layout(table, &store_li)?
    {
      let initial = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
      let stores: Vec<TableStore> = store_li.into_iter().map(|(_, _, store)| store).collect();
      let scan = TableScanExec::new(initial, Rc::clone(&ctx.bridge.txn), full, out_ty)
        .with_parent_meta(table.clone())
        .with_store_li(stores)
        .with_range_li(range_li);
      return Ok((Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan)))), 0));
    }
    if let Some(idx_exec) = try_streaming_index_exec(ctx, table, filter, &full, &out_ty, &store_li)?
    {
      return Ok((idx_exec, 0));
    }
  }
  let initial = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let mut scan = TableScanExec::new(initial, Rc::clone(&ctx.bridge.txn), full, out_ty)
    .with_parent_meta(table.clone());
  let store_li: Vec<TableStore> = store_li.into_iter().map(|(_, _, store)| store).collect();
  if !store_li.is_empty() {
    scan = scan.with_store_li(store_li);
  }
  Ok((Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan)))), 0))
}

/// Exclusive scan bound that resumes after the row stored at `raw_key`.
///
/// Appending a zero byte keeps every handle that extends the last one in range:
/// a `prefix_end` successor would drop a trailing `0xFF` and skip a longer handle
/// sharing that prefix, and an all-`0xFF` handle would end the page walk early.
pub(super) fn next_handle_start(store: &TableStore, raw_key: &[u8]) -> Option<Vec<u8>> {
  let prefix = store.row_prefix();
  raw_key
    .strip_prefix(prefix.as_slice())
    .map(|h| [h, &[0]].concat())
}

/// Fixed count budget of one raw scan request.
const SCAN_FETCH_MAX: u32 = SCAN_PAGE;
/// Decoded raw-byte budget of one backfill page.
pub(crate) const SCAN_PAGE_BYTE: usize = 256 * 1024;

/// Cursor that pages a table by both row count and captured raw bytes.
///
/// The first probe reads one row so the fetch width adapts to the observed
/// row width before a wide relation can pull a large raw batch. A page always
/// consumes at least one row and stops before the next row would exceed
/// [`SCAN_PAGE_BYTE`], resuming from the last consumed handle suffix.
pub(crate) struct TablePageCursor {
  next: Option<Vec<u8>>,
  done: bool,
  fetch_cap: u32,
  max_row_byte: usize,
}

impl TablePageCursor {
  pub(crate) const fn new() -> Self {
    Self {
      next: None,
      done: false,
      fetch_cap: 1,
      max_row_byte: 0,
    }
  }

  fn observe_row(&mut self, row_byte: usize) {
    self.max_row_byte = self.max_row_byte.max(row_byte);
    let cap = (SCAN_PAGE_BYTE / self.max_row_byte.max(1)).clamp(1, SCAN_FETCH_MAX as usize);
    self.fetch_cap = u32::try_from(cap).unwrap_or(SCAN_FETCH_MAX);
  }

  /// Returns the next bounded page of decoded projection-order rows.
  pub(crate) async fn next_page<B: KvStore + Clone + 'static>(
    &mut self,
    txn: &mut SqlTxn<B>,
    store: &TableStore,
    projection: &[ColId],
  ) -> PgResult<Option<Vec<(Handle, Vec<OwnedDatum>)>>> {
    if self.done {
      return Ok(None);
    }
    let mut page = Vec::new();
    let mut page_byte = 0_usize;
    let mut last_raw_key: Option<Vec<u8>> = None;
    loop {
      let limit = self.fetch_cap.max(1);
      let keyspace_id = txn.keyspace_id();
      let raw_li = store
        .scan_raw_dir(txn, (self.next.as_deref(), None), limit, false)
        .await
        .map_err(store_error_diag)?;
      let fetched = raw_li.len();
      if fetched == 0 {
        self.done = true;
        self.next = None;
        break;
      }
      let mut stopped = false;
      for (raw_key, raw) in raw_li {
        let row_byte = raw_key.len().saturating_add(raw.len());
        if !page.is_empty() && page_byte.saturating_add(row_byte) > SCAN_PAGE_BYTE {
          self.observe_row(row_byte);
          self.next = last_raw_key
            .as_deref()
            .and_then(|key| next_handle_start(store, key));
          if self.next.is_none() {
            self.done = true;
          }
          stopped = true;
          break;
        }
        let handle = store
          .decode_row_handle(&raw_key)
          .map_err(store_error_diag)?;
        let val_li = store
          .decode_projected(&raw, projection, RowKeyAad::new(keyspace_id, &raw_key))
          .map_err(store_error_diag)?;
        self.observe_row(row_byte);
        page_byte = page_byte.saturating_add(row_byte);
        page.push((handle, val_li));
        last_raw_key = Some(raw_key);
      }
      if stopped {
        break;
      }
      if fetched < limit as usize {
        self.done = true;
        self.next = None;
        break;
      }
      self.next = last_raw_key
        .as_deref()
        .and_then(|key| next_handle_start(store, key));
      if self.next.is_none() {
        self.done = true;
        break;
      }
      if page_byte >= SCAN_PAGE_BYTE {
        break;
      }
    }
    Ok((!page.is_empty()).then_some(page))
  }
}

/// Reads every row of `store` through fixed-size pages.
pub(crate) async fn scan_table_all<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  projection: &[ColId],
) -> PgResult<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
  scan_table_range_all(txn, store, None, None, projection).await
}

/// Reads one handle range of `store` through fixed-size pages.
///
/// The bounds use the handle encoding expected by [`TableStore::scan`].
pub(crate) async fn scan_table_range_all<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  begin: Option<&[u8]>,
  end: Option<&[u8]>,
  projection: &[ColId],
) -> PgResult<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
  let mut out = Vec::new();
  let mut start = begin.map(<[u8]>::to_vec);
  loop {
    let page_li = store
      .scan(txn, start.as_deref(), end, SCAN_PAGE, projection)
      .await
      .map_err(store_error_diag)?;
    let short = page_li.len() < SCAN_PAGE as usize;
    let next = page_li
      .last()
      .and_then(|(raw_key, _)| next_handle_start(store, raw_key));
    out.extend(page_li);
    if short {
      break;
    }
    let Some(next) = next else {
      break;
    };
    start = Some(next);
  }
  Ok(out)
}

/// Converts one storage handle into the raw handle datum carried by a scan.
pub(super) fn handle_datum(handle: &Handle) -> OwnedDatum {
  match handle {
    Handle::Int(value) => OwnedDatum::Int8(*value),
    Handle::Common(raw) => OwnedDatum::Bytea(raw.clone().into()),
  }
}

/// Materializes scan rows into the target side of the DML input.
pub(super) fn target_input_row_li(
  target_li: &[DmlTargetRow],
  has_handle_slot: bool,
) -> Vec<DataRow> {
  let mut out = Vec::with_capacity(target_li.len());
  for target in target_li {
    let mut row: DataRow = target
      .val_li
      .iter()
      .map(|(_, value)| value.clone())
      .collect();
    if has_handle_slot {
      row.push(handle_datum(&target.handle));
    }
    out.push(row);
  }
  out
}

/// Materializes every target row of one primary-key-less DML statement.
pub(super) async fn load_dml_target_row_li<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  ctx: &DmlExecCtx<'_, B>,
  table: &TableMeta,
  filter_opt: Option<ExprId>,
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<Vec<DmlTargetRow>> {
  if let Some(out) = load_dml_pkless_index_rows(txn, ctx, table, filter_opt, store_li).await? {
    return Ok(out);
  }
  let mut scanned = Vec::new();
  for (_, src_meta, src_store) in store_li {
    let proj = src_store.full_projection();
    let mut start: Option<Vec<u8>> = None;
    loop {
      let pair_li = src_store
        .scan(txn, start.as_deref(), None, SCAN_PAGE, &proj)
        .await
        .map_err(store_error_diag)?;
      let page_len = pair_li.len();
      let next_start = pair_li
        .last()
        .and_then(|(raw_key, _)| next_handle_start(src_store, raw_key));
      for (raw_key, val_li) in pair_li {
        let handle = src_store
          .decode_row_handle(&raw_key)
          .map_err(store_error_diag)?;
        scanned.push(DmlTargetRow {
          handle,
          val_li: remap_row_if_needed(src_meta, table, &val_li),
        });
      }
      let Some(next) = next_start.filter(|_| page_len >= SCAN_PAGE as usize) else {
        break;
      };
      start = Some(next);
    }
  }
  Ok(scanned)
}

fn all_same_pk_layout(
  parent: &TableMeta,
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<bool> {
  let p_pk = target_pk_col_li(parent)?;
  for (_, leaf, _) in store_li {
    if parent.table_id == leaf.table_id {
      continue;
    }
    let (Some(p_cols), Some(l_cols)) = (p_pk, target_pk_col_li(leaf)?) else {
      return Ok(false);
    };
    let same = p_cols.len() == l_cols.len()
      && p_cols
        .iter()
        .zip(l_cols)
        .all(|(p, l)| parent.column(*p).map(|c| c.pg_type) == leaf.column(*l).map(|c| c.pg_type));
    if !same {
      return Ok(false);
    }
  }
  Ok(true)
}

fn try_streaming_index_exec<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  table: &TableMeta,
  filter: ExprId,
  full: &[ColId],
  out_ty: &[SqlType],
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<Option<Box<PhysExec<B>>>> {
  let mut exec_li: Vec<Box<PhysExec<B>>> = Vec::with_capacity(store_li.len());
  for (_, src_meta, _) in store_li {
    let Some(idx_pick) = select_dml_secondary_index(
      ctx.plan_ref,
      filter,
      table,
      src_meta,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) else {
      return Ok(None);
    };
    let proj = image::child_projection(table, src_meta, full);
    let idx_store =
      TableStore::new(src_meta.clone(), handle_col(src_meta)).map_err(store_error_diag)?;
    let lookup = IndexLookUpExec::from_index(
      idx_store,
      Rc::clone(&ctx.bridge.txn),
      idx_pick.index,
      proj,
      out_ty.to_vec(),
    )
    .map_err(exec_diag)?
    .with_range(idx_pick.start, idx_pick.stop);
    exec_li.push(Box::new(PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      lookup,
    )))));
  }
  let mut iter = exec_li.into_iter();
  let Some(mut acc) = iter.next() else {
    return Ok(None);
  };
  for next in iter {
    acc = Box::new(PhysExec::SetOp(Box::new(SetOpExec::new(
      acc,
      next,
      SetOpKind::Union,
      true,
      out_ty.to_vec(),
    ))));
  }
  Ok(Some(acc))
}

async fn push_batch_rows<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  table: &TableMeta,
  src_meta: &TableMeta,
  src_store: &TableStore,
  handle_li: &[Handle],
  out: &mut Vec<DmlTargetRow>,
) -> PgResult<()> {
  let proj = src_store.full_projection();
  let fetched = src_store
    .batch_get(txn, handle_li, &proj)
    .await
    .map_err(store_error_diag)?;
  let same = src_meta.table_id == table.table_id;
  out.extend(handle_li.iter().zip(fetched).filter_map(|(h, r)| {
    r.map(|val_li| DmlTargetRow {
      handle: h.clone(),
      val_li: if same {
        val_li
      } else {
        remap_row_if_needed(src_meta, table, &val_li)
      },
    })
  }));
  Ok(())
}

async fn batch_get_target_rows<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  table: &TableMeta,
  store_li: &[(String, TableMeta, TableStore)],
  handle_li: &[Handle],
) -> PgResult<Vec<DmlTargetRow>> {
  let mut out = Vec::new();
  for (_, src_meta, src_store) in store_li {
    push_batch_rows(txn, table, src_meta, src_store, handle_li, &mut out).await?;
  }
  Ok(out)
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

fn collect_pruned_leaf_phys<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: anydb_base::OrgId,
  db_id: anydb_base::DatabaseId,
  table_id: TableId,
  cond: &DmlPartCond,
  keep: &mut HashSet<i64>,
) -> bool {
  let Some(part_dir) = engine.tier2.partition_directory(org_id, db_id, table_id) else {
    return false;
  };
  let cols = part_dir.root().key_col_li();
  let pred_li = [cond.level_pred(cols)];
  let pruned = match part_dir.prune(&pred_li) {
    Ok(li) => li,
    Err(_) => return false,
  };
  for child in pruned {
    let child_id = TableId::new(child.table_id);
    if engine.tier2.is_partitioned(org_id, db_id, child_id) {
      if !collect_pruned_leaf_phys(engine, org_id, db_id, child_id, cond, keep) {
        return false;
      }
    } else {
      keep.insert(child.phys_table_id);
    }
  }
  true
}

fn prune_dml_store_li<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  filter_opt: Option<ExprId>,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  store_li: Vec<(String, TableMeta, TableStore)>,
) -> Vec<(String, TableMeta, TableStore)> {
  let Some(filter) = (store_li.len() > 1).then_some(filter_opt).flatten() else {
    return store_li;
  };
  if bridge
    .engine
    .tier2
    .partition_directory(table.org_id, table.db_id, table.table_id)
    .is_none()
  {
    return store_li;
  }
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
    return store_li;
  }
  let mut keep = HashSet::default();
  if !collect_pruned_leaf_phys(
    bridge.engine,
    table.org_id,
    table.db_id,
    table.table_id,
    &cond,
    &mut keep,
  ) {
    return store_li;
  }
  store_li
    .into_iter()
    .filter(|(_, meta, _)| keep.contains(&meta.phys_table_id))
    .collect()
}

/// Runs bounded secondary-index lookup pushdown for a primary-key-less DML target.
async fn load_dml_pkless_index_rows<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  ctx: &DmlExecCtx<'_, B>,
  table: &TableMeta,
  filter_opt: Option<ExprId>,
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<Option<Vec<DmlTargetRow>>> {
  let Some(filter) = filter_opt else {
    return Ok(None);
  };
  let mut pick_li = Vec::with_capacity(store_li.len());
  for (_, src_meta, src_store) in store_li {
    let Some(pick) = select_dml_secondary_index(
      ctx.plan_ref,
      filter,
      table,
      src_meta,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) else {
      return Ok(None);
    };
    pick_li.push((src_meta, src_store, pick));
  }
  let mut out = Vec::new();
  for (src_meta, src_store, pick) in pick_li {
    let spec = compile_index_spec(src_meta, &pick.index)?;
    let (mut cursor, mut seen) = (pick.start, HashSet::default());
    loop {
      let page = txn
        .scan_scoped(
          src_meta.phys_table_id,
          (&cursor, &pick.stop),
          SCAN_PAGE,
          false,
        )
        .await
        .map_err(store_error_diag)?;
      let short = page.len() < SCAN_PAGE as usize;
      let next_cursor = page.last().map(|(k, _)| [k.as_slice(), &[0]].concat());
      let mut handle_li = Vec::with_capacity(page.len());
      for (key, value) in page {
        let decoded = spec
          .decode(&IndexEntry { key, value })
          .map_err(error_diag)?;
        if seen.insert(decoded.handle.encode_handle()) {
          handle_li.push(decoded.handle);
        }
      }
      if !handle_li.is_empty() {
        push_batch_rows(txn, table, src_meta, src_store, &handle_li, &mut out).await?;
      }
      let Some(next) =
        next_cursor.filter(|_| !short && (pick.stop.is_empty() || cursor < pick.stop))
      else {
        break;
      };
      if !pick.stop.is_empty() && next >= pick.stop {
        break;
      }
      cursor = next;
    }
  }
  Ok(Some(out))
}
