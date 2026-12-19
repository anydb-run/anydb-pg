//! DML target row discovery and partition remapping.

use anydb_exec::{PhysExec, ScanExec, TableScanExec};
use anydb_kv::KvClient;

use super::*;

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

/// Inputs of one DML target scan.
pub(super) struct TargetFetchReq<'a> {
  pub(super) table: &'a TableMeta,
  pub(super) plan_ref: &'a PlanRef<'a>,
  pub(super) slot: &'a SlotValue,
  pub(super) filter_opt: Option<ExprId>,
  pub(super) allow_point_get: bool,
  pub(super) store_li: Vec<(String, TableMeta, TableStore)>,
  /// Statement timestamp used by constant bounds and predicates.
  pub(super) now_micro: i64,
}

/// Builds the target side of one `UPDATE` or `DELETE`.
///
/// A point, range or secondary-index lookup stays materialized because each
/// probe already bounds the rows. The remaining full scan is driven by a
/// streaming [`TableScanExec`], so the caller never materializes the whole
/// relation and no scan limit silently truncates it.
///
/// The returned count reserves synthetic handles for a primary-key-less
/// target, whose scan rows carry no storage handle of their own.
pub(super) async fn target_input_exec<B: KvClient>(
  ctx: &DmlExecCtx<'_, B>,
  table: &TableMeta,
  handle: ColId,
  filter_opt: Option<ExprId>,
) -> PgResult<(Box<PhysExec<B>>, usize)> {
  let store_li = super::partition::collect_target_store_li(ctx.bridge, table, handle)?;
  let pk_col_li = target_pk_col_li(table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
  let full = TableStore::new(table.clone(), handle)
    .map_err(store_error_diag)?
    .full_projection();
  let mut out_ty = input_type_li(table, &full);
  if pk_col_li.is_empty() {
    out_ty.push(SqlType::Int8);
  }
  if pk_col_li.is_empty() {
    let mut txn = ctx.bridge.txn.lock().await;
    let row_li = load_dml_target_row_li(
      &mut txn,
      TargetFetchReq {
        table,
        plan_ref: ctx.plan_ref,
        slot: ctx.slot,
        filter_opt,
        allow_point_get: true,
        store_li,
        now_micro: ctx.bridge.stmt_now_micro,
      },
    )
    .await?;
    let cnt = row_li.len();
    return Ok((values_exec(out_ty, target_input_row_li(&row_li, true)), cnt));
  }
  let pushdown = {
    let mut txn = ctx.bridge.txn.lock().await;
    load_dml_target_row_li_pushdown(
      &mut txn,
      PushdownReq {
        table,
        plan_ref: ctx.plan_ref,
        slot: ctx.slot,
        filter_opt,
        allow_point_get: true,
        store_li: &store_li,
        now_micro: ctx.bridge.stmt_now_micro,
      },
    )
    .await?
  };
  if let Some(row_li) = pushdown {
    return Ok((values_exec(out_ty, target_input_row_li(&row_li, false)), 0));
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
/// a `strinc` successor would drop a trailing `0xFF` and skip a longer handle
/// sharing that prefix, and an all-`0xFF` handle would end the page walk early.
pub(super) fn next_handle_start(store: &TableStore, raw_key: &[u8]) -> Option<Vec<u8>> {
  let prefix = store.row_prefix();
  let handle = raw_key.strip_prefix(prefix.as_slice())?;
  let mut next = handle.to_vec();
  next.push(0);
  Some(next)
}

/// Fixed count budget of one raw scan request.
const SCAN_FETCH_MAX: u32 = SCAN_PAGE;
/// Decoded raw-byte budget of one backfill page.
const SCAN_PAGE_BYTE: usize = 256 * 1024;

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
    if row_byte > self.max_row_byte {
      self.max_row_byte = row_byte;
    }
    let fit = SCAN_PAGE_BYTE / self.max_row_byte.max(1);
    let cap = fit.clamp(1, SCAN_FETCH_MAX as usize);
    self.fetch_cap = u32::try_from(cap).unwrap_or(SCAN_FETCH_MAX);
  }

  /// Returns the next bounded page of decoded projection-order rows.
  pub(crate) async fn next_page<B: KvClient>(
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
          .decode_projected(&raw, projection)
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
pub(crate) async fn scan_table_all<B: KvClient>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  projection: &[ColId],
) -> PgResult<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
  scan_table_range_all(txn, store, None, None, projection).await
}

/// Reads one handle range of `store` through fixed-size pages.
///
/// The bounds use the handle encoding expected by [`TableStore::scan`].
pub(crate) async fn scan_table_range_all<B: KvClient>(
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

/// Reads a raw key range through fixed-size pages.
///
/// `start` is inclusive and `stop` exclusive; an empty bound is unbounded.
pub(crate) async fn scan_key_range_all<B: KvClient>(
  txn: &mut SqlTxn<B>,
  start: &[u8],
  stop: &[u8],
) -> PgResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut begin = start.to_vec();
  let mut out = Vec::new();
  loop {
    let page_li = txn
      .scan(&begin, stop, SCAN_PAGE)
      .await
      .map_err(store_error_diag)?;
    let short = page_li.len() < SCAN_PAGE as usize;
    out.extend(page_li);
    if short {
      break;
    }
    let Some((last, _)) = out.last() else {
      break;
    };
    begin = last.clone();
    begin.push(0);
    if !stop.is_empty() && begin.as_slice() >= stop {
      break;
    }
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

/// Materializes every target row of one statement.
pub(super) async fn load_dml_target_row_li<B: KvClient>(
  txn: &mut SqlTxn<B>,
  req: TargetFetchReq<'_>,
) -> PgResult<Vec<DmlTargetRow>> {
  let TargetFetchReq {
    table,
    plan_ref,
    slot,
    filter_opt,
    allow_point_get,
    store_li,
    now_micro,
  } = req;
  if let Some(out) = load_dml_target_row_li_pushdown(
    txn,
    PushdownReq {
      table,
      plan_ref,
      slot,
      filter_opt,
      allow_point_get,
      store_li: &store_li,
      now_micro,
    },
  )
  .await?
  {
    return Ok(out);
  }
  // The full scan pages by handle so a large leaf never truncates silently.
  const PAGE: u32 = 1_024;
  let mut scanned = Vec::new();
  for (_, src_meta, src_store) in store_li {
    let proj = src_store.full_projection();
    let mut start: Option<Vec<u8>> = None;
    loop {
      let pair_li = src_store
        .scan(txn, start.as_deref(), None, PAGE, &proj)
        .await
        .map_err(store_error_diag)?;
      let page_len = pair_li.len();
      let next_start = pair_li
        .last()
        .and_then(|(raw_key, _)| next_handle_start(&src_store, raw_key));
      scanned.extend(build_target_row_li_from_scan(
        table, &src_meta, &src_store, pair_li,
      )?);
      if page_len < PAGE as usize {
        break;
      }
      start = next_start;
      if start.is_none() {
        break;
      }
    }
  }
  Ok(scanned)
}

/// Inputs of the bounded lookup paths of one DML target scan.
struct PushdownReq<'a> {
  table: &'a TableMeta,
  plan_ref: &'a PlanRef<'a>,
  slot: &'a SlotValue,
  filter_opt: Option<ExprId>,
  allow_point_get: bool,
  store_li: &'a [(String, TableMeta, TableStore)],
  now_micro: i64,
}

/// Runs the bounded lookup paths of one DML target scan.
///
/// Returns `None` when none of them applies, leaving the caller to choose a
/// full scan.
async fn load_dml_target_row_li_pushdown<B: KvClient>(
  txn: &mut SqlTxn<B>,
  req: PushdownReq<'_>,
) -> PgResult<Option<Vec<DmlTargetRow>>> {
  let PushdownReq {
    table,
    plan_ref,
    slot,
    filter_opt,
    allow_point_get,
    store_li,
    now_micro,
  } = req;
  if !allow_point_get || store_li.len() != 1 {
    return Ok(None);
  }
  let (_, src_meta, src_store) = &store_li[0];
  let Some(filter) = filter_opt else {
    return Ok(None);
  };
  if let Some(handle_li) =
    extract_pk_point_handle_li(plan_ref, &[filter], table, None, slot, Some(now_micro))
  {
    let proj = src_store.full_projection();
    let fetched_li = src_store
      .batch_get(txn, &handle_li, &proj)
      .await
      .map_err(store_error_diag)?;
    return build_target_row_li_from_batch(table, src_meta, handle_li, fetched_li).map(Some);
  }
  if let Some(range_li) = extract_dml_pk_range_li(plan_ref, filter, table, slot, Some(now_micro)) {
    let proj = src_store.full_projection();
    let mut pair_li = Vec::new();
    for (start, stop) in range_li {
      let batch =
        scan_table_range_all(txn, src_store, start.as_deref(), stop.as_deref(), &proj).await?;
      pair_li.extend(batch);
    }
    return build_target_row_li_from_scan(table, src_meta, src_store, pair_li).map(Some);
  }
  let Some(idx_pick) =
    select_dml_secondary_index(plan_ref, filter, table, src_meta, slot, Some(now_micro))
  else {
    return Ok(None);
  };
  if txn.isolation().is_serializable() {
    txn
      .track_range_epoch(
        src_meta.phys_table_id,
        src_meta.scope_id,
        &idx_pick.start,
        &idx_pick.stop,
      )
      .await
      .map_err(store_error_diag)?;
  }
  let spec = IndexSpec::from_meta(
    src_meta.org_id,
    src_meta.phys_table_id,
    src_meta.scope_id,
    &idx_pick.index,
    None,
    None,
  )
  .map_err(error_diag)?
  .with_handle_kind(src_meta.handle_kind());
  let idx_pair_li = scan_key_range_all(txn, &idx_pick.start, &idx_pick.stop).await?;
  let mut handle_li = Vec::with_capacity(idx_pair_li.len());
  let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(idx_pair_li.len());
  for (key, value) in idx_pair_li {
    let decoded = spec
      .decode(&IndexEntry { key, value })
      .map_err(error_diag)?;
    if seen.insert(decoded.handle.encode_handle()) {
      handle_li.push(decoded.handle);
    }
  }
  if handle_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let proj = src_store.full_projection();
  let fetched_li = src_store
    .batch_get(txn, &handle_li, &proj)
    .await
    .map_err(store_error_diag)?;
  build_target_row_li_from_batch(table, src_meta, handle_li, fetched_li).map(Some)
}

type BatchRowLi = Vec<Option<Vec<(ColId, OwnedDatum)>>>;
type ScanPairLi = Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>;

fn build_target_row_li_from_batch(
  table: &TableMeta,
  src_meta: &TableMeta,
  handle_li: Vec<Handle>,
  fetched_li: BatchRowLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let same_meta = src_meta.table_id == table.table_id;
  let mut out = Vec::with_capacity(fetched_li.len());
  for (handle, row_opt) in handle_li.into_iter().zip(fetched_li) {
    let Some(val_li) = row_opt else {
      continue;
    };
    let val_li = if same_meta {
      val_li
    } else {
      remap_row_if_needed(src_meta, table, &val_li)
    };
    out.push(DmlTargetRow { handle, val_li });
  }
  Ok(out)
}

fn build_target_row_li_from_scan(
  table: &TableMeta,
  src_meta: &TableMeta,
  src_store: &TableStore,
  pair_li: ScanPairLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let mut out = Vec::with_capacity(pair_li.len());
  for (raw_key, val_li) in pair_li {
    let handle = src_store
      .decode_row_handle(&raw_key)
      .map_err(store_error_diag)?;
    let val_li = remap_row_if_needed(src_meta, table, &val_li);
    out.push(DmlTargetRow { handle, val_li });
  }
  Ok(out)
}
