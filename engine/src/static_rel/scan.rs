//! Streaming `KvRelEngine` scanner for native `anydb.*` static control-plane tables.

use core::{
  future::{Future, poll_fn},
  mem::take,
  ops::Range,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_base::{ColId, OwnedDatum, TableId};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error as ExecError, EvalEnv, Result as ExecResult,
  RowChunkSource, SlotValue, eval_expr_env,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::{PlanNode, PlanRef, SystemColumn};
use anydb_rel_sys::TenantChildRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, StaticTable, TableSchema, decode_spi_row,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, RowCodec, RowScratch, SchemaId, TableId as SpiTableId, TenantId};
use anydb_sql_dialect::NoSysView;
use anydb_store::KvRelEngine;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  CRON_JOB_VIEW_ID, CRON_RUN_DETAILS_VIEW_ID, check_static_table_access, is_root_admin,
  spi_to_base_datum,
};
use crate::{engine::EmbedCatalog, sql::exec_bridge::BridgeCtx};

type DecodedStaticRow = Vec<(ColId, OwnedDatum)>;

/// Preloaded static table rows keyed by [`TableId`], scanned inside `KvRelTxn`.
#[derive(Default)]
pub(crate) struct StaticScanMap {
  tables: HashMap<TableId, Vec<DecodedStaticRow>>,
}

impl StaticScanMap {
  /// Returns decoded rows for static `table_id`, when present.
  #[inline]
  pub(crate) fn rows(&self, table_id: TableId) -> Option<&[DecodedStaticRow]> {
    self.tables.get(&table_id).map(Vec::as_slice)
  }

  /// Inserts rows for `table_id`.
  pub(crate) fn insert(&mut self, table_id: TableId, row_li: Vec<DecodedStaticRow>) {
    self.tables.insert(table_id, row_li);
  }
}

/// Chunked synchronous [`RowChunkSource`] yielding projected `DataRow` batches
/// for one native static table scan while enforcing `TableSchema.hidden_col_li`.
pub(crate) struct StaticRowChunkSource {
  row_li: Vec<DecodedStaticRow>,
  projection: Vec<ColId>,
  sys_col_li: Vec<SystemColumn>,
  hidden_li: Vec<ColId>,
  cursor: usize,
  row_seq: u64,
}

impl StaticRowChunkSource {
  /// Creates a chunk source over `row_li` projecting only visible columns in `projection`.
  pub(crate) fn new(
    row_li: Vec<DecodedStaticRow>,
    projection: Vec<ColId>,
    sys_col_li: Vec<SystemColumn>,
    schema: &TableSchema,
  ) -> Self {
    Self {
      row_li,
      projection,
      sys_col_li,
      hidden_li: schema
        .hidden_col_li
        .iter()
        .map(|cid| ColId::new(cid.get()))
        .collect(),
      cursor: 0,
      row_seq: 1,
    }
  }
}

impl RowChunkSource for StaticRowChunkSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    if self.cursor >= self.row_li.len() {
      return Ok(None);
    }
    let end = self
      .cursor
      .saturating_add(DEFAULT_CHUNK_ROW_CNT)
      .min(self.row_li.len());
    let mut out = Vec::with_capacity(end - self.cursor);
    for raw in &self.row_li[self.cursor..end] {
      let mut row = Vec::with_capacity(self.projection.len() + self.sys_col_li.len());
      for &cid in &self.projection {
        if self.hidden_li.contains(&cid) {
          return Err(ExecError::Invalid("attempted read of hidden column"));
        }
        let val = raw
          .iter()
          .find(|(id, _)| *id == cid)
          .map(|(_, datum)| datum.clone())
          .unwrap_or(OwnedDatum::Null);
        row.push(val);
      }
      for sys in &self.sys_col_li {
        let sys_val = match sys {
          SystemColumn::Ctid => OwnedDatum::Text(format!("(0,{})", self.row_seq).into()),
          SystemColumn::Xmin | SystemColumn::Xmax | SystemColumn::Cmin | SystemColumn::Cmax => {
            OwnedDatum::Uint4(0)
          }
          SystemColumn::TableOid => OwnedDatum::Oid(0),
        };
        row.push(sys_val);
      }
      self.row_seq = self.row_seq.saturating_add(1);
      out.push(row);
    }
    self.cursor = end;
    Ok(Some(out))
  }

  fn reset(&mut self) {
    self.cursor = 0;
    self.row_seq = 1;
  }
}

/// Collects every static `TableId` (`<= TableId::STATIC_MAX`) referenced directly
/// or through a view (such as `cron.job` / `cron.job_run_details`) in `plan`.
pub(crate) fn collect_static_scan_targets(
  plan: &PlanRef<'_>,
  catalog: Option<&EmbedCatalog>,
  schema_li: &[&'static TableSchema],
) -> Vec<TableId> {
  let mut out = Vec::new();
  for node in plan.node_li {
    match node {
      PlanNode::Scan(scan) if scan.table_id.get() <= SpiTableId::STATIC_MAX => {
        if !out.contains(&scan.table_id) {
          out.push(scan.table_id);
        }
      }
      PlanNode::ViewScan(view) => {
        if view.view_id == CRON_JOB_VIEW_ID {
          push_tid(&mut out, TableId::new(sys_table_id::CRON_JOB.get()));
        } else if view.view_id == CRON_RUN_DETAILS_VIEW_ID {
          push_tid(&mut out, TableId::new(sys_table_id::CRON_RUN.get()));
        } else if let Some(cat) = catalog
          && let Some(entry) = cat.view_li.iter().find(|v| v.view_id == view.view_id)
        {
          let lower = entry.name.to_ascii_lowercase();
          for &schema in schema_li {
            let tid = TableId::new(schema.table_id.get());
            if !out.contains(&tid) && lower.contains(schema.name) {
              out.push(tid);
            }
          }
          // Conservative fallback when a user view references any static `anydb.*` table.
          if !schema_li.is_empty() && entry.view_id >= 16_384 {
            for &schema in schema_li {
              push_tid(&mut out, TableId::new(schema.table_id.get()));
            }
          }
        }
      }
      _ => {}
    }
  }
  out
}

fn push_tid(out: &mut Vec<TableId>, tid: TableId) {
  if !out.contains(&tid) {
    out.push(tid);
  }
}

fn unwrap_col_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<u32> {
  for _ in 0..8 {
    match plan.expr.node(expr)? {
      ExprNode::Column(slot) => return Some(*slot),
      ExprNode::Cast { arg, .. } => expr = *arg,
      _ => return None,
    }
  }
  None
}

fn unwrap_const_u64(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot: &SlotValue,
  now_micro: i64,
) -> Option<u64> {
  let mut env = EvalEnv::<NoSysView>::pg();
  env.now_micro = Some(now_micro);
  if let Ok(datum) = eval_expr_env(plan, expr, &[], slot, env) {
    match datum {
      OwnedDatum::Uint1(v) => return Some(u64::from(v)),
      OwnedDatum::Uint2(v) => return Some(u64::from(v)),
      OwnedDatum::Uint4(v) => return Some(u64::from(v)),
      OwnedDatum::Uint8(v) => return Some(v),
      OwnedDatum::Uint128(v) => return u64::try_from(v.get()).ok(),
      OwnedDatum::Int1(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int2(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int4(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int8(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int128(v) => return u64::try_from(v.get()).ok(),
      OwnedDatum::Numeric(v) => return v.to_string().parse::<u64>().ok(),
      _ => {}
    }
  }
  let mut cur = expr;
  for _ in 0..8 {
    match plan.expr.node(cur)? {
      ExprNode::Uint1(v) => return Some(u64::from(*v)),
      ExprNode::Uint2(v) => return Some(u64::from(*v)),
      ExprNode::Uint4(v) => return Some(u64::from(*v)),
      ExprNode::Uint8(v) => return Some(*v),
      ExprNode::Uint128(v) => return u64::try_from(v.get()).ok(),
      ExprNode::Int1(v) => return u64::try_from(*v).ok(),
      ExprNode::Int2(v) => return u64::try_from(*v).ok(),
      ExprNode::Int4(v) => return u64::try_from(*v).ok(),
      ExprNode::Int8(v) => return u64::try_from(*v).ok(),
      ExprNode::Int128(v) => return u64::try_from(v.get()).ok(),
      ExprNode::Text(s) => return s.parse::<u64>().ok(),
      ExprNode::Cast { arg, .. } => cur = *arg,
      _ => return None,
    }
  }
  None
}

fn resolve_scan_slot_col(
  plan: &PlanRef<'_>,
  scan_idx: usize,
  scan_cols: Range<u32>,
  mut node_idx: usize,
  mut slot: u32,
) -> Option<ColId> {
  for _ in 0..16 {
    if node_idx == scan_idx {
      return plan
        .col_ref_li
        .get(scan_cols.start as usize + slot as usize)
        .copied();
    }
    match plan.node_li.get(node_idx)? {
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. } => {
        node_idx = input.0 as usize;
      }
      PlanNode::Project { input, item_li } => {
        let item = plan
          .project_item_li
          .get(item_li.start as usize + slot as usize)?;
        slot = unwrap_col_slot(plan, item.expr)?;
        node_idx = input.0 as usize;
      }
      _ => return None,
    }
  }
  None
}

struct ScanEqCtx<'a> {
  plan: &'a PlanRef<'a>,
  scan_idx: usize,
  scan_cols: Range<u32>,
  slot_ctx: &'a SlotValue,
  now_micro: i64,
}

fn collect_eq_u64(
  ctx: &ScanEqCtx<'_>,
  input_idx: usize,
  expr: ExprId,
  eq_map: &mut HashMap<ColId, u64>,
) {
  match ctx.plan.expr.node(expr) {
    Some(ExprNode::And(lhs, rhs)) => {
      collect_eq_u64(ctx, input_idx, *lhs, eq_map);
      collect_eq_u64(ctx, input_idx, *rhs, eq_map);
    }
    Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) => {
      let pair = if let Some(slot) = unwrap_col_slot(ctx.plan, *left) {
        unwrap_const_u64(ctx.plan, *right, ctx.slot_ctx, ctx.now_micro).map(|val| (slot, val))
      } else if let Some(slot) = unwrap_col_slot(ctx.plan, *right) {
        unwrap_const_u64(ctx.plan, *left, ctx.slot_ctx, ctx.now_micro).map(|val| (slot, val))
      } else {
        None
      };
      if let Some((slot, val)) = pair
        && let Some(cid) = resolve_scan_slot_col(
          ctx.plan,
          ctx.scan_idx,
          ctx.scan_cols.clone(),
          input_idx,
          slot,
        )
      {
        eq_map.entry(cid).or_insert(val);
      }
    }
    _ => {}
  }
}

fn push_shard_eq_hint(
  plan: &PlanRef<'_>,
  table_id: TableId,
  schema: &TableSchema,
  slot_ctx: &SlotValue,
  now_micro: i64,
) -> Option<u64> {
  let shard_col_id = ColId::new(schema.shard_by.first().copied()?.get());
  let mut matched_scan = None;
  for (idx, node) in plan.node_li.iter().enumerate() {
    match node {
      PlanNode::Scan(scan) if scan.table_id == table_id => {
        if matched_scan.is_some() {
          return None;
        }
        matched_scan = Some((idx, scan.as_ref()));
      }
      PlanNode::ViewScan(_) => return None,
      _ => {}
    }
  }
  let (scan_idx, scan) = matched_scan?;
  let ctx = ScanEqCtx {
    plan,
    scan_idx,
    scan_cols: scan.col_li.clone(),
    slot_ctx,
    now_micro,
  };
  let mut eq_map = HashMap::default();
  if let Some(pred) = scan.filter {
    collect_eq_u64(&ctx, scan_idx, pred, &mut eq_map);
  }
  for node in plan.node_li {
    if let PlanNode::Filter { input, pred } = node {
      collect_eq_u64(&ctx, input.0 as usize, *pred, &mut eq_map);
    }
  }
  eq_map.get(&shard_col_id).copied()
}

const SUBTREE_SCAN_WAVE: usize = 32;

async fn join_scan_wave<F, T>(fut_li: Vec<F>) -> PgResult<Vec<T>>
where
  F: Future<Output = PgResult<T>>,
{
  type PendingWave<F> = Vec<(usize, Pin<Box<F>>)>;
  let len = fut_li.len();
  let mut pending_li: PendingWave<F> = fut_li
    .into_iter()
    .enumerate()
    .map(|(idx, fut)| (idx, Box::pin(fut)))
    .collect();
  let mut out: Vec<Option<T>> = (0..len).map(|_| None).collect();
  poll_fn(|cx: &mut Context<'_>| {
    let mut idx = 0usize;
    while idx < pending_li.len() {
      let (slot_idx, fut) = &mut pending_li[idx];
      match fut.as_mut().poll(cx) {
        Poll::Ready(Ok(val)) => {
          out[*slot_idx] = Some(val);
          pending_li.swap_remove(idx);
        }
        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
        Poll::Pending => idx += 1,
      }
    }
    if pending_li.is_empty() {
      Poll::Ready(Ok(take(&mut out).into_iter().flatten().collect()))
    } else {
      Poll::Pending
    }
  })
  .await
}

/// Discovers all tenant shard IDs reachable from `root_tenant_id` via `tenant_child`.
async fn collect_subtree_tenant_shards<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  root_tenant_id: u64,
) -> PgResult<Vec<ShardKey>> {
  let root_tid =
    TenantId::new(root_tenant_id).ok_or_else(|| pg_error("22023", "tenant id must not be zero"))?;
  let mut visited = HashSet::new();
  let mut frontier = Vec::new();
  let mut shard_li = Vec::new();
  visited.insert(root_tid.get());
  frontier.push(root_tid.get());

  let txn = rel
    .begin(
      root_tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantChildRow::TABLE,
    )
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;

  while !frontier.is_empty() {
    let wave_parents = take(&mut frontier);
    for &parent_id in &wave_parents {
      shard_li.push(ShardKey::from_u64(parent_id));
    }
    for chunk in wave_parents.chunks(SUBTREE_SCAN_WAVE) {
      let mut fut_li = Vec::with_capacity(chunk.len());
      let txn_ref = &txn;
      for &parent_id in chunk {
        fut_li.push(async move {
          let shard = ShardKey::from_u64(parent_id);
          let mut next_start = Vec::new();
          let mut batch = RowBatch::new();
          let mut scratch = RowScratch::new();
          let mut children = Vec::new();
          loop {
            let mut cursor = txn_ref
              .scan(
                TenantChildRow::TABLE,
                &RowRange::forward(
                  shard.clone(),
                  next_start.clone(),
                  Vec::new(),
                  DEFAULT_CHUNK_ROW_CNT,
                ),
              )
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
            let mut page_rows = 0usize;
            let mut last_handle: Option<Vec<u8>> = None;
            loop {
              let count = cursor
                .next_batch(&mut batch, DEFAULT_CHUNK_ROW_CNT)
                .await
                .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
              if count == 0 {
                break;
              }
              page_rows = page_rows.saturating_add(count);
              for raw in batch.iter() {
                last_handle = Some(raw.handle.to_vec());
                let decoded = anydb_spi_rel::SpiRowCodec
                  .decode_row(TenantChildRow::SCHEMA.col_li, raw.val, &[], &mut scratch)
                  .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
                let child = TenantChildRow::decode(&decoded).map_err(|err| {
                  pg_error(
                    SQLSTATE_INTERNAL_ERROR,
                    format!("corrupt tenant child row: {err}"),
                  )
                })?;
                let Some(child_tid) = TenantId::new(child.child_id) else {
                  return Err(pg_error(
                    "22023",
                    "corrupt tenant child row: zero child tenant id",
                  ));
                };
                children.push(child_tid.get());
              }
            }
            if page_rows < DEFAULT_CHUNK_ROW_CNT {
              break;
            }
            let Some(mut handle) = last_handle else {
              break;
            };
            handle.push(0);
            next_start = handle;
          }
          Ok(children)
        });
      }
      for child_li in join_scan_wave(fut_li).await? {
        for cid in child_li {
          if visited.insert(cid) {
            frontier.push(cid);
          }
        }
      }
    }
  }
  txn
    .rollback()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(shard_li)
}

/// Asynchronously scans all static `anydb.*` tables referenced by `plan`
/// through `KvRelEngine`, enforcing tenant isolation and stripping hidden columns.
pub(crate) async fn preload_static_scans<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<StaticScanMap>> {
  let static_li = ctx.engine.static_schemas();
  let targets = collect_static_scan_targets(plan, ctx.catalog.as_deref(), &static_li);
  if targets.is_empty() {
    return Ok(None);
  }
  let rel = ctx.engine.rel_catalog();
  let mut out = StaticScanMap::default();
  let mut root_shards: Option<Vec<ShardKey>> = None;
  let slot_ctx = SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  };

  for table_id in targets {
    let Some(schema) = ctx.engine.static_schema(table_id) else {
      continue;
    };
    check_static_table_access(schema, ctx.auth, false)?;
    let target_hint = push_shard_eq_hint(plan, table_id, schema, &slot_ctx, ctx.stmt_now_micro);
    let can_scan_own_subtree =
      table_id.get() == sys_table_id::TENANT.get() && (ctx.auth.is_superuser || ctx.auth.is_system);
    let shard_li = if schema.shard_by.is_empty() {
      vec![ShardKey::empty()]
    } else if let Some(target_tid) = target_hint {
      if is_root_admin(ctx.auth) || target_tid == ctx.auth.tenant_id.get() {
        vec![ShardKey::from_u64(target_tid)]
      } else if can_scan_own_subtree {
        let subtree = collect_subtree_tenant_shards(rel, ctx.auth.tenant_id.get()).await?;
        let needle = ShardKey::from_u64(target_tid);
        if subtree.iter().any(|s| s == &needle) {
          vec![needle]
        } else {
          Vec::new()
        }
      } else {
        Vec::new()
      }
    } else if is_root_admin(ctx.auth) {
      if let Some(cached) = &root_shards {
        cached.clone()
      } else {
        let loaded = collect_subtree_tenant_shards(rel, TenantId::ROOT.get()).await?;
        root_shards = Some(loaded.clone());
        loaded
      }
    } else if can_scan_own_subtree {
      collect_subtree_tenant_shards(rel, ctx.auth.tenant_id.get()).await?
    } else {
      vec![ShardKey::from_u64(ctx.auth.tenant_id.get())]
    };

    let mut rows = Vec::new();
    let shared_guard = match &ctx.static_rel_txn {
      Some(shared) => Some(shared.lock().await),
      None => None,
    };
    let mut owned_txn = None;
    let txn_ref = match shared_guard.as_ref().and_then(|g| g.as_ref()) {
      Some(active) => active,
      None => {
        let t = rel
          .begin(
            ctx.auth.tenant_id,
            DatabaseId::new(0),
            SchemaId::new(0),
            schema.table_id,
          )
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        owned_txn.insert(t)
      }
    };
    for shard in shard_li {
      let mut next_start = Vec::new();
      let mut batch = RowBatch::new();
      loop {
        let mut scan = txn_ref
          .scan(
            schema.table_id,
            &RowRange::forward(
              shard.clone(),
              next_start.clone(),
              Vec::new(),
              DEFAULT_CHUNK_ROW_CNT,
            ),
          )
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        let mut page_rows = 0usize;
        let mut last_handle: Option<Vec<u8>> = None;
        loop {
          let n = scan
            .next_batch(&mut batch, DEFAULT_CHUNK_ROW_CNT)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          if n == 0 {
            break;
          }
          page_rows = page_rows.saturating_add(n);
          for raw in batch.iter() {
            last_handle = Some(raw.handle.to_vec());
            let spi_cols = decode_spi_row(raw.val)
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
            let cols: DecodedStaticRow = spi_cols
              .into_iter()
              .filter(|(cid, _)| !schema.is_hidden(*cid))
              .map(|(cid, d)| (ColId::new(cid.get()), spi_to_base_datum(d)))
              .collect();
            rows.push(cols);
          }
        }
        if page_rows < DEFAULT_CHUNK_ROW_CNT {
          break;
        }
        let Some(mut handle) = last_handle else {
          break;
        };
        handle.push(0);
        next_start = handle;
      }
    }
    if let Some(txn) = owned_txn {
      txn
        .rollback()
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    drop(shared_guard);
    out.insert(table_id, rows);
  }

  Ok(Some(out))
}
