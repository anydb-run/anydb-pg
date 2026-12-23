//! GIN candidate pushdown and text-search predicate matching.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{prelude::*, *};
use crate::engine::{OrgId, PendingKvStore};

/// GIN candidate handles and covered conjuncts collected for one plan.
#[derive(Default)]
pub(super) struct GinPushdown {
  /// Candidate handles per scan node.
  pub(super) cand_map: HashMap<PlanId, Vec<Handle>>,
  /// `(filter owner, covered conjunct)` pairs that the index answers exactly.
  pub(super) cover_li: Vec<(PlanId, ExprId)>,
}

/// Whether a plan contains a `tsvector @@ tsquery` predicate worth inspecting.
pub(super) fn plan_has_tsvector_match(plan: &PlanRef<'_>) -> bool {
  plan.expr.node_li().iter().any(|node| {
    matches!(
      node,
      ExprNode::FuncCall {
        id: FuncId::TsvectorMatch,
        ..
      }
    )
  })
}

/// Collects exact GIN index answers plus the predicates they fully cover.
pub(super) async fn build_gin_pushdown<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
  param_li: &[OwnedDatum],
) -> PgResult<GinPushdown> {
  // GIN entries become visible only after commit, so an uncommitted overlay, a
  // multi-statement transaction or a snapshot older than the newest commit
  // cannot use the index to elide residual predicates.
  if !ctx.gin_pushdown_ok || !ctx.overlay_empty {
    return Ok(GinPushdown::default());
  }
  let mut ref_table_id_li: Vec<TableId> = Vec::new();
  for node in plan.node_li {
    if let PlanNode::Scan(scan) = node
      && !ref_table_id_li.contains(&scan.table_id)
    {
      ref_table_id_li.push(scan.table_id);
    }
  }
  let table_map: HashMap<TableId, TableMeta> = {
    let dir = ctx.engine.catalog.dir.borrow();
    dir
      .table_li(
        OrgId::new(ctx.auth.tenant_id.get()),
        DatabaseId::new(ctx.auth.db_id.get()),
      )
      .filter(|(_, embed)| ref_table_id_li.contains(&embed.meta.table_id))
      .map(|(_, embed)| (embed.meta.table_id, embed.meta.clone()))
      .collect()
  };
  let eval_slot = eval_slot_val(param_li);
  let tier2 = &ctx.engine.tier2;
  // The index is read from the caller's snapshot, so the search binds directly
  // to the open transaction instead of a process-local copy.
  let mut txn = ctx.txn.lock().await;
  let mut store = KvGinStore::new(&mut txn);
  let mut cand_map: HashMap<PlanId, Vec<Handle>> = HashMap::default();
  let mut cover_li: Vec<(PlanId, ExprId)> = Vec::new();
  for (idx, node) in plan.node_li.iter().enumerate() {
    let PlanNode::Scan(scan) = node else {
      continue;
    };
    let Some(meta) = table_map.get(&scan.table_id) else {
      continue;
    };
    // A partitioned scan keeps the predicate: its leaf path does not consume
    // GIN candidates.
    if tier2.is_partitioned(meta.org_id, meta.db_id, meta.table_id) {
      continue;
    }
    let scan_id = PlanId(u32::try_from(idx).unwrap_or(u32::MAX));
    let pred_li = collect_scan_pred_owner_li(plan, scan_id, scan.filter);
    if pred_li.is_empty() {
      continue;
    }
    let Ok(scan_proj) = extract_col_ref_li(plan, scan.col_li.clone()) else {
      continue;
    };
    let Some(cand) = extract_gin_handle_li(
      &mut store,
      plan,
      scan_id,
      &pred_li,
      meta,
      (
        &scan_proj,
        tier2,
        &eval_slot,
        ctx.budget,
        Some(ctx.stmt_now_micro),
      ),
    )
    .await?
    else {
      continue;
    };
    cand_map.insert(scan_id, cand.handle_li);
    if let Some(covered) = cand.covered {
      cover_li.push(covered);
    }
  }
  Ok(GinPushdown { cand_map, cover_li })
}

/// Projection, session state, slot, budget and statement timestamp of one GIN lookup.
type GinExtractOpt<'a, B = PendingKvStore> = (
  &'a [ColId],
  &'a Tier2State<B>,
  &'a SlotValue,
  TimeoutBudget,
  Option<i64>,
);

/// One GIN candidate set and the conjunct it fully answers.
pub(super) struct GinCandidate {
  /// Candidate row handles.
  pub(super) handle_li: Vec<Handle>,
  /// `(owner, conjunct)` when the index reproduces the expression exactly.
  pub(super) covered: Option<(PlanId, ExprId)>,
}

/// Extracts candidate row handles from any `tsvector @@ tsquery` predicate matching a GIN index.
pub(super) async fn extract_gin_handle_li<B: KvStore + Clone + 'static>(
  store: &mut impl GinStore,
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  pred_li: &[(PlanId, ExprId)],
  table: &TableMeta,
  opt: GinExtractOpt<'_, B>,
) -> PgResult<Option<GinCandidate>> {
  let (projection, tier2, eval_slot, budget, now_micro) = opt;
  for (owner, root) in pred_li {
    let mut stack = vec![*root];
    while let Some(id) = stack.pop() {
      let Some(node) = plan.expr.node(id) else {
        continue;
      };
      match node {
        ExprNode::And(left, right) => {
          stack.push(*right);
          stack.push(*left);
        }
        ExprNode::FuncCall {
          id: FuncId::TsvectorMatch,
          arg_li,
        } => {
          let Some(arg_slice) = plan.expr.arg_slice(arg_li.clone()) else {
            continue;
          };
          let [vec_expr, query_expr] = arg_slice else {
            continue;
          };
          let Some((col_slot, req_cfg)) = tsvector_col_slot(plan, *vec_expr, eval_slot, now_micro)
          else {
            continue;
          };
          let Some(col_id) = resolve_col_id(
            col_slot,
            table,
            (!projection.is_empty()).then_some(projection),
          ) else {
            continue;
          };
          let Some(query) = extract_ts_query(plan, *query_expr, eval_slot, now_micro) else {
            continue;
          };
          let handle_li = tier2
            .gin_search_cfg(
              store,
              GinSearchReq {
                table_id: table.table_id.get(),
                col_id,
                cfg: req_cfg,
                query: &query,
                budget,
              },
            )
            .await
            .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
          if let Some(handle_li) = handle_li {
            // A stored `tsvector` column has no known build config and a
            // row-security scan must keep its predicate, so both stay as
            // residuals. The guard checks the underlying scan, not the outer
            // `Filter` that owns the conjunct. An expression vector is exact
            // only when the index matched the same config.
            let covered = match req_cfg {
              Some(_) if plan.gin_elision_allowed(scan_id) => Some((*owner, id)),
              _ => None,
            };
            return Ok(Some(GinCandidate { handle_li, covered }));
          }
        }
        _ => {}
      }
    }
  }
  Ok(None)
}

/// Whether a SQL type is natively text-searchable.
pub(super) const fn text_search_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::TsVector
  )
}

/// Whether a cast target is part of the text family that can be stripped.
pub(super) const fn text_cast_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar
  )
}

/// Resolves the target column slot and optional text-search config from a `tsvector` expression.
pub(super) fn tsvector_col_slot(
  plan: &PlanRef<'_>,
  mut expr: ExprId,
  eval_slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<(u32, Option<TsConfig>)> {
  while let Some(ExprNode::Cast { arg, to, .. }) = plan.expr.node(expr) {
    // A cast only forwards text-search semantics when the underlying value is
    // natively text/tsvector; `jsonb::text` (or any other cast to text) does
    // not make the column indexable as a text-search vector.
    if matches!(to, SqlType::Text | SqlType::TsVector)
      && text_search_type(plan.expr_ty(*arg).sql_type)
    {
      expr = *arg;
    } else {
      break;
    }
  }
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) if plan.expr_ty(expr).sql_type == SqlType::TsVector => {
      Some((*slot, None))
    }
    ExprNode::FuncCall {
      id: FuncId::ToTsvector,
      arg_li,
    } => {
      let sliced_arg_li = plan.expr.arg_slice(arg_li.clone())?;
      let (cfg_opt, mut col_expr) = match sliced_arg_li {
        [single] => (Some(TsConfig::Auto), *single),
        [cfg_expr, doc] => {
          let cfg_name = eval_const_text(plan, *cfg_expr, eval_slot, now_micro)?;
          (Some(TsConfig::from_name(pg_config_name(&cfg_name))?), *doc)
        }
        _ => return None,
      };
      while let Some(ExprNode::Cast { arg, to, .. }) = plan.expr.node(col_expr) {
        if text_cast_type(*to) && text_search_type(plan.expr_ty(*arg).sql_type) {
          col_expr = *arg;
        } else {
          break;
        }
      }
      match plan.expr.node(col_expr)? {
        ExprNode::Column(slot) => Some((*slot, cfg_opt)),
        _ => None,
      }
    }
    _ => None,
  }
}

/// Extracts a constant [`TsQuery`] and its tokenizer config from a query-builder function call.
pub(super) fn extract_ts_query(
  plan: &PlanRef<'_>,
  expr: ExprId,
  eval_slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<TsQuery> {
  let ExprNode::FuncCall { id: func, arg_li } = plan.expr.node(expr)? else {
    return None;
  };
  let sliced_arg_li = plan.expr.arg_slice(arg_li.clone())?;
  let (cfg, raw) = match sliced_arg_li {
    [doc] => (
      TsConfig::Auto,
      eval_const_text(plan, *doc, eval_slot, now_micro)?,
    ),
    [cfg_expr, doc] => {
      let cfg_name = eval_const_text(plan, *cfg_expr, eval_slot, now_micro)?;
      (
        TsConfig::from_name(pg_config_name(&cfg_name))?,
        eval_const_text(plan, *doc, eval_slot, now_micro)?,
      )
    }
    _ => return None,
  };
  match func {
    FuncId::ToTsquery => to_tsquery(&raw, cfg).ok(),
    FuncId::PlaintoTsquery => plainto_tsquery(&raw, cfg).ok(),
    FuncId::PhrasetoTsquery => phraseto_tsquery(&raw, cfg).ok(),
    FuncId::WebsearchToTsquery => websearch_to_tsquery(&raw, cfg).ok(),
    _ => None,
  }
}

pub(super) fn eval_slot_val(param_li: &[OwnedDatum]) -> SlotValue {
  SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  }
}
