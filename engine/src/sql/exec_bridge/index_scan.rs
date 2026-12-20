//! Secondary-index covering plan resolution, execution assembly and `EXPLAIN` annotation.

use std::rc::Rc;

use anydb_base::ScopeId;
use anydb_kv::{CoprClient, KvClient};
use anydb_plan::{
  IndexScanNode, StatsCatalogSpi,
  opt::{
    index::{CoveringCheck, build_covering_scan_plan},
    order::index_order_li,
  },
};

use super::{prelude::*, range::SecondaryIndexPick, *};

/// Inclusive-start / exclusive-end index key range bytes.
pub(super) type IndexKeySpan = (Vec<u8>, Vec<u8>);

/// Inputs for building a secondary-index executor in covering or lookup mode.
pub(super) struct SecondaryIndexExecCfg<'a, B: KvClient> {
  pub(super) store: TableStore,
  pub(super) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(super) copr_client: Option<&'a Rc<CoprClient<B>>>,
  pub(super) meta: &'a TableMeta,
  pub(super) index: IndexMeta,
  pub(super) scan_scope_id: Option<ScopeId>,
  pub(super) projection: Vec<ColId>,
  pub(super) used_slot_li: Option<&'a [usize]>,
  pub(super) out_ty: Vec<SqlType>,
  pub(super) sys_col_li: &'a [SystemColumn],
  pub(super) has_lock: bool,
  pub(super) allow_covering: bool,
  pub(super) pushdown_range: Option<IndexKeySpan>,
  pub(super) hint: Option<SecondaryIndexPick>,
  pub(super) residual: Option<Predicate>,
}

/// Extracts pessimistic lock strength and wait policy for `id` when present.
pub(super) fn scan_lock_of(
  plan: &PlanRef<'_>,
  id: PlanId,
) -> Option<(StoreLockStrength, LockWait)> {
  plan
    .lock_li
    .iter()
    .find(|spec| spec.plan == id)
    .map(|spec| {
      let strength = match spec.strength {
        AstLockStrength::Update => StoreLockStrength::Update,
        AstLockStrength::NoKeyUpdate => StoreLockStrength::NoKeyUpdate,
        AstLockStrength::Share => StoreLockStrength::Share,
        AstLockStrength::KeyShare => StoreLockStrength::KeyShare,
      };
      let policy = match spec.wait {
        AstLockWait::Block => LockWait::Block,
        AstLockWait::NoWait => LockWait::NoWait,
        AstLockWait::SkipLocked => LockWait::SkipLocked,
      };
      (strength, policy)
    })
}

/// Builds a secondary-index executor, attaching a covering projection when eligible.
pub(super) fn build_secondary_index_exec<B: KvClient>(
  cfg: SecondaryIndexExecCfg<'_, B>,
) -> Result<Box<PhysExec<B>>, ExecError> {
  let covering = cfg.allow_covering.then(|| {
    build_covering_scan_plan(&CoveringCheck {
      table: cfg.meta,
      index: &cfg.index,
      scan_scope_id: cfg.scan_scope_id,
      projection_li: &cfg.projection,
      used_slot_li: cfg.used_slot_li,
      sys_col_li: cfg.sys_col_li,
      has_lock: cfg.has_lock,
    })
  });
  let covering = covering.flatten();
  let mut lookup =
    IndexLookUpExec::from_index(cfg.store, cfg.txn, cfg.index, cfg.projection, cfg.out_ty)?;
  if let Some(shared_copr) = cfg.copr_client {
    lookup = lookup.with_copr(Rc::clone(shared_copr));
  }
  if let Some((start, stop)) = cfg.pushdown_range {
    lookup = lookup.with_range(start, stop);
  }
  if let Some(pick) = cfg.hint {
    lookup = lookup.with_range(pick.start, pick.stop);
    if pick.reverse {
      lookup = lookup.with_reverse(true);
    }
    if let Some(lim) = pick.limit {
      lookup = lookup.with_limit(lim);
    }
  }
  if let Some(pred) = cfg.residual {
    lookup = lookup.with_residual(pred);
  }
  if let Some(cov) = covering {
    lookup = lookup.with_covering(cov);
  }
  Ok(Box::new(PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
    lookup,
  )))))
}

/// Annotates `plan` with the secondary-index and covering-scan choices that
/// execution will take so `EXPLAIN` matches runtime behaviour.
pub(super) fn annotate_explain_index_scans<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &mut PlanIr,
  param_li: &[OwnedDatum],
  stats: Option<&dyn StatsCatalogSpi>,
) {
  let snapshot = plan.clone();
  let plan_ref = PlanIr::as_ref(&snapshot);
  let gin_active = plan_has_tsvector_match(&plan_ref);
  let eval_slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&ctx.effect)),
    ..SlotValue::default()
  };

  for (idx, dst_node) in plan
    .node_li
    .iter_mut()
    .enumerate()
    .take(snapshot.node_li.len())
  {
    let Ok(raw_id) = u32::try_from(idx) else {
      continue;
    };
    let id = PlanId(raw_id);
    match snapshot.node(id) {
      Some(PlanNode::Scan(scan)) => {
        if gin_active || !scan.sys_col_li.is_empty() || scan_lock_of(&plan_ref, id).is_some() {
          continue;
        }
        let Ok(meta) = ctx.table_meta(scan.table_id) else {
          continue;
        };
        if ctx
          .engine
          .tier2
          .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
        {
          continue;
        }
        let Ok(projection) = extract_col_ref_li(&plan_ref, scan.col_li.clone()) else {
          continue;
        };
        let pred_ctx = collect_scan_context_pred(&ScanPredReq {
          plan: &plan_ref,
          scan_id: id,
          scan_filter: scan.filter,
          meta: &meta,
          projection: &projection,
          slot: &eval_slot,
          now_micro: Some(ctx.stmt_now_micro),
        });
        if extract_pk_point_handle_li_with_prefix(
          &plan_ref,
          &pred_ctx.direct_pred_li,
          &PkPointCtx {
            meta: &meta,
            projection: Some(&projection),
            now_micro: Some(ctx.stmt_now_micro),
          },
          &eval_slot,
          &pred_ctx.eq_li,
        )
        .is_some()
        {
          continue;
        }
        let used_slot_li = compute_scan_used_slot_li(&plan_ref, id, projection.len());
        let hint_ctx = ScanHintCtx {
          plan: &plan_ref,
          scan_id: id,
          pred_ctx: &pred_ctx,
          meta: &meta,
          projection: &projection,
          used_slot_li: used_slot_li.as_deref(),
          slot: &eval_slot,
          now_micro: Some(ctx.stmt_now_micro),
        };
        let range_hint = extract_pk_range_and_limit_ctx(&hint_ctx);
        if range_hint.limit == Some(0) {
          continue;
        }
        let Some(idx_pick) = select_best_secondary_index_with_stats(&hint_ctx, &range_hint, stats)
        else {
          continue;
        };
        let index_only = build_covering_scan_plan(&CoveringCheck {
          table: &meta,
          index: &idx_pick.index,
          scan_scope_id: scan.scope_id,
          projection_li: &projection,
          used_slot_li: used_slot_li.as_deref(),
          sys_col_li: &scan.sys_col_li,
          has_lock: false,
        })
        .is_some();
        let key_slot = idx_pick
          .index
          .key_col_li
          .first()
          .and_then(|cid| projection.iter().position(|col| col == cid))
          .and_then(|pos| u32::try_from(pos).ok());
        *dst_node = PlanNode::IndexScan(Box::new(IndexScanNode {
          table_id: scan.table_id,
          index_id: idx_pick.index.index_id,
          schema_sig: scan.schema_sig,
          scope_id: scan.scope_id,
          col_li: scan.col_li.clone(),
          key_slot,
          sys_col_li: scan.sys_col_li.clone(),
          index_only,
          filter: scan.filter,
          tier_policy: scan.tier_policy,
          order_li: index_order_li(&meta, &idx_pick.index),
        }));
      }
      Some(PlanNode::IndexScan(scan)) if scan.index_only => {
        let Ok(meta) = ctx.table_meta(scan.table_id) else {
          continue;
        };
        let Some(index) = meta
          .index_li
          .iter()
          .find(|item| item.index_id == scan.index_id)
        else {
          continue;
        };
        let Ok(projection) = extract_col_ref_li(&plan_ref, scan.col_li.clone()) else {
          continue;
        };
        let used_slot_li = compute_scan_used_slot_li(&plan_ref, id, projection.len());
        let has_lock = scan_lock_of(&plan_ref, id).is_some();
        let covered = scan
          .covering_scan_plan(&meta, index, &projection, used_slot_li.as_deref(), has_lock)
          .is_some();
        if !covered && let PlanNode::IndexScan(node) = dst_node {
          node.index_only = false;
        }
      }
      _ => {}
    }
  }
}
