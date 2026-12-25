//! Referential action execution (`CASCADE`, `SET NULL`, `SET DEFAULT`, `NO ACTION`)
//! routed through `DeleteExec` / `UpdateExec` and `RoutineTrampoline`.

use core::{
  cell::{Cell, OnceCell, RefCell},
  cmp::Ordering,
};
use std::rc::Rc;

use anydb_base::{ColId, OwnedDatum, PgDiag, SqlType, TableId, TimeoutBudget};
use anydb_catalog::{FkAction, FkMatch, TableMeta};
use anydb_exec::{DataRow, DeleteCfg, DeleteExec, ScalarExpr, UpdateCfg, UpdateExec, cmp_datum};
use anydb_expr::EvalEffect;
use anydb_pg_err::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{GucWrite, SequenceState};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use anydb_store::TableStore;
use hio_sync::{AbortToken, Mutex};
use ihash::{HashMap, HashSet};

use super::{
  constraint::{
    IncomingFkCheck, LeafCascadeCursor, RefMatchReq, ResolvedIncomingFk, ref_match,
    resolve_ref_col_li,
  },
  host::{EmbedDmlHost, HostCfg, HostKind},
  run::{exec_context, input_type_li, is_nextval_expr, pull_exec, reserve_row_id_li, values_exec},
  *,
};
use crate::{
  engine::{EmbedCatalog, EngineCtx, IncomingFk},
  pl_host::RoutineTrampoline,
  sql::diag::store_error_diag,
  tier2::{AfterTriggerState, GinPending},
};

mod bridge;

use bridge::OwnedCascadeBridge;

const SQLSTATE_FOREIGN_KEY_VIOLATION: &str = "23503";
const SQLSTATE_STATEMENT_TOO_COMPLEX: &str = "54001";

/// Maximum FK cascade nesting depth allowed per statement, matching PostgreSQL's
/// stack depth budget so deep valid chains complete on a 2 MiB stack while
/// pathological schemas fail cleanly.
pub(super) const MAX_CASCADE_DEPTH: usize = 256;

/// Identifies one `(parent_table, constraint, old_key, new_key, is_delete)`
/// cascade edge on the active recursion stack to break cyclic referential loops.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CascadeEdge {
  parent_table_id: TableId,
  fk_name: String,
  old_val_key: Vec<u8>,
  new_val_key: Option<Vec<u8>>,
  is_delete: bool,
}

/// Shared per-statement cascade recursion state.
#[derive(Default)]
pub(super) struct CascadeState {
  depth: usize,
  mutated_phys_id: HashSet<i64>,
  active_edge: HashSet<CascadeEdge>,
}

impl CascadeState {
  /// Returns `true` if a cascade step in this statement has mutated `phys_table_id`.
  #[inline]
  pub(super) fn has_mutated(&self, phys_table_id: i64) -> bool {
    self.mutated_phys_id.contains(&phys_table_id)
  }

  fn note_mutated(&mut self, phys_table_id: i64) {
    self.mutated_phys_id.insert(phys_table_id);
  }
}

/// RAII guard restoring `CascadeState` depth and active edge set on exit or error.
struct CascadeFrameGuard {
  state: Rc<RefCell<CascadeState>>,
  edge: CascadeEdge,
}

impl Drop for CascadeFrameGuard {
  fn drop(&mut self) {
    let mut state = self.state.borrow_mut();
    state.depth = state.depth.saturating_sub(1);
    state.active_edge.remove(&self.edge);
  }
}

type ResolvedIncomingVal<'a> = (&'a ResolvedIncomingFk, Vec<OwnedDatum>);

fn resolve_incoming_slot<'a, B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  parent: &TableMeta,
  incoming: &IncomingFk,
  slot: &'a mut Option<ResolvedIncomingFk>,
  old_row: &[(ColId, OwnedDatum)],
  new_row: Option<&[(ColId, OwnedDatum)]>,
) -> PgResult<Option<ResolvedIncomingVal<'a>>> {
  let resolved = match slot {
    Some(r) => r,
    None => slot.insert(ResolvedIncomingFk {
      ref_col_li: resolve_ref_col_li(parent, &incoming.fk)?,
      leaf_li: super::partition::collect_target_store_li(
        bridge,
        &incoming.child,
        handle_col(&incoming.child),
      )?,
    }),
  };
  let old_val_li: Vec<OwnedDatum> = resolved
    .ref_col_li
    .iter()
    .map(|col_id| col_value(old_row, *col_id))
    .collect();
  if old_val_li.iter().any(OwnedDatum::is_null) {
    return Ok(None);
  }
  if let Some(new_r) = new_row
    && resolved
      .ref_col_li
      .iter()
      .zip(&old_val_li)
      .all(|(col_id, old)| cmp_datum(&col_value(new_r, *col_id), old) == Ordering::Equal)
  {
    return Ok(None);
  }
  Ok(Some((resolved, old_val_li)))
}

/// Executes post-write referential actions (`CASCADE`, `SET NULL`,
/// `SET DEFAULT`) and `NO ACTION` validation for one deleted or re-keyed parent row.
pub(super) async fn apply_incoming_fk_li<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  incoming_li: &[IncomingFk],
  cache: &mut [Option<ResolvedIncomingFk>],
  check: IncomingFkCheck<'_>,
  cascade_state: &Rc<RefCell<CascadeState>>,
) -> PgResult<()> {
  let IncomingFkCheck {
    parent,
    store_meta: _,
    old_row,
    new_row,
    self_handle,
  } = check;
  let is_delete = new_row.is_none();

  let fk_action = |inc: &IncomingFk| {
    if is_delete {
      inc.fk.on_delete
    } else {
      inc.fk.on_update
    }
  };

  // Pass 1: Execute CASCADE / SET NULL / SET DEFAULT actions.
  type LeafFkKey = (i64, String);
  let mut seen_leaf_fk: HashSet<LeafFkKey> = HashSet::default();
  for (idx, incoming) in incoming_li.iter().enumerate() {
    if incoming.fk.match_type == FkMatch::Partial {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "MATCH PARTIAL not yet implemented",
      ));
    }
    let action = fk_action(incoming);
    if !matches!(
      action,
      FkAction::Cascade | FkAction::SetNull | FkAction::SetDefault
    ) {
      continue;
    }
    let Some((resolved, old_val_li)) =
      resolve_incoming_slot(bridge, parent, incoming, &mut cache[idx], old_row, new_row)?
    else {
      continue;
    };
    let new_val_li = new_row.map(|new_r| {
      resolved
        .ref_col_li
        .iter()
        .map(|col_id| col_value(new_r, *col_id))
        .collect::<Vec<_>>()
    });

    let Some(old_val_key) =
      fk_cache::encode_fk_cache_val(parent, &resolved.ref_col_li, &old_val_li)
    else {
      continue;
    };
    let new_val_key = new_val_li
      .as_ref()
      .and_then(|vals| fk_cache::encode_fk_cache_val(parent, &resolved.ref_col_li, vals));
    let edge = CascadeEdge {
      parent_table_id: parent.table_id,
      fk_name: incoming.fk.name.as_str().to_ascii_lowercase(),
      old_val_key,
      new_val_key,
      is_delete,
    };
    {
      let state = cascade_state.borrow();
      if state.active_edge.contains(&edge) {
        continue;
      }
      if state.depth >= MAX_CASCADE_DEPTH {
        return Err(pg_error(
          SQLSTATE_STATEMENT_TOO_COMPLEX,
          "foreign key cascade depth limit exceeded",
        ));
      }
    }

    let child_pk = target_pk_col_li(&incoming.child)?.map_or_else(Vec::new, <[ColId]>::to_vec);
    let child_store = TableStore::new(incoming.child.clone(), handle_col(&incoming.child))
      .map_err(store_error_diag)?;
    let child_full = child_store.full_projection();
    let mut out_ty = input_type_li(&incoming.child, &child_full);
    if child_pk.is_empty() {
      out_ty.push(SqlType::Int8);
    }
    let op_spec = build_cascade_op_spec(
      bridge,
      &incoming.child,
      &incoming.fk.col_li,
      &child_full,
      action,
      new_val_li.as_deref(),
    )?;
    let mut _guard: Option<CascadeFrameGuard> = None;
    for (_, leaf_meta, leaf_store) in &resolved.leaf_li {
      if !seen_leaf_fk.insert((leaf_meta.phys_table_id, edge.fk_name.clone())) {
        continue;
      }
      let mut probe = LeafCascadeCursor::new(
        &incoming.child,
        leaf_meta,
        leaf_store,
        &incoming.fk.col_li,
        &old_val_li,
      )?;
      while let Some(found) = {
        let mut txn = bridge.txn.lock().await;
        probe.next_page(&mut txn).await?
      } {
        let mut matched_rows = Vec::with_capacity(found.len());
        for (handle, val_li) in found {
          let remapped = remap_row_if_needed(leaf_meta, &incoming.child, &val_li);
          let mut row: DataRow = child_full
            .iter()
            .map(|cid| col_value(&remapped, *cid))
            .collect();
          if child_pk.is_empty() {
            row.push(super::scan::handle_datum(&handle));
          }
          matched_rows.push(row);
        }
        if matched_rows.is_empty() {
          continue;
        }
        if _guard.is_none() {
          let mut state = cascade_state.borrow_mut();
          state.depth = state.depth.saturating_add(1);
          state.active_edge.insert(edge.clone());
          _guard = Some(CascadeFrameGuard {
            state: Rc::clone(cascade_state),
            edge: edge.clone(),
          });
        }
        cascade_state
          .borrow_mut()
          .note_mutated(leaf_meta.phys_table_id);

        let action_spec = CascadeActionSpec {
          child_meta: incoming.child.clone(),
          child_full: child_full.clone(),
          child_pk: child_pk.clone(),
          out_ty: out_ty.clone(),
          matched_rows,
          op: op_spec.clone(),
        };
        let owned = OwnedCascadeBridge::from_bridge(bridge);
        let shared_state = Rc::clone(cascade_state);
        bridge
          .trampoline
          .run_boxed(Box::pin(async move {
            run_cascade_action(&owned.as_bridge(), action_spec, shared_state).await
          }))
          .await?;
      }
    }
  }

  // Pass 2: Enforce immediate `NO ACTION` constraints after cascades ran.
  let mut txn = None;
  for (idx, incoming) in incoming_li.iter().enumerate() {
    if fk_action(incoming) != FkAction::NoAction {
      continue;
    }
    let Some((resolved, old_val_li)) =
      resolve_incoming_slot(bridge, parent, incoming, &mut cache[idx], old_row, new_row)?
    else {
      continue;
    };
    let txn_guard = match txn.as_mut() {
      Some(guard) => guard,
      None => txn.insert(bridge.txn.lock().await),
    };
    let exclude = (incoming.child.table_id == parent.table_id && is_delete)
      .then_some(self_handle)
      .flatten();
    for (_, leaf_meta, store) in &resolved.leaf_li {
      let req = RefMatchReq {
        ref_meta: &incoming.child,
        child_meta: leaf_meta,
        store,
        ref_col_li: &incoming.fk.col_li,
        fk_val_li: &old_val_li,
        exclude_handle: exclude,
      };
      if ref_match(txn_guard, req).await?.is_some() {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_FOREIGN_KEY_VIOLATION,
            format!(
              "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
              parent.name.as_str(), incoming.fk.name.as_str(), incoming.child.name.as_str()
            ),
          )
          .with_table(parent.name.as_str())
          .with_constraint(incoming.fk.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

#[derive(Clone)]
enum CascadeAssignSource {
  Static(OwnedDatum),
  DefaultExpr(String),
}

#[derive(Clone)]
enum CascadeOpSpec {
  Delete,
  Update {
    target_col_li: Vec<ColId>,
    assign_li: Vec<(usize, ColId, CascadeAssignSource)>,
  },
}

struct CascadeActionSpec {
  child_meta: TableMeta,
  child_full: Vec<ColId>,
  child_pk: Vec<ColId>,
  out_ty: Vec<SqlType>,
  matched_rows: Vec<DataRow>,
  op: CascadeOpSpec,
}

fn eval_default_col<B: KvStore + Clone + 'static>(
  routine_host: &mut Option<Option<EmbedRoutineHost<B>>>,
  bridge: &BridgeCtx<'_, B>,
  child_meta: &TableMeta,
  col_id: ColId,
  expr: &str,
) -> PgResult<OwnedDatum> {
  let host = routine_host.get_or_insert_with(|| bridge.routine_host());
  let Some(r_host) = host.as_mut() else {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "routine host unavailable to evaluate SET DEFAULT",
    ));
  };
  let raw = r_host
    .eval_row_expr(child_meta, expr, None, None)
    .map_err(pl_diag_err)?;
  match child_meta.column(col_id) {
    Some(col) => coerce_for_column(col, raw),
    None => Ok(raw),
  }
}

fn build_cascade_op_spec<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  child_meta: &TableMeta,
  fk_col_li: &[ColId],
  child_full: &[ColId],
  action: FkAction,
  new_val_li: Option<&[OwnedDatum]>,
) -> PgResult<CascadeOpSpec> {
  if action == FkAction::Cascade && new_val_li.is_none() {
    return Ok(CascadeOpSpec::Delete);
  }
  let mut assign_li = Vec::with_capacity(fk_col_li.len());
  let mut routine_host = None;
  for (idx, &col_id) in fk_col_li.iter().enumerate() {
    let Some(slot) = child_full.iter().position(|c| *c == col_id) else {
      continue;
    };
    let source = match action {
      FkAction::Cascade => CascadeAssignSource::Static(
        new_val_li
          .and_then(|v| v.get(idx))
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      ),
      FkAction::SetNull => CascadeAssignSource::Static(OwnedDatum::Null),
      FkAction::SetDefault => {
        let col = child_meta.column(col_id).ok_or_else(|| {
          pg_error(
            SQLSTATE_INTERNAL_ERROR,
            "foreign key child column is missing",
          )
        })?;
        match &col.default_val {
          None => CascadeAssignSource::Static(OwnedDatum::Null),
          Some(OwnedDatum::Text(expr)) if is_nextval_expr(expr.as_str()) => {
            CascadeAssignSource::DefaultExpr(expr.to_string())
          }
          Some(OwnedDatum::Text(expr)) => CascadeAssignSource::Static(eval_default_col(
            &mut routine_host,
            bridge,
            child_meta,
            col_id,
            expr.as_str(),
          )?),
          Some(datum) => CascadeAssignSource::Static(coerce_for_column(col, datum.clone())?),
        }
      }
      FkAction::NoAction | FkAction::Restrict => {
        return Err(pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "unexpected non-mutating FK action in cascade",
        ));
      }
    };
    assign_li.push((slot, col_id, source));
  }
  Ok(CascadeOpSpec::Update {
    target_col_li: fk_col_li.to_vec(),
    assign_li,
  })
}

type UpdateSpec<'a> = (&'a TableMeta, &'a [ColId], &'a [ColId], &'a [ColId]);

struct CascadeHostCfg<'a> {
  table: &'a TableMeta,
  handle: ColId,
  kind: HostKind,
  target_col_li: Vec<ColId>,
  row_id_li: Vec<i64>,
}

fn cascade_host<'a, B: KvStore + Clone + 'static>(
  bridge: &'a BridgeCtx<'a, B>,
  spec: CascadeHostCfg<'_>,
  cascade_state: Rc<RefCell<CascadeState>>,
) -> PgResult<EmbedDmlHost<'a, B>> {
  let store = TableStore::new(spec.table.clone(), spec.handle).map_err(store_error_diag)?;
  let cfg = HostCfg {
    table: spec.table.clone(),
    store,
    kind: spec.kind,
    target_col_li: spec.target_col_li,
    conflict_update_col_li: Vec::new(),
    row_id_li: spec.row_id_li,
    defer_autoid: false,
  };
  Ok(EmbedDmlHost::new_with_cascade(bridge, cfg, cascade_state))
}

async fn run_cascade_update_batch<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  target: UpdateSpec<'_>,
  out_ty: Vec<SqlType>,
  rows: Vec<DataRow>,
  set_li: Vec<(usize, ScalarExpr)>,
  cascade_state: Rc<RefCell<CascadeState>>,
) -> PgResult<()> {
  let (child_meta, child_full, child_pk, target_col_li) = target;
  let handle = handle_col(child_meta);
  let row_id_li = if child_pk.is_empty()
    && bridge
      .engine
      .tier2
      .is_partitioned(child_meta.org_id, child_meta.db_id, child_meta.table_id)
  {
    reserve_row_id_li(bridge, child_meta, rows.len()).await?
  } else {
    Vec::new()
  };
  let mut host = cascade_host(
    bridge,
    CascadeHostCfg {
      table: child_meta,
      handle,
      kind: HostKind::Update,
      target_col_li: target_col_li.to_vec(),
      row_id_li,
    },
    cascade_state,
  )?;
  let cfg = UpdateCfg {
    projection: child_full.to_vec(),
    pk_col_li: child_pk.to_vec(),
    out_ty: Vec::new(),
    where_pred: None,
  };
  let exec_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
  let mut exec = UpdateExec::new(
    exec_store,
    Rc::clone(&bridge.txn),
    values_exec(out_ty, rows),
    cfg,
  )
  .map_err(exec_diag)?
  .with_assignment_li(set_li);
  let _ = pull_exec(&mut exec, &mut host, &mut exec_context(bridge, None)).await?;
  Ok(())
}

async fn run_cascade_action<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  spec: CascadeActionSpec,
  cascade_state: Rc<RefCell<CascadeState>>,
) -> PgResult<()> {
  let CascadeActionSpec {
    child_meta,
    child_full,
    child_pk,
    out_ty,
    matched_rows,
    op,
  } = spec;
  let handle = handle_col(&child_meta);
  match op {
    CascadeOpSpec::Delete => {
      let mut host = cascade_host(
        bridge,
        CascadeHostCfg {
          table: &child_meta,
          handle,
          kind: HostKind::Delete,
          target_col_li: Vec::new(),
          row_id_li: Vec::new(),
        },
        cascade_state,
      )?;
      let cfg = DeleteCfg {
        projection: child_full,
        pk_col_li: child_pk,
        out_ty: Vec::new(),
        where_pred: None,
      };
      let exec_store = TableStore::new(child_meta, handle).map_err(store_error_diag)?;
      let mut exec = DeleteExec::new(
        exec_store,
        Rc::clone(&bridge.txn),
        values_exec(out_ty, matched_rows),
        cfg,
      );
      let _ = pull_exec(&mut exec, &mut host, &mut exec_context(bridge, None)).await?;
      Ok(())
    }
    CascadeOpSpec::Update {
      target_col_li,
      assign_li,
    } => {
      let target: UpdateSpec<'_> = (&child_meta, &child_full, &child_pk, &target_col_li);
      let static_li: Option<Vec<(usize, ScalarExpr)>> = assign_li
        .iter()
        .map(|(slot, _, src)| match src {
          CascadeAssignSource::Static(val) => Some((*slot, ScalarExpr::Const(val.clone()))),
          CascadeAssignSource::DefaultExpr(_) => None,
        })
        .collect();
      if let Some(set_li) = static_li {
        return run_cascade_update_batch(
          bridge,
          target,
          out_ty,
          matched_rows,
          set_li,
          cascade_state,
        )
        .await;
      }
      let mut routine_host = None;
      for row in matched_rows {
        let mut set_li = Vec::with_capacity(assign_li.len());
        for (slot, col_id, src) in &assign_li {
          let val = match src {
            CascadeAssignSource::Static(val) => val.clone(),
            CascadeAssignSource::DefaultExpr(expr) => {
              super::default::prefetch_default_nextval_li(bridge, expr.as_str()).await?;
              eval_default_col(
                &mut routine_host,
                bridge,
                &child_meta,
                *col_id,
                expr.as_str(),
              )?
            }
          };
          set_li.push((*slot, ScalarExpr::Const(val)));
        }
        run_cascade_update_batch(
          bridge,
          target,
          out_ty.clone(),
          vec![row],
          set_li,
          Rc::clone(&cascade_state),
        )
        .await?;
      }
      Ok(())
    }
  }
}
