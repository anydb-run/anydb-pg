//! Referential action execution (`CASCADE`, `SET NULL`, `SET DEFAULT`, `NO ACTION`)
//! routed through `DeleteExec` / `UpdateExec` and `RoutineTrampoline`.

use core::{
  cell::{Cell, OnceCell, RefCell},
  cmp::Ordering,
};
use std::rc::Rc;

use anydb_base::{
  ColId, LockStrength, LockWait, OwnedDatum, ScopeId, SqlType, TableId, TimeoutBudget, strinc,
};
use anydb_catalog::{FkAction, FkMatch, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  DataRow, DeleteCfg, DeleteExec, PhysExec, ScalarExpr, UpdateCfg, UpdateExec, ValuesExec,
  cmp_datum,
};
use anydb_expr::EvalEffect;
use anydb_index::{Handle, IndexEntry, IndexSpec};
use anydb_kv::KvClient;
use anydb_pg_err::{PgDiag, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{GucWrite, SequenceState};
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  constraint::{
    IncomingFkCheck, RefMatchReq, ResolvedIncomingFk, fk_index_of, fk_index_probe_key, ref_match,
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

/// Executes post-write referential actions (`CASCADE`, `SET NULL`,
/// `SET DEFAULT`) and `NO ACTION` validation for one deleted or re-keyed parent row.
pub(super) async fn apply_incoming_fk_li<B: KvClient>(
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

  // Pass 1: Execute CASCADE / SET NULL / SET DEFAULT actions.
  type LeafFkKey = (i64, Option<ScopeId>, String);
  let mut seen_leaf_fk: HashSet<LeafFkKey> = HashSet::default();
  for (idx, incoming) in incoming_li.iter().enumerate() {
    if incoming.fk.match_type == FkMatch::Partial {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "MATCH PARTIAL not yet implemented",
      ));
    }
    let action = if is_delete {
      incoming.fk.on_delete
    } else {
      incoming.fk.on_update
    };
    if !matches!(
      action,
      FkAction::Cascade | FkAction::SetNull | FkAction::SetDefault
    ) {
      continue;
    }
    let slot = &mut cache[idx];
    if slot.is_none() {
      let ref_col_li = resolve_ref_col_li(parent, &incoming.fk)?;
      let leaf_li = super::partition::collect_target_store_li(
        bridge,
        &incoming.child,
        handle_col(&incoming.child),
      )?;
      *slot = Some(ResolvedIncomingFk {
        ref_col_li,
        leaf_li,
      });
    }
    let resolved = slot.as_ref().ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "incoming foreign key cache slot missing after resolution",
      )
    })?;
    let old_val_li: Vec<OwnedDatum> = resolved
      .ref_col_li
      .iter()
      .map(|col_id| col_value(old_row, *col_id))
      .collect();
    if old_val_li.iter().any(OwnedDatum::is_null) {
      continue;
    }
    let new_val_li = if let Some(new_r) = new_row {
      let val_li: Vec<OwnedDatum> = resolved
        .ref_col_li
        .iter()
        .map(|col_id| col_value(new_r, *col_id))
        .collect();
      let key_unchanged = val_li
        .iter()
        .zip(&old_val_li)
        .all(|(new_v, old_v)| cmp_datum(new_v, old_v) == Ordering::Equal);
      if key_unchanged {
        continue;
      }
      Some(val_li)
    } else {
      None
    };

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
    let mut matched_rows: Vec<DataRow> = Vec::new();
    let mut mutated_phys_li: Vec<i64> = Vec::new();
    {
      let mut txn = bridge.txn.lock().await;
      for (_, leaf_meta, leaf_store) in &resolved.leaf_li {
        let dedup_key = (
          leaf_meta.phys_table_id,
          leaf_meta.scope_id,
          edge.fk_name.clone(),
        );
        if !seen_leaf_fk.insert(dedup_key) {
          continue;
        }
        let found = find_matching_child_rows(
          &mut txn,
          &incoming.child,
          leaf_meta,
          leaf_store,
          &incoming.fk.col_li,
          &old_val_li,
        )
        .await?;
        if found.is_empty() {
          continue;
        }
        mutated_phys_li.push(leaf_meta.phys_table_id);
        for (handle, val_li) in found {
          let remapped = remap_row_if_needed(leaf_meta, &incoming.child, &val_li);
          let mut row = Vec::with_capacity(child_full.len() + usize::from(child_pk.is_empty()));
          for cid in &child_full {
            row.push(col_value(&remapped, *cid));
          }
          if child_pk.is_empty() {
            row.push(super::scan::handle_datum(&handle));
          }
          matched_rows.push(row);
        }
      }
    }
    if matched_rows.is_empty() {
      continue;
    }

    let _guard = {
      let mut state = cascade_state.borrow_mut();
      state.depth = state.depth.saturating_add(1);
      state.active_edge.insert(edge.clone());
      for phys_id in mutated_phys_li {
        state.note_mutated(phys_id);
      }
      CascadeFrameGuard {
        state: Rc::clone(cascade_state),
        edge,
      }
    };

    let mut out_ty = input_type_li(&incoming.child, &child_full);
    if child_pk.is_empty() {
      out_ty.push(SqlType::Int8);
    }

    let action_spec = build_cascade_action_spec(CascadeSpecReq {
      bridge,
      child_meta: &incoming.child,
      fk_col_li: &incoming.fk.col_li,
      child_full: &child_full,
      child_pk: &child_pk,
      out_ty,
      matched_rows,
      action,
      new_val_li: new_val_li.as_deref(),
    })?;

    let owned = OwnedCascadeBridge::from_bridge(bridge);
    let shared_state = Rc::clone(cascade_state);
    bridge
      .trampoline
      .run_boxed(Box::pin(async move {
        let sub_bridge = owned.as_bridge();
        run_cascade_action(&sub_bridge, action_spec, shared_state).await
      }))
      .await?;
  }

  // Pass 2: Enforce immediate `NO ACTION` constraints after cascades ran.
  let has_no_action = incoming_li.iter().any(|incoming| {
    let action = if is_delete {
      incoming.fk.on_delete
    } else {
      incoming.fk.on_update
    };
    action == FkAction::NoAction
  });
  if !has_no_action {
    return Ok(());
  }

  let mut txn = bridge.txn.lock().await;
  for (idx, incoming) in incoming_li.iter().enumerate() {
    let action = if is_delete {
      incoming.fk.on_delete
    } else {
      incoming.fk.on_update
    };
    if action != FkAction::NoAction {
      continue;
    }
    let slot = &mut cache[idx];
    if slot.is_none() {
      let ref_col_li = resolve_ref_col_li(parent, &incoming.fk)?;
      let leaf_li = super::partition::collect_target_store_li(
        bridge,
        &incoming.child,
        handle_col(&incoming.child),
      )?;
      *slot = Some(ResolvedIncomingFk {
        ref_col_li,
        leaf_li,
      });
    }
    let resolved = slot.as_ref().ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "incoming foreign key cache slot missing after resolution",
      )
    })?;
    let old_val_li: Vec<OwnedDatum> = resolved
      .ref_col_li
      .iter()
      .map(|col_id| col_value(old_row, *col_id))
      .collect();
    if old_val_li.iter().any(OwnedDatum::is_null) {
      continue;
    }
    if let Some(new_r) = new_row {
      let key_unchanged = resolved
        .ref_col_li
        .iter()
        .zip(&old_val_li)
        .all(|(col_id, old)| cmp_datum(&col_value(new_r, *col_id), old) == Ordering::Equal);
      if key_unchanged {
        continue;
      }
    }
    let exclude = (incoming.child.table_id == parent.table_id && is_delete)
      .then_some(self_handle)
      .flatten();
    for (_, leaf_meta, store) in &resolved.leaf_li {
      if ref_match(
        &mut txn,
        RefMatchReq {
          ref_meta: &incoming.child,
          child_meta: leaf_meta,
          store,
          ref_col_li: &incoming.fk.col_li,
          fk_val_li: &old_val_li,
          exclude_handle: exclude,
        },
      )
      .await?
      .is_some()
      {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_FOREIGN_KEY_VIOLATION,
            format!(
              "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
              parent.name.as_str(),
              incoming.fk.name.as_str(),
              incoming.child.name.as_str()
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

/// Finds all rows in `leaf_store` whose `child_parent_col_li` match `old_val_li`.
async fn find_matching_child_rows<B: KvClient>(
  txn: &mut SqlTxn<B>,
  child_parent_meta: &TableMeta,
  leaf_meta: &TableMeta,
  leaf_store: &TableStore,
  child_parent_col_li: &[ColId],
  old_val_li: &[OwnedDatum],
) -> PgResult<Vec<(Handle, Vec<(ColId, OwnedDatum)>)>> {
  let child_col_li = image::child_projection(child_parent_meta, leaf_meta, child_parent_col_li);
  if child_col_li.len() != old_val_li.len() {
    return Ok(Vec::new());
  }
  let leaf_full = leaf_store.full_projection();
  let paired: Vec<(ColId, OwnedDatum)> = child_col_li
    .iter()
    .copied()
    .zip(old_val_li.iter().cloned())
    .collect();
  let pk_li = target_pk_col_li(leaf_meta)?;
  if pk_li.is_some_and(|pk| same_col_set(&child_col_li, pk))
    && let Some(handle) = encode_pk_handle(leaf_meta, &paired)
  {
    let key = leaf_store.row_key(&handle);
    let raw_opt = if txn.can_pipeline() {
      txn.get(&key).await.map_err(store_error_diag)?
    } else {
      txn
        .get_for_update_row(&key, LockStrength::Update, LockWait::Block)
        .await
        .map_err(store_error_diag)?
    };
    let Some(raw) = raw_opt else {
      return Ok(Vec::new());
    };
    let val_li = leaf_store
      .decode(&raw, &leaf_full)
      .map_err(store_error_diag)?;
    return Ok(vec![(handle, val_li)]);
  }

  if let Some(index) = fk_index_of(leaf_meta, &child_col_li) {
    let spec = IndexSpec::from_meta(
      leaf_meta.org_id,
      leaf_meta.phys_table_id,
      leaf_meta.scope_id,
      index,
      None,
      None,
    )
    .map_err(error_diag)?
    .with_handle_kind(leaf_meta.handle_kind());
    let Some(start) = fk_index_probe_key(leaf_meta, &spec, &child_col_li, old_val_li)? else {
      return Ok(Vec::new());
    };
    let Some(stop) = strinc(&start) else {
      return Ok(Vec::new());
    };
    if txn.isolation().is_serializable() {
      txn
        .track_range_epoch(leaf_meta.phys_table_id, leaf_meta.scope_id, &start, &stop)
        .await
        .map_err(store_error_diag)?;
    }
    let pair_li = super::scan::scan_key_range_all(txn, &start, &stop).await?;
    let mut handle_li = Vec::with_capacity(pair_li.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(pair_li.len());
    for (key, value) in pair_li {
      let decoded = spec
        .decode(&IndexEntry { key, value })
        .map_err(error_diag)?;
      if seen.insert(decoded.handle.encode_handle()) {
        handle_li.push(decoded.handle);
      }
    }
    if handle_li.is_empty() {
      return Ok(Vec::new());
    }
    let fetched_li = leaf_store
      .batch_get(txn, &handle_li, &leaf_full)
      .await
      .map_err(store_error_diag)?;
    let mut out = Vec::with_capacity(fetched_li.len());
    for (handle, row_opt) in handle_li.into_iter().zip(fetched_li) {
      if let Some(val_li) = row_opt {
        out.push((handle, val_li));
      }
    }
    return Ok(out);
  }

  let existing = super::scan::scan_table_all(txn, leaf_store, &leaf_full).await?;
  let mut out = Vec::new();
  for (raw_key, ref_row) in existing {
    let matched = child_col_li.iter().zip(old_val_li).all(|(cid, expected)| {
      let actual = col_value(&ref_row, *cid);
      cmp_datum(&actual, expected) == Ordering::Equal
    });
    if matched {
      let handle = leaf_store
        .decode_row_handle(&raw_key)
        .map_err(store_error_diag)?;
      out.push((handle, ref_row));
    }
  }
  Ok(out)
}

enum CascadeAssignSource {
  Static(OwnedDatum),
  DefaultExpr(String),
}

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

struct CascadeSpecReq<'a, B: KvClient> {
  bridge: &'a BridgeCtx<'a, B>,
  child_meta: &'a TableMeta,
  fk_col_li: &'a [ColId],
  child_full: &'a [ColId],
  child_pk: &'a [ColId],
  out_ty: Vec<SqlType>,
  matched_rows: Vec<DataRow>,
  action: FkAction,
  new_val_li: Option<&'a [OwnedDatum]>,
}

fn build_cascade_action_spec<B: KvClient>(
  req: CascadeSpecReq<'_, B>,
) -> PgResult<CascadeActionSpec> {
  let CascadeSpecReq {
    bridge,
    child_meta,
    fk_col_li,
    child_full,
    child_pk,
    out_ty,
    matched_rows,
    action,
    new_val_li,
  } = req;
  if action == FkAction::Cascade && new_val_li.is_none() {
    return Ok(CascadeActionSpec {
      child_meta: child_meta.clone(),
      child_full: child_full.to_vec(),
      child_pk: child_pk.to_vec(),
      out_ty,
      matched_rows,
      op: CascadeOpSpec::Delete,
    });
  }
  let mut assign_li = Vec::with_capacity(fk_col_li.len());
  let mut routine_host = None;
  for (idx, &col_id) in fk_col_li.iter().enumerate() {
    let Some(slot) = child_full.iter().position(|c| *c == col_id) else {
      continue;
    };
    let source = match action {
      FkAction::Cascade => {
        let val = new_val_li
          .and_then(|vals| vals.get(idx))
          .cloned()
          .unwrap_or(OwnedDatum::Null);
        CascadeAssignSource::Static(val)
      }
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
          Some(OwnedDatum::Text(expr)) => {
            if routine_host.is_none() {
              routine_host = bridge.routine_host();
            }
            let Some(host) = routine_host.as_mut() else {
              return Err(pg_error(
                SQLSTATE_INTERNAL_ERROR,
                "routine host unavailable to evaluate SET DEFAULT",
              ));
            };
            let raw = host
              .eval_row_expr(child_meta, expr.as_str(), None, None)
              .map_err(pl_diag_err)?;
            let coerced = coerce_for_column(col, raw)?;
            CascadeAssignSource::Static(coerced)
          }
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
  Ok(CascadeActionSpec {
    child_meta: child_meta.clone(),
    child_full: child_full.to_vec(),
    child_pk: child_pk.to_vec(),
    out_ty,
    matched_rows,
    op: CascadeOpSpec::Update {
      target_col_li: fk_col_li.to_vec(),
      assign_li,
    },
  })
}

async fn run_cascade_action<B: KvClient>(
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
      let host_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
      let mut host = EmbedDmlHost::new_with_cascade(
        bridge,
        HostCfg {
          table: child_meta.clone(),
          store: host_store,
          kind: HostKind::Delete,
          target_col_li: Vec::new(),
          conflict_update_col_li: Vec::new(),
          row_id_li: Vec::new(),
          defer_autoid: false,
        },
        cascade_state,
      );
      let cfg = DeleteCfg {
        projection: child_full,
        pk_col_li: child_pk,
        out_ty: Vec::new(),
        where_pred: None,
      };
      let input: Box<PhysExec<B>> = values_exec(out_ty, matched_rows);
      let exec_store = TableStore::new(child_meta, handle).map_err(store_error_diag)?;
      let mut exec = DeleteExec::new(exec_store, Rc::clone(&bridge.txn), input, cfg);
      let mut exec_ctx = exec_context(bridge, None);
      let _ = pull_exec(&mut exec, &mut host, &mut exec_ctx).await?;
      Ok(())
    }
    CascadeOpSpec::Update {
      target_col_li,
      assign_li,
    } => {
      let static_li: Option<Vec<(usize, ScalarExpr)>> = assign_li
        .iter()
        .map(|(slot, _, src)| match src {
          CascadeAssignSource::Static(val) => Some((*slot, ScalarExpr::Const(val.clone()))),
          CascadeAssignSource::DefaultExpr(_) => None,
        })
        .collect();
      if let Some(set_li) = static_li {
        let row_id_li = if child_pk.is_empty()
          && bridge.engine.tier2.is_partitioned(
            child_meta.org_id,
            child_meta.db_id,
            child_meta.table_id,
          ) {
          reserve_row_id_li(bridge, &child_meta, matched_rows.len()).await?
        } else {
          Vec::new()
        };
        let host_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
        let mut host = EmbedDmlHost::new_with_cascade(
          bridge,
          HostCfg {
            table: child_meta.clone(),
            store: host_store,
            kind: HostKind::Update,
            target_col_li,
            conflict_update_col_li: Vec::new(),
            row_id_li,
            defer_autoid: false,
          },
          cascade_state,
        );
        let cfg = UpdateCfg {
          projection: child_full,
          pk_col_li: child_pk,
          out_ty: Vec::new(),
          where_pred: None,
        };
        let input: Box<PhysExec<B>> = values_exec(out_ty, matched_rows);
        let exec_store = TableStore::new(child_meta, handle).map_err(store_error_diag)?;
        let mut exec = UpdateExec::new(exec_store, Rc::clone(&bridge.txn), input, cfg)
          .map_err(exec_diag)?
          .with_assignment_li(set_li);
        let mut exec_ctx = exec_context(bridge, None);
        let _ = pull_exec(&mut exec, &mut host, &mut exec_ctx).await?;
        return Ok(());
      }

      // Per-row evaluation when SET DEFAULT includes `nextval(...)`.
      let mut routine_host = bridge.routine_host();
      let is_part = bridge.engine.tier2.is_partitioned(
        child_meta.org_id,
        child_meta.db_id,
        child_meta.table_id,
      );
      for row in matched_rows {
        let mut set_li = Vec::with_capacity(assign_li.len());
        for (slot, col_id, src) in &assign_li {
          let val = match src {
            CascadeAssignSource::Static(val) => val.clone(),
            CascadeAssignSource::DefaultExpr(expr) => {
              super::default::prefetch_default_nextval_li(bridge, expr.as_str()).await?;
              let Some(r_host) = routine_host.as_mut() else {
                return Err(pg_error(
                  SQLSTATE_INTERNAL_ERROR,
                  "routine host unavailable to evaluate SET DEFAULT",
                ));
              };
              let raw = r_host
                .eval_row_expr(&child_meta, expr.as_str(), None, None)
                .map_err(pl_diag_err)?;
              match child_meta.column(*col_id) {
                Some(col) => coerce_for_column(col, raw)?,
                None => raw,
              }
            }
          };
          set_li.push((*slot, ScalarExpr::Const(val)));
        }
        let row_id_li = if child_pk.is_empty() && is_part {
          reserve_row_id_li(bridge, &child_meta, 1).await?
        } else {
          Vec::new()
        };
        let host_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
        let mut host = EmbedDmlHost::new_with_cascade(
          bridge,
          HostCfg {
            table: child_meta.clone(),
            store: host_store,
            kind: HostKind::Update,
            target_col_li: target_col_li.clone(),
            conflict_update_col_li: Vec::new(),
            row_id_li,
            defer_autoid: false,
          },
          Rc::clone(&cascade_state),
        );
        let cfg = UpdateCfg {
          projection: child_full.clone(),
          pk_col_li: child_pk.clone(),
          out_ty: Vec::new(),
          where_pred: None,
        };
        let input: Box<PhysExec<B>> =
          Box::new(PhysExec::Values(ValuesExec::new(out_ty.clone(), vec![row])));
        let exec_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
        let mut exec = UpdateExec::new(exec_store, Rc::clone(&bridge.txn), input, cfg)
          .map_err(exec_diag)?
          .with_assignment_li(set_li);
        let mut exec_ctx = exec_context(bridge, None);
        let _ = pull_exec(&mut exec, &mut host, &mut exec_ctx).await?;
      }
      Ok(())
    }
  }
}
