//! Plan eligibility recognition and row validation for fast point updates.

use anydb_base::DatabaseId;
use anydb_catalog::{EnumTypeMeta, GeneratedKind, IndexKind, IndexState};
use anydb_exec::predicate_holds_env;
use anydb_pg_err::SQLSTATE_NOT_NULL_VIOLATION;
use anydb_plan::{CatalogView, StmtKind};
use anydb_spi_kv::KvStore;
use anydb_sql_dialect::NoSysView;

use super::{
  super::{
    diag::store_diag,
    fast_select::{expr_needs_effect, has_slot_param, plain_pred, slots_within},
    prelude::*,
    *,
  },
  UpdateExecCtx,
};
use crate::{
  engine::OrgId,
  sql::dml_host::{coerce_for_column, validate_fast_update_row},
};

pub(super) type RowValueLi = Vec<(ColId, OwnedDatum)>;

/// Pre-resolved executor metadata of a single-table primary-key point update.
pub(crate) struct PointUpdateFastPlan {
  pub store: TableStore,
  pub filter: ExprId,
  pub assignment_li: Vec<Assignment>,
  pub assign_slot_li: Vec<usize>,
  pub projection: Vec<ColId>,
  pub needs_effect: bool,
  pub has_param: bool,
}

impl fmt::Debug for PointUpdateFastPlan {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PointUpdateFastPlan")
      .field("table", &self.store.meta().name.as_str())
      .field("assignment_cnt", &self.assignment_li.len())
      .finish_non_exhaustive()
  }
}

impl PointUpdateFastPlan {
  /// Recognizes the single-table point-update shape and resolves its metadata.
  pub(crate) fn build<B: KvStore + Clone + 'static>(
    plan: &Rc<PlanIr>,
    catalog: &EmbedCatalog,
    engine: &EngineCtx<B>,
    auth: &SessionIdentity,
  ) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Update
      || !plan.dml_cte_li.is_empty()
      || !plan.lock_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
      || plan.has_materialized_cte()
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let PlanNode::Update(update) = plan.node(plan.root())? else {
      return None;
    };
    if !update.from_plan_li.is_empty()
      || !update.returning_li.is_empty()
      || !update.fk_li.is_empty()
      || update.check.is_some()
      || update.assignment_li.is_empty()
    {
      return None;
    }
    let filter = update.filter?;
    let meta = &catalog.table_by_id(update.table_id)?.meta;
    let pk_li = pk_col_li(meta)?;
    // These shapes need extra writes or validation the fast path cannot model.
    if meta
      .column_li
      .iter()
      .any(|col| !col.dropped && col.attgenerated != GeneratedKind::None)
      || meta
        .constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::Check)
      || engine.tier2.has_trigger(update.table_id.get())
      || engine.tier2.has_gin(update.table_id.get())
      || meta
        .index_li
        .iter()
        .any(|idx| matches!(idx.kind, IndexKind::Gin { .. }) && idx.state.maintains_write())
      || engine
        .tier2
        .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
      || engine
        .tier2
        .parent_of_child(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          meta.table_id,
        )
        .is_some()
      || engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          update.table_id,
        )
        .is_some_and(|table| !table.fk_li.is_empty())
    {
      return None;
    }
    let projection: Vec<ColId> = meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect();
    let assignment_li = assignment_li(&plan_ref, update.assignment_li.clone()).ok()?;
    let mut assign_slot_li = Vec::with_capacity(assignment_li.len());
    let mut assigned_col_li = Vec::with_capacity(assignment_li.len());
    for assignment in &assignment_li {
      // A primary-key change needs the generic delete/insert path, and a
      // composite key still supports point reads and updates.
      if pk_li.contains(&assignment.col_id) {
        return None;
      }
      let slot = projection
        .iter()
        .position(|col| *col == assignment.col_id)?;
      if !plain_pred(&plan_ref, assignment.value, 0) {
        return None;
      }
      assigned_col_li.push(assignment.col_id);
      assign_slot_li.push(slot);
    }
    // Only fall back when an assignment touches a secondary index key or
    // INCLUDE column, or when the table has an expression, partial, non-B-tree,
    // or non-public index whose maintenance cannot be skipped safely.
    let touches_secondary_index = meta.index_li.iter().any(|index| {
      !index.is_btree()
        || index.state != IndexState::Public
        || index.expr_raw.is_some()
        || index.pred_raw.is_some()
        || index
          .key_col_li
          .iter()
          .any(|col_id| assigned_col_li.contains(col_id))
        || index
          .include_col_li
          .iter()
          .any(|col_id| assigned_col_li.contains(col_id))
    });
    if touches_secondary_index {
      return None;
    }
    let col_cnt = projection.len();
    if !plain_pred(&plan_ref, filter, 0)
      || !slots_within(&plan_ref.expr, filter, col_cnt, 0)
      || !assignment_li
        .iter()
        .all(|assignment| slots_within(&plan_ref.expr, assignment.value, col_cnt, 0))
    {
      return None;
    }
    let needs_effect = expr_needs_effect(&plan_ref, filter, 0)
      || assignment_li
        .iter()
        .any(|assignment| expr_needs_effect(&plan_ref, assignment.value, 0));
    let has_param = has_slot_param(&plan_ref);
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    Some(Rc::new(Self {
      store,
      filter,
      assignment_li,
      assign_slot_li,
      projection,
      needs_effect,
      has_param,
    }))
  }
}

pub(super) fn apply_assignments<B: KvStore + Clone + 'static>(
  ctx: &UpdateExecCtx<'_, '_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  mut row_val_li: Vec<OwnedDatum>,
) -> PgResult<Option<RowValueLi>> {
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: ctx.effect,
  };
  if !predicate_holds_env(plan_ref, fast.filter, &row_val_li, slot, env).map_err(exec_diag)? {
    return Ok(None);
  }
  let meta = fast.store.meta();
  let mut assign_li: Vec<(usize, OwnedDatum)> = Vec::with_capacity(fast.assignment_li.len());
  for (assignment, &slot_idx) in fast.assignment_li.iter().zip(&fast.assign_slot_li) {
    let value =
      eval_expr_env(plan_ref, assignment.value, &row_val_li, slot, env).map_err(exec_diag)?;
    let col_meta = meta
      .column(assignment.col_id)
      .ok_or_else(|| internal("assignment column is missing"))?;
    assign_li.push((slot_idx, coerce_for_column(col_meta, value)?));
  }
  for (slot_idx, value) in assign_li {
    if let Some(cell) = row_val_li.get_mut(slot_idx) {
      *cell = value;
    }
  }
  let new_value_li: RowValueLi = fast.projection.iter().copied().zip(row_val_li).collect();
  match ctx.bridge {
    Some(bridge) => validate_fast_update_row(bridge, meta, &new_value_li)?,
    None => validate_fast_update_row_direct(ctx.engine, ctx.auth, meta, &new_value_li)?,
  }
  Ok(Some(new_value_li))
}

fn check_enum_label(item: &EnumTypeMeta, value: &OwnedDatum) -> PgResult<()> {
  match value {
    OwnedDatum::Text(text) if !item.has_label(text.as_str()) => Err(pg_error(
      "22P02",
      format!(
        "invalid input value for enum {}: \"{}\"",
        item.name.as_str(),
        text.as_str()
      ),
    )),
    OwnedDatum::Array(array) => {
      let raw = array.as_ref();
      for index in 0..raw.len() {
        check_enum_label(item, &raw.get_owned(index).unwrap_or(OwnedDatum::Null))?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

fn validate_fast_update_row_direct<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  let has_enum = table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some());
  let dir = has_enum.then(|| engine.catalog.dir.borrow());
  for (col_id, value) in row {
    let Some(column) = table.column(*col_id) else {
      continue;
    };
    if column.dropped {
      continue;
    }
    if let Some(dir) = dir.as_deref()
      && let Some(oid) = column.enum_type_oid
      && let Some(item) = dir.enum_by_oid(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        oid,
      )
    {
      check_enum_label(item, value)?;
    }
    if column.not_null && value.is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            column.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(column.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::NotNull {
      continue;
    }
    for cid in &constraint.col_li {
      let Some((_, value)) = row.iter().find(|(col, _)| col == cid) else {
        continue;
      };
      let Some(column) = table.column(*cid) else {
        continue;
      };
      if !column.dropped && value.is_null() {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(table.name.as_str())
          .with_column(column.name.as_str())
          .with_constraint(constraint.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

pub(super) async fn mark_non_finite_numeric_if_needed<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  meta: &TableMeta,
  new_value_li: &[(ColId, OwnedDatum)],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let dirty_col_li: Vec<ColId> = new_value_li
    .iter()
    .filter_map(|(col_id, datum)| {
      let col = meta.column(*col_id)?;
      (col.pg_type == SqlType::Numeric
        && !col.has_non_finite_numeric
        && matches!(datum, OwnedDatum::Numeric(dec) if !dec.is_finite()))
      .then_some(*col_id)
    })
    .collect();
  if dirty_col_li.is_empty() {
    return Ok(());
  }
  engine
    .mark_columns_non_finite_numeric(meta, &dirty_col_li, budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}
