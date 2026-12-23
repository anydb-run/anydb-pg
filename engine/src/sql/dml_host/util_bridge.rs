//! Small bridges between the DML executor and the shared engine helpers.

use core::ops::Range;

use anydb_base::DatabaseId;
use anydb_exec::unnest_item_li;
use anydb_spi_kv::KvStore;

use super::*;
use crate::engine::{IncomingFk, OrgId};

/// Evaluates one expression, reserving distributed sequence values on demand.
pub(super) async fn eval_expr_with_refill<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  sequence: &Rc<RefCell<SequenceState>>,
  budget: TimeoutBudget,
  mut eval_fn: impl FnMut() -> Result<OwnedDatum, AnyDbExecError>,
) -> Result<OwnedDatum, AnyDbExecError> {
  sequence.borrow_mut().begin_eval();
  let outcome = loop {
    match eval_fn() {
      Ok(value) => break Ok(value),
      Err(AnyDbExecError::SequenceRefill) => {
        if let Err(err) = engine.refill_sequence_pending_for(sequence, budget).await {
          break Err(AnyDbExecError::SysView(Box::new(
            anydb_exec::SysViewError {
              sqlstate: "XX000",
              message: err.to_string().into(),
            },
          )));
        }
        // The retried expression replays the values already handed out, so
        // `nextval('s') + nextval('s')` consumes one fresh value per call.
        sequence.borrow_mut().reset_eval_cursor();
      }
      Err(err) => break Err(err),
    }
  };
  sequence.borrow_mut().finish_eval();
  outcome
}

/// Evaluates one `VALUES` source, expanding set-returning columns.
///
/// Scalar columns repeat across every expanded row while a set-returning
/// column spreads its elements and pads shorter columns with `NULL`.
pub(super) async fn value_row_li<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  source: (Range<u32>, u32),
) -> PgResult<Vec<DataRow>> {
  let DmlExecCtx {
    bridge,
    plan_ref,
    slot,
    sys_host,
    ..
  } = ctx.clone();
  let (source_li, row_len) = source;
  let expr_li = expr_ref_li(plan_ref, source_li)?;
  let width = row_len.max(1) as usize;
  let mut row_li = Vec::with_capacity(expr_li.len() / width);
  let mut scratch = EvalScratch::new(plan_ref);
  let env = EvalEnv {
    host: sys_host.as_deref(),
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(bridge.stmt_now_micro),
    effect: Some(bridge.effect.as_ref()),
  };
  let value_slot = slot.clone();
  for chunk in expr_li.chunks(width) {
    let mut column_li: Vec<InsertColumn> = Vec::with_capacity(chunk.len());
    let mut has_srf = false;
    let mut row_cnt = 0usize;
    for expr in chunk {
      let srf = match plan_ref.expr.node(*expr) {
        Some(ExprNode::FuncCall {
          id: FuncId::Unnest,
          arg_li,
        }) => plan_ref
          .expr
          .arg_slice(arg_li.clone())
          .and_then(|slice| slice.first().copied()),
        Some(ExprNode::FuncCall {
          id: FuncId::JsonbArrayElements | FuncId::JsonbArrayElementsText,
          ..
        }) => Some(*expr),
        _ => None,
      };
      if let Some(inner) = srf {
        has_srf = true;
        let value = eval_expr_with_refill(bridge.engine, &bridge.sequence, bridge.budget, || {
          eval_expr_with_env(plan_ref, inner, &[], &value_slot, &mut scratch, env)
        })
        .await
        .map_err(exec_diag)?;
        let item_li = unnest_item_li(value);
        row_cnt = row_cnt.max(item_li.len());
        column_li.push(InsertColumn::Spread(item_li));
        continue;
      }
      let value = eval_expr_with_refill(bridge.engine, &bridge.sequence, bridge.budget, || {
        eval_expr_with_env(plan_ref, *expr, &[], &value_slot, &mut scratch, env)
      })
      .await
      .map_err(exec_diag)?;
      column_li.push(InsertColumn::Scalar(value));
    }
    // A `VALUES` row without a set-returning column produces exactly one row;
    // an empty or NULL SRF expansion produces none.
    if !has_srf {
      row_cnt = 1;
    }
    for index in 0..row_cnt {
      row_li.push(
        column_li
          .iter()
          .map(|column| match column {
            InsertColumn::Scalar(value) => value.clone(),
            InsertColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          })
          .collect(),
      );
    }
  }
  Ok(row_li)
}

/// One `VALUES` column: repeated for every expanded row, or spread across them.
enum InsertColumn {
  Scalar(OwnedDatum),
  Spread(Vec<OwnedDatum>),
}
pub(super) fn table_fk_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
) -> Vec<ForeignKey> {
  engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    )
    .map(|table| table.fk_li.clone())
    .unwrap_or_default()
}

/// Collects every foreign key that references `parent` inside this database.
///
/// Uses the catalog directory's maintained reverse index (including
/// self-referencing foreign keys) so a parent `DELETE` or `UPDATE` never scans
/// the whole database.
pub(super) fn referencing_fk_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parent: &TableMeta,
) -> Vec<IncomingFk> {
  let dir = engine.catalog.dir.borrow();
  let mut out = dir.incoming_fk_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    parent.table_id,
  );
  // If `parent` is a partition leaf, also include FKs targeting its partition
  // ancestors so direct DML on a leaf enforces/cascades parent constraints.
  let mut cur_id = parent.table_id;
  while let Some(anc_id) = engine.tier2.parent_of_child(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    cur_id,
  ) {
    for item in dir.incoming_fk_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      anc_id,
    ) {
      if !out.iter().any(|existing| {
        existing.child.table_id == item.child.table_id
          && existing
            .fk
            .name
            .as_str()
            .eq_ignore_ascii_case(item.fk.name.as_str())
      }) {
        out.push(item);
      }
    }
    cur_id = anc_id;
  }
  // DDL updates (`CREATE INDEX`, `DROP INDEX`, `ALTER TABLE`) replace the
  // child's catalog entry without rebuilding `incoming_fk`, so resolve the
  // current child `TableMeta` to keep secondary index and column metadata live.
  for item in &mut out {
    if let Some(live) = dir.table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      item.child.table_id,
    ) {
      item.child = live.meta.clone();
    }
  }
  drop(dir);
  // `ALTER TABLE ... ADD FOREIGN KEY` copies the FK onto partition leaves too,
  // while `collect_target_store_li` on the partitioned child already covers all
  // leaves. Drop redundant leaf entries whose ancestor carries the same FK.
  if out.len() > 1 {
    let present: Vec<(TableId, String)> = out
      .iter()
      .map(|item| {
        (
          item.child.table_id,
          item.fk.name.as_str().to_ascii_lowercase(),
        )
      })
      .collect();
    out.retain(|item| {
      let fk_name = item.fk.name.as_str().to_ascii_lowercase();
      let mut cid = item.child.table_id;
      while let Some(anc_id) = engine.tier2.parent_of_child(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        cid,
      ) {
        if present
          .iter()
          .any(|(tid, name)| *tid == anc_id && *name == fk_name)
        {
          return false;
        }
        cid = anc_id;
      }
      true
    });
  }
  out
}
