//! `ANALYZE` execution over table stores.

use core::num::NonZeroU32;

use anydb_base::MetaUsageCtx;
use anydb_catalog::try_handle_col;
use anydb_spi_kv::KvStore;

use super::*;
use crate::sql::dml_host::MIN_WORK_MEM;

/// Rows sampled per range by one embedded `ANALYZE`.
pub(super) const ANALYZE_SAMPLE_ROW_CNT: NonZeroU32 = NonZeroU32::MIN.saturating_add(9_999);

/// One relation selected by `ANALYZE`, with its resolved column list.
pub(crate) struct AnalyzeTarget {
  /// Relation descriptor.
  pub meta: TableMeta,
  /// Analyzed columns in table order.
  pub column_id_li: Vec<ColId>,
}

/// Collects statistics for every `ANALYZE` target and publishes them to
/// `SYS_STATS`.
pub(crate) async fn execute_analyze<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  target_li: &[AnalyzeTarget],
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> PgResult<MetaUsageCtx> {
  // The caller merges this local context only after the auxiliary transaction
  // commits, so a failed statement never leaks metadata deltas into the engine.
  let meta_usage = MetaUsageCtx::new();
  for target in target_li {
    let handle =
      try_handle_col(&target.meta).map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let store = TableStore::new(target.meta.clone(), handle).map_err(store_diag)?;
    let plan = AnalyzePlan::column(
      target.meta.phys_table_id,
      target.column_id_li.clone(),
      ANALYZE_SAMPLE_ROW_CNT,
    );
    let mut exec = PhysExec::Analyze(Box::new(
      AnalyzeExec::new(store, Rc::clone(&txn), plan).with_meta_usage(meta_usage.clone()),
    ));
    let work_mem = engine.runtime.work_mem.max(MIN_WORK_MEM);
    let mut exec_ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(budget)
      .with_abort(abort.clone())
      .with_work_mem(work_mem)
      .with_spill_work_mem(work_mem)
      .with_spill_dir(super::ctx::exec_spill_dir())
      .with_query_tracker(super::ctx::exec_query_tracker(work_mem));
    while exec
      .next_chunk(&mut exec_ctx)
      .await
      .map_err(exec_diag)?
      .is_some()
    {}
  }
  Ok(meta_usage)
}
