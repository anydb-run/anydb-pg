//! Statement trigger dispatch and extension index rebinding for `TRUNCATE`.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{super::super::prelude::*, target::TruncateTarget};
use crate::{
  engine::OrgId,
  tier2::{HioSpill, StmtTriggerReq},
};

/// Fires one `TRUNCATE` statement-trigger phase for every affected table.
pub(super) async fn fire_truncate_trigger_li<B: KvStore + Clone + 'static>(
  bridge: Option<&BridgeCtx<'_, B>>,
  target_li: &[TruncateTarget],
  timing: TriggerTiming,
) -> PgResult<()> {
  let Some(bridge) = bridge else {
    return Ok(());
  };
  let mut host = bridge.routine_host();
  let mut spill = HioSpill::default();
  for target in target_li {
    let Some(set) = bridge.engine.tier2.trigger_set(target.meta.table_id.get()) else {
      continue;
    };
    if !set
      .mask()
      .has(timing, TriggerLevel::Statement, TriggerEvent::Truncate)
    {
      continue;
    }
    let Some(host) = host.as_mut() else {
      continue;
    };
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: target.meta.table_id.get(),
        meta: &target.meta,
        event: TriggerEvent::Truncate,
        timing,
        host,
        capture: None,
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| Box::new(err.to_diag()))?;
  }
  Ok(())
}

/// Rebinds GIN and HNSW in-memory extension handles to the truncated table's new physical identity.
pub(crate) fn rebind_ext_after_truncate<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
) -> PgResult<()> {
  let tid = meta.table_id.get();
  if engine
    .tier2
    .parent_of_child(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id,
    )
    .is_some()
  {
    // A partition child only owns transient aliases pointing at the parent
    // prefix; its physical swap must not re-point them at the new child
    // physical space. The next child DML recreates them from the parent.
    engine.tier2.drop_table_gin(tid);
    engine.tier2.drop_table_hnsw(tid);
    return Ok(());
  }
  let gin_li = engine.tier2.gin_snapshot_li_for_table(tid);
  let hnsw_li = engine.tier2.hnsw_snapshot_li_for_table(tid);
  if gin_li.is_empty() && hnsw_li.is_empty() {
    return Ok(());
  }
  // The truncate swap already persisted the descriptor and its extension
  // payload. Re-encoding the same payload through a second CAS would only bump
  // the version again, so the cache invalidation below is all that remains.
  engine.catalog.kv.cache().remove(TableKey::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta.schema_id,
    meta.table_id,
  ));

  for gin in gin_li {
    let expression = meta
      .column(gin.col_id)
      .is_none_or(|c| c.pg_type != SqlType::TsVector);
    engine
      .tier2
      .register_gin_named(GinSpec {
        table_id: tid,
        index_id: gin.index_id,
        phys_table_id: meta.phys_table_id,
        col_id: gin.col_id,
        tokenizer: gin.tokenizer,
        expression,
        index_name: gin.index_name,
      })
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }
  for hnsw in hnsw_li {
    let backend = engine.kv_backend();
    let kv_spec = KvHnsw {
      phys_table_id: meta.phys_table_id,
      index_id: IndexId::new(hnsw.index_id),
    };
    let index = KvHnswIndex::new(HnswGraphConn::new(backend), kv_spec, hnsw.metric, 4096)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine.tier2.register_hnsw_built(HnswBuiltReq {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      table_id: tid,
      index_id: hnsw.index_id,
      col_id: hnsw.col_id,
      metric: hnsw.metric,
      index_name: hnsw.index_name,
      index,
    });
  }
  if engine
    .tier2
    .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
  {
    let mut stack = engine
      .tier2
      .partition_child_li(meta.org_id, meta.db_id, meta.table_id);
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      engine.tier2.drop_table_gin(child_id.get());
      engine.tier2.drop_table_hnsw(child_id.get());
      stack.extend(
        engine
          .tier2
          .partition_child_li(meta.org_id, meta.db_id, child_id),
      );
    }
  }
  Ok(())
}
