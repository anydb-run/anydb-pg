//! Materialized view staging table population and descriptor construction.

use anydb_base::DatabaseId;
use anydb_ddl::{MATVIEW_COMMIT_BATCH, MatView, UniqueIndex};
use anydb_fts::{
  gin::ShardedGin,
  key::GinConfig,
  store::{GinDocKey, GinWriteKey, KvGinStore},
};
use anydb_fts_core::{TsVector, parse_or_tokenize_vector};
use anydb_index::NodeWrite;
use anydb_spi_kv::KvStore;

use super::super::prelude::*;
use crate::{
  engine::{MATVIEW_REFRESH_RENEW_MS, OrgId},
  tier2::{HnswGraphConn, record_hnsw_index_usage},
};

/// One staging HNSW index and its indexed column.
type StagingHnswLi<B> = Vec<(KvHnswIndex<HnswGraphConn<B>>, ColId)>;

/// Nodes merged per bounded staging HNSW flush step.
const HNSW_FLUSH_BATCH: usize = 256;

/// One GIN index rebound to a staging physical table during refresh.
struct StagingGin {
  gin: ShardedGin,
  col_id: ColId,
  tokenizer: TsConfig,
  expression: bool,
}

/// Target physical table and optional refresh fence of a staged populate.
pub(super) struct StagingTarget<'a> {
  pub(super) phys_table_id: i64,
  pub(super) fence: Option<&'a catalog_store::ViewRefreshFence>,
}

pub(super) fn build_matview(entry: &ViewEntry, backing_meta: &TableMeta) -> MatView {
  let mut matview = if entry.populated {
    MatView::new(
      u64::from(entry.meta.view_id),
      entry.meta.name.as_str().to_owned(),
      backing_meta.phys_table_id,
    )
  } else {
    MatView::new_without_data(
      u64::from(entry.meta.view_id),
      entry.meta.name.as_str().to_owned(),
      backing_meta.phys_table_id,
    )
  };
  matview.refresh_epoch = entry.refresh_epoch;
  matview.unique_index_li = backing_meta
    .index_li
    .iter()
    .filter(|index| index.unique)
    .filter_map(|index| {
      Some(UniqueIndex {
        index_id: i64::try_from(index.index_id.get()).ok()?,
        key_col_li: index.key_col_li.clone(),
        partial: index.pred_raw.is_some(),
        expression: index.expr_raw.is_some(),
        nulls_not_distinct: index.nulls_not_distinct,
        valid: index.state.is_public(),
        deferrable: false,
      })
    })
    .collect();
  matview
}

pub(super) async fn populate_staging_rows<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  backing_meta: &TableMeta,
  target: StagingTarget<'_>,
  row_li: Vec<DataRow>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if row_li.is_empty() {
    return Ok(());
  }
  let StagingTarget {
    phys_table_id: staging_phys_table_id,
    fence,
  } = target;
  let mut staging_meta = backing_meta.clone();
  staging_meta.phys_table_id = staging_phys_table_id;
  let handle = handle_col(&staging_meta);
  let store = TableStore::new(staging_meta, handle).map_err(store_diag)?;
  let full_proj = store.full_projection();
  let table_id = backing_meta.table_id.get();

  // Tier-2 indexes are keyed by the physical table, so the staging rows must
  // be indexed under the staging id; the live registry keeps pointing at the
  // visible table until the swap commits.
  let staging_gin_li: Vec<StagingGin> = engine
    .tier2
    .gin_snapshot_li_for_table(table_id)
    .into_iter()
    .map(|gin| {
      let col_id = gin.col_id;
      let tokenizer = gin.tokenizer;
      let expression = backing_meta
        .column(col_id)
        .is_none_or(|col| col.pg_type != SqlType::TsVector);
      let cfg =
        GinConfig::new(staging_phys_table_id, IndexId::new(gin.index_id)).with_tokenizer(tokenizer);
      let sharded =
        ShardedGin::new(cfg).map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      Ok(StagingGin {
        gin: sharded,
        col_id,
        tokenizer,
        expression,
      })
    })
    .collect::<PgResult<Vec<_>>>()?;
  let mut staging_hnsw_li: StagingHnswLi<B> = Vec::new();
  let hnsw_snapshot_li = engine.tier2.hnsw_snapshot_li_for_table(table_id);
  if !hnsw_snapshot_li.is_empty() {
    let backend = engine.kv_backend();
    for hnsw in hnsw_snapshot_li {
      let spec = KvHnsw {
        phys_table_id: staging_phys_table_id,
        index_id: IndexId::new(hnsw.index_id),
      };
      // A failed staging index would let the swap publish an empty index, so
      // abort the refresh before the table becomes visible.
      let index = KvHnswIndex::new(HnswGraphConn::new(backend.clone()), spec, hnsw.metric, 4096)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      staging_hnsw_li.push((index, hnsw.col_id));
    }
  }
  let hnsw_before_ts = engine.store.tso.tso().await.map_err(store_diag)?;
  let now_ms = tso_physical_ms(hnsw_before_ts);
  let alloc = GinDocAllocator::new(engine.catalog.auto_id.as_ref());
  let write = GinWriteKey::new(
    GinDocKey::new(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    ),
    now_ms,
    budget,
  );
  let mut last_renew = Instant::now();

  for chunk in row_li.chunks(MATVIEW_COMMIT_BATCH) {
    if let Some(fence) = fence
      && last_renew.elapsed() >= Duration::from_millis(MATVIEW_REFRESH_RENEW_MS)
    {
      if fence
        .renew(&engine.catalog.kv, budget)
        .await
        .map_err(store_diag)?
        .is_none()
      {
        return Err(pg_error(
          SQLSTATE_T_R_SERIALIZATION_FAILURE,
          "materialized view refresh epoch changed",
        ));
      }
      last_renew = Instant::now();
    }
    let mut txn = engine
      .begin_aux_txn_for_db(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
        Some(auth.principal_id.get()),
      )
      .await
      .map_err(store_diag)?;
    let mut staged_li = Vec::with_capacity(chunk.len());
    for row in chunk {
      let row_id = engine
        .alloc_row_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?;
      let val_li: Vec<(ColId, OwnedDatum)> = full_proj
        .iter()
        .enumerate()
        .map(|(i, cid)| (*cid, row.get(i).cloned().unwrap_or(OwnedDatum::Null)))
        .collect();
      let handle = Handle::Int(row_id);
      store
        .insert(&mut txn, &handle, &val_li)
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      staged_li.push((row_id, val_li));
    }
    if !staging_gin_li.is_empty() {
      for staging in &staging_gin_li {
        txn.track_sidecar_prefix(staging.gin.key().prefix());
      }
      let mut gin_store = KvGinStore::new(&mut txn);
      for (row_id, val_li) in &staged_li {
        let handle = Handle::Int(*row_id);
        for staging in &staging_gin_li {
          let Some(OwnedDatum::Text(text)) = val_li
            .iter()
            .find(|(col_id, _)| *col_id == staging.col_id)
            .map(|(_, value)| value)
          else {
            continue;
          };
          let vector = if staging.expression {
            TsVector::from_text(text.as_str(), staging.tokenizer)
          } else {
            parse_or_tokenize_vector(text.as_str(), staging.tokenizer)
          };
          staging
            .gin
            .insert(&mut gin_store, &alloc, write, &handle, &vector)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      }
    }
    let outcome = txn
      .commit()
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    for (index, col_id) in &mut staging_hnsw_li {
      let result: PgResult<()> = async {
        for (row_id, val_li) in &staged_li {
          if let Some((_, OwnedDatum::Vector(vector))) =
            val_li.iter().find(|(cid, _)| cid == col_id)
          {
            // The bind keeps the persisted mapping authoritative over the graph,
            // and the integer handle keeps the primary-key bit pattern as the
            // node id, so a later bound write of the same row lands here.
            let node_id = index
              .bind_node(&Handle::Int(*row_id), budget)
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
            let write_li = [NodeWrite {
              node: node_id,
              vector: vector.as_slice(),
              neighbor_li: &[],
            }];
            index
              .put_and_enqueue_batch(&write_li, budget)
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          }
        }
        Ok(())
      }
      .await;
      record_hnsw_index_usage(
        engine,
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &*index,
      );
      result?;
    }
  }
  for (index, _) in &mut staging_hnsw_li {
    let result: PgResult<()> = async {
      while index
        .flush_delta(HNSW_FLUSH_BATCH, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        > 0
      {}
      Ok(())
    }
    .await;
    record_hnsw_index_usage(
      engine,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &*index,
    );
    result?;
  }
  Ok(())
}
