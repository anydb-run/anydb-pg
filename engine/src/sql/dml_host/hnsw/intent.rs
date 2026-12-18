//! Intent-row flush, cleanup and recovery replay.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, next_key, strinc};
use anydb_catalog::{hnsw_intent_db_prefix, hnsw_intent_key};
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_store::SqlTxn;

use super::{HnswBuffer, HnswUsageCtx, apply::flush_hnsw, encode::decode_intent};
use crate::engine::EngineCtx;

/// Applies every committed HNSW intent of one transaction start timestamp.
///
/// COPY batches stage their replayable intent rows into the SQL transaction
/// as they run, so the graph is rebuilt from the durable rows after commit.
/// The scan is paged by a `work_mem`-derived row budget and each page is
/// applied and cleaned up in its own auxiliary transaction, so commit memory
/// stays bounded regardless of the total COPied row count. A failed cleanup
/// keeps the idempotent rows for recovery replay and does not turn an already
/// durable commit into a client-visible failure.
pub(super) async fn flush_hnsw_intent_ts<B: KvClient>(
  engine: &EngineCtx<B>,
  usage: HnswUsageCtx,
  start_ts: u64,
  intent_byte: usize,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = usage.org_id;
  let db_id = usage.db_id;
  let begin = hnsw_intent_key(org_id.get(), db_id.get(), start_ts, 0);
  let mut prefix = hnsw_intent_db_prefix(org_id.get(), db_id.get());
  prefix.extend_from_slice(&start_ts.to_be_bytes());
  let Some(end) = strinc(&prefix) else {
    return Ok(());
  };
  let work_mem = engine.runtime.work_mem.max(1);
  let row_byte = intent_byte.max(1);
  if row_byte > work_mem {
    log::warn!("hnsw intent row wider than work_mem {work_mem}: {row_byte} bytes");
  }
  let mut cursor = begin;
  loop {
    let page_row = hnsw_intent_page_row(work_mem, row_byte);
    let mut txn = engine
      .begin_aux_txn(budget)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let pair_li = match txn.scan(&cursor, &end, page_row).await {
      Ok(pair_li) => pair_li,
      Err(err) => {
        rollback_aux(&mut txn).await;
        return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
      }
    };
    if pair_li.is_empty() {
      rollback_aux(&mut txn).await;
      return Ok(());
    }
    let page_len = pair_li.len();
    let last_key = pair_li.last().map(|(key, _)| key.clone());
    let mut buffer = HnswBuffer::default();
    let mut key_li = Vec::with_capacity(page_len);
    for (key, raw) in pair_li {
      let pending = match decode_intent(&raw) {
        Ok(pending) => pending,
        Err(err) => {
          rollback_aux(&mut txn).await;
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("invalid hnsw intent row: {err}"),
          ));
        }
      };
      buffer.push(pending);
      key_li.push(key);
    }
    let buffer = Rc::new(RefCell::new(buffer));
    if let Err(err) = flush_hnsw(engine, &buffer, usage, budget).await {
      rollback_aux(&mut txn).await;
      return Err(err);
    }
    if let Err(err) = cleanup_intent_page(&mut txn, &key_li).await {
      log::warn!(
        "hnsw intent cleanup failed, recovery will replay it: {}",
        err.message
      );
      rollback_aux(&mut txn).await;
    }
    let page_cap = page_row as usize;
    if page_len < page_cap {
      return Ok(());
    }
    let Some(last_key) = last_key else {
      return Ok(());
    };
    cursor = next_key(&last_key);
    if cursor.as_slice() >= end.as_slice() {
      return Ok(());
    }
  }
}

/// Hard per-page row ceiling of the intent scan.
const HNSW_INTENT_PAGE_MAX: usize = 1_024;

/// Computes the intent scan page row limit from `work_mem` and one row width.
fn hnsw_intent_page_row(work_mem: usize, row_byte: usize) -> u32 {
  (work_mem / row_byte).clamp(1, HNSW_INTENT_PAGE_MAX) as u32
}

/// Rolls back a scan-only auxiliary transaction without hiding the real error.
async fn rollback_aux<B: KvClient>(txn: &mut SqlTxn<B>) {
  if let Err(err) = txn.rollback().await {
    log::warn!("hnsw intent auxiliary rollback failed: {err}");
  }
}

/// Deletes the intent rows whose graph mutations already landed.
async fn cleanup_intent_page<B: KvClient>(txn: &mut SqlTxn<B>, key_li: &[Vec<u8>]) -> PgResult<()> {
  for key in key_li {
    txn
      .delete(key)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  txn
    .commit()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(())
}

/// Replays every pending HNSW intent of one database.
///
/// Called after the database directory and its indexes are resident. Intents
/// whose index no longer exists are dropped, and a decoded batch is applied in
/// key order so a tombstone and its replacement keep their statement order.
pub(crate) async fn replay_hnsw_intent_li<B: KvClient>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let begin = hnsw_intent_db_prefix(org_id.get(), db_id.get());
  let Some(end) = strinc(&begin) else {
    return Ok(());
  };
  let mut txn = engine
    .begin_aux_txn(budget)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let pair_li = txn
    .scan(&begin, &end, u32::MAX)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  if pair_li.is_empty() {
    txn
      .rollback()
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    return Ok(());
  }
  let mut buffer = HnswBuffer::default();
  let mut key_li = Vec::with_capacity(pair_li.len());
  for (key, raw) in pair_li {
    let pending = match decode_intent(&raw) {
      Ok(pending) => pending,
      Err(err) => {
        txn
          .rollback()
          .await
          .map_err(|rollback| pg_error(SQLSTATE_INTERNAL_ERROR, rollback.to_string()))?;
        return Err(pg_error(
          SQLSTATE_INTERNAL_ERROR,
          format!("invalid hnsw intent row: {err}"),
        ));
      }
    };
    buffer.push(pending);
    key_li.push(key);
  }
  let buffer = Rc::new(RefCell::new(buffer));
  let commit_ts = engine
    .kv_backend()
    .tso()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  flush_hnsw(
    engine,
    &buffer,
    HnswUsageCtx {
      org_id,
      db_id,
      owner: None,
      commit_ts,
    },
    budget,
  )
  .await?;
  for key in &key_li {
    txn
      .delete(key)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  txn
    .commit()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(())
}
