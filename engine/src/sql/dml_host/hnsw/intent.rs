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
  let begin = hnsw_intent_key(usage.org_id.get(), usage.db_id.get(), start_ts, 0);
  let mut prefix = hnsw_intent_db_prefix(usage.org_id.get(), usage.db_id.get());
  prefix.extend_from_slice(&start_ts.to_be_bytes());
  let Some(end) = strinc(&prefix) else {
    return Ok(());
  };
  let work_mem = engine.runtime.work_mem.max(1);
  let row_byte = intent_byte.max(1);
  if row_byte > work_mem {
    log::warn!("hnsw intent row wider than work_mem {work_mem}: {row_byte} bytes");
  }
  flush_hnsw_intent_range(
    engine,
    IntentPager {
      begin,
      end,
      usage,
      budget,
      initial_row_byte: Some(row_byte),
      cleanup_failure_fatal: false,
    },
  )
  .await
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

/// One intent prefix range to drain plus its page-budget parameters.
struct IntentPager {
  begin: Vec<u8>,
  end: Vec<u8>,
  usage: HnswUsageCtx,
  budget: TimeoutBudget,
  /// Measured row width from staging, or `None` to measure the first page.
  initial_row_byte: Option<usize>,
  /// Whether a cleanup failure aborts instead of leaving rows for replay.
  cleanup_failure_fatal: bool,
}

/// Scans one intent key prefix in bounded pages and applies each page in its
/// own auxiliary transaction.
///
/// Every page after the first reuses the widest row seen so a mixed-width
/// intent stream stays within `work_mem`. Each page commits its graph
/// mutations before deleting its intent rows, so the deletion is retryable and
/// the cleanup transaction can never grow with the total intent count.
async fn flush_hnsw_intent_range<B: KvClient>(
  engine: &EngineCtx<B>,
  pager: IntentPager,
) -> PgResult<()> {
  let IntentPager {
    begin,
    end,
    usage,
    budget,
    initial_row_byte,
    cleanup_failure_fatal,
  } = pager;
  let work_mem = engine.runtime.work_mem.max(1);
  let mut row_byte = initial_row_byte.map(|width| width.max(1));
  let mut cursor = begin;
  loop {
    let page_row = row_byte.map_or(1, |width| hnsw_intent_page_row(work_mem, width));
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
    let observed = pair_li
      .iter()
      .map(|(key, raw)| {
        key
          .len()
          .saturating_add(raw.len())
          .saturating_add(super::HNSW_INTENT_ROW_OVERHEAD)
      })
      .max()
      .unwrap_or(1)
      .max(1);
    row_byte = Some(row_byte.map_or(observed, |width| width.max(observed)));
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
      if cleanup_failure_fatal {
        rollback_aux(&mut txn).await;
        return Err(err);
      }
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

/// Replays every pending HNSW intent of one database.
///
/// Called after the database directory and its indexes are resident. Intents
/// whose index no longer exists are dropped, and a decoded batch is applied in
/// key order so a tombstone and its replacement keep their statement order.
/// The shared page loop keeps memory and each auxiliary transaction bounded.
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
  let commit_ts = engine
    .kv_backend()
    .tso()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  flush_hnsw_intent_range(
    engine,
    IntentPager {
      begin,
      end,
      usage: HnswUsageCtx {
        org_id,
        db_id,
        owner: None,
        commit_ts,
      },
      budget,
      initial_row_byte: None,
      cleanup_failure_fatal: true,
    },
  )
  .await
}
