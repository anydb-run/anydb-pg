//! Pending HNSW sync-marker flush and recovery scan.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::{IndexKind, hnsw_intent_db_prefix};
use anydb_kv_spi::KvStore;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_store::SqlTxn;
use ihash::HashSet;
use ordkey::{next_key, prefix_end};

use super::{
  super::clear_hnsw_intent_li,
  HnswBuffer, HnswPending, HnswUsageCtx,
  apply::{flush_hnsw, index_registered},
  encode::{decode_marker_key, decode_marker_version},
};
use crate::engine::EngineCtx;

/// Applies every pending HNSW sync marker of one database.
///
/// COPY batches stage their marker rows into the SQL transaction as they run,
/// so the graph is synchronized from the current main rows after commit. The
/// scan is paged by a `work_mem`-derived row budget. A failed marker sync keeps
/// its marker for recovery and does not turn an already durable commit into a
/// client-visible failure.
pub(super) async fn flush_hnsw_intent_ts<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  usage: HnswUsageCtx,
  intent_byte: usize,
  expected_version: u64,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let begin = hnsw_intent_db_prefix(usage.org_id.get(), usage.db_id.get());
  let Some(end) = prefix_end(&begin) else {
    return Ok(());
  };
  let work_mem = engine.runtime.work_mem.max(1);
  let row_byte = intent_byte.max(1);
  if row_byte > work_mem {
    log::warn!("hnsw marker row wider than work_mem {work_mem}: {row_byte} bytes");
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
      expected_version: Some(expected_version),
    },
  )
  .await
}

/// Hard per-page row ceiling of the marker scan.
const HNSW_INTENT_PAGE_MAX: usize = 1_024;

/// Computes the marker scan page row limit from `work_mem` and one row width.
fn hnsw_intent_page_row(work_mem: usize, row_byte: usize) -> u32 {
  (work_mem / row_byte).clamp(1, HNSW_INTENT_PAGE_MAX) as u32
}

/// Rolls back a scan-only auxiliary transaction without hiding the real error.
async fn rollback_aux<B: KvStore + Clone + 'static>(txn: &mut SqlTxn<B>) {
  if let Err(err) = txn.rollback().await {
    log::warn!("hnsw marker auxiliary rollback failed: {err}");
  }
}

/// One marker prefix range to drain plus its page-budget parameters.
struct IntentPager {
  begin: Vec<u8>,
  end: Vec<u8>,
  usage: HnswUsageCtx,
  budget: TimeoutBudget,
  /// Measured row width from staging, or `None` to measure the first page.
  initial_row_byte: Option<usize>,
  /// Whether an orphan-marker cleanup failure aborts instead of logging.
  cleanup_failure_fatal: bool,
  /// Only markers written by this transaction version are own mutations.
  expected_version: Option<u64>,
}

/// Scans one marker key prefix in bounded pages and synchronizes each marker
/// from the current main row.
///
/// Every marker is validated and retired inside its graph write transaction,
/// so the scan never deletes a live marker outside the graph. A marker whose
/// index generation is no longer resident is dropped as an orphan.
async fn flush_hnsw_intent_range<B: KvStore + Clone + 'static>(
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
    expected_version,
  } = pager;
  let work_mem = engine.runtime.work_mem.max(1);
  let mut row_byte = initial_row_byte.map(|width| width.max(1));
  let mut cursor = begin.clone();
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
    let mut orphan_key_li = Vec::new();
    let mut unresolved_li = Vec::new();
    for (key, raw) in pair_li {
      let marker = match decode_marker_key(&begin, &key) {
        Ok(marker) => marker,
        Err(err) => {
          rollback_aux(&mut txn).await;
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("invalid hnsw marker key: {err}"),
          ));
        }
      };
      let version = match decode_marker_version(&raw) {
        Ok(version) => version,
        Err(err) => {
          rollback_aux(&mut txn).await;
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("invalid hnsw marker: {err}"),
          ));
        }
      };
      if expected_version.is_some_and(|expected| expected != version) {
        // A marker owned by another transaction is never touched by this
        // flush. Treating it as an orphan would destroy another node's
        // pending synchronizations from a lagging local directory cache.
        continue;
      }
      if index_registered(engine, marker.key) {
        buffer.push(HnswPending {
          key: marker.key,
          handle: marker.handle,
        });
      } else if cleanup_failure_fatal {
        // Never treat a lagging local directory as proof of deletion; verify
        // against the authoritative TiKV catalog before clearing any marker.
        unresolved_li.push((key, marker));
      } else {
        // The full database directory is not authoritative during an early
        // flush; keep the marker for authoritative recovery instead of
        // deleting a possibly live index synchronization.
        log::debug!(
          "keeping unregistered hnsw marker for table {} index {}",
          marker.key.0,
          marker.key.1
        );
      }
    }
    rollback_aux(&mut txn).await;
    if !unresolved_li.is_empty() {
      let auth_table_li = engine
        .catalog
        .kv
        .list_table_li(usage.org_id, usage.db_id, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let mut auth_live: HashSet<(u64, u64)> = HashSet::default();
      for table in &auth_table_li {
        for index in &table.index_li {
          if matches!(index.kind, IndexKind::Hnsw { .. }) {
            auth_live.insert((table.table_id.get(), index.index_id.get()));
          }
        }
      }
      let mut live_deferred_li = Vec::new();
      for (key, marker) in unresolved_li {
        if auth_live.contains(&marker.key) {
          live_deferred_li.push(marker);
        } else {
          orphan_key_li.push(key);
        }
      }
      if !live_deferred_li.is_empty() {
        match engine
          .refresh_db_snapshot_without_hnsw_replay(usage.org_id, usage.db_id, budget)
          .await
        {
          Ok(_) => {
            for marker in live_deferred_li {
              if index_registered(engine, marker.key) {
                buffer.push(HnswPending {
                  key: marker.key,
                  handle: marker.handle,
                });
              } else {
                log::debug!(
                  "keeping live hnsw marker pending index registration for table {} index {}",
                  marker.key.0,
                  marker.key.1
                );
              }
            }
          }
          Err(err) => {
            log::warn!(
              "keeping live hnsw markers after catalog refresh failed: {}",
              err
            );
          }
        }
      }
    }
    let buffer = Rc::new(RefCell::new(buffer));
    flush_hnsw(engine, &buffer, usage, None, budget).await?;
    if let Err(err) = clear_hnsw_intent_li(engine, &orphan_key_li, budget).await {
      if cleanup_failure_fatal {
        return Err(err);
      }
      log::warn!(
        "hnsw orphan marker cleanup failed, recovery will retry it: {}",
        err.message
      );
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

/// Replays every pending HNSW sync marker of one database.
///
/// Called after the database directory and its indexes are resident. Each
/// marker is synchronized from the current main row and atomically retired in
/// its graph write transaction, and a marker of a dropped index generation is
/// removed without touching any graph.
pub(crate) async fn replay_hnsw_intent_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let begin = hnsw_intent_db_prefix(org_id.get(), db_id.get());
  let Some(end) = prefix_end(&begin) else {
    return Ok(());
  };
  flush_hnsw_intent_range(
    engine,
    IntentPager {
      begin,
      end,
      usage: HnswUsageCtx { org_id, db_id },
      budget,
      initial_row_byte: None,
      cleanup_failure_fatal: true,
      expected_version: None,
    },
  )
  .await
}
