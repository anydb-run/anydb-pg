//! Database-level scalar storage usage reporting for DDL and sidecar bytes.

use std::time::Instant;

use anydb_base::{
  DatabaseId, KeyRange, OrgId, RawUsageDelta, TimeoutBudget, tso_physical_ms,
};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_index::index_prefix;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_store::{TableStore, row_prefix, sidecar_object_byte};
use anydb_usage::HOUR_MS;
use hipstr::LocalHipStr;

use super::*;
use crate::sql::exec_bridge::handle_col;

/// One existing-row index byte adjustment after index build or drop.
pub(crate) struct IndexUsageSyncReq<'a> {
  /// Table descriptor whose rows are scanned for index entry widths.
  pub meta: &'a TableMeta,
  /// Index descriptor being added or removed.
  pub index: &'a IndexMeta,
  /// Authenticated session that committed the index DDL.
  pub auth: &'a SessionIdentity,
  /// Commit timestamp of the index build or drop.
  pub commit_ts: u64,
  /// Statement deadline inherited by the scan.
  pub budget: TimeoutBudget,
  /// Whether the index entry bytes are being added or removed.
  pub adding: bool,
}

impl<B: KvClient> EngineCtx<B> {
  /// Emits one database-level storage delta for the encoded entry bytes of a
  /// B-tree index after its build or drop has committed.
  pub(crate) async fn adjust_table_index_storage_usage(
    &self,
    req: IndexUsageSyncReq<'_>,
  ) -> Result<()> {
    let IndexUsageSyncReq {
      meta,
      index,
      auth,
      commit_ts,
      budget,
      adding,
    } = req;
    if !index.is_btree() {
      return Ok(());
    }
    let store = TableStore::new(meta.clone(), handle_col(meta))?;
    let projection = store.full_projection();
    let prefix = store.row_prefix();
    let range = KeyRange::prefix_range(&prefix);
    let (begin, end) = range.to_kv_bounds();
    let ts = self.snapshot_ts_before(commit_ts).await?;
    let mut cursor = begin;
    let mut total_index_byte = 0_u64;
    loop {
      let page = self
        .kv_backend()
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: 1_024,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: LocalHipStr::from("internal_usage"),
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let last_key = last_key.clone();
      let keyspace_id = self.kv_backend().keyspace().id();
      for (row_key, raw) in page {
        let handle = store.decode_row_handle(&row_key)?;
        let value_li = store.decode(
          &raw,
          &projection,
          anydb_store::RowKeyAad::new(keyspace_id, &row_key),
        )?;
        if let Some(entry_bytes) = store.index_entry_byte_size(index, &handle, &value_li)? {
          total_index_byte = total_index_byte.saturating_add(entry_bytes);
        }
      }
      let Some(next) = range.next_page_cursor(&cursor, &last_key) else {
        break;
      };
      cursor = next;
    }
    if total_index_byte == 0 {
      return Ok(());
    }
    let signed = i64::try_from(total_index_byte).unwrap_or(i64::MAX);
    let delta = RawUsageDelta::new(0, 0, if adding { signed } else { -signed });
    self.record_txn_usage(&delta, auth, commit_ts);
    Ok(())
  }

  /// Registers every GIN sidecar prefix of a logical table on a SQL transaction.
  pub(crate) fn track_gin_sidecars(&self, txn: &mut anydb_store::SqlTxn<B>, table_id: u64) {
    for prefix in self.tier2.gin_prefix_li_for_table(table_id) {
      txn.track_sidecar_prefix(&prefix);
    }
  }

  /// Emits a database-level deduction covering every physical sidecar row
  /// under `prefix` immediately before `commit_ts`.
  pub(crate) async fn delete_sidecar_storage_usage(
    &self,
    prefix: &[u8],
    auth: &SessionIdentity,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if prefix.is_empty() {
      return Ok(());
    }
    let ts = self.snapshot_ts_before(commit_ts).await?;
    let total_byte = self.scan_prefix_byte_total(prefix, ts, true, budget).await?;
    if total_byte == 0 {
      return Ok(());
    }
    self.record_storage_deduction(auth.org_id, auth.db_id, commit_ts, total_byte);
    Ok(())
  }

  /// Records one sidecar usage delta under the transaction organization scope.
  pub(crate) fn record_sidecar_usage(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    usage: &RawUsageDelta,
    commit_ts: u64,
  ) {
    self.record_local_usage_delta(
      org_id,
      db_id,
      tso_physical_ms(commit_ts) / HOUR_MS,
      *usage,
    );
  }

  /// Emits a database-level deduction for one table scope by summing main row
  /// value bytes and every index prefix's key+value bytes before `commit_ts`.
  pub(crate) async fn delete_table_storage_usage(
    &self,
    meta: &TableMeta,
    auth: &SessionIdentity,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let ts = self.snapshot_ts_before(commit_ts).await?;
    let row_pfx = row_prefix(meta.phys_table_id, meta.scope_id);
    let mut total_byte = self
      .scan_prefix_byte_total(&row_pfx, ts, false, budget)
      .await?;
    for index in &meta.index_li {
      let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id)
        .map_err(|err| Error::Config(Box::new(err.to_string())))?;
      let index_byte = self
        .scan_prefix_byte_total(&prefix, ts, true, budget)
        .await?;
      total_byte = total_byte.saturating_add(index_byte);
    }
    if total_byte == 0 {
      return Ok(());
    }
    self.record_storage_deduction(auth.org_id, auth.db_id, commit_ts, total_byte);
    Ok(())
  }

  /// Records one committed transaction's database-level raw deltas.
  pub(crate) fn record_txn_usage(
    &self,
    usage: &RawUsageDelta,
    auth: &SessionIdentity,
    commit_ts: u64,
  ) {
    if usage.is_zero() {
      return;
    }
    self.record_local_usage_delta(
      auth.org_id,
      auth.db_id,
      tso_physical_ms(commit_ts) / HOUR_MS,
      *usage,
    );
  }

  /// Returns `commit_ts - 1` when non-zero, or the latest TSO otherwise.
  async fn snapshot_ts_before(&self, commit_ts: u64) -> Result<u64> {
    if commit_ts > 0 {
      Ok(commit_ts.saturating_sub(1))
    } else {
      Ok(self.kv_backend().tso().await?)
    }
  }

  /// Emits one database-level storage deduction into the local raw map.
  fn record_storage_deduction(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    commit_ts: u64,
    byte: u64,
  ) {
    let signed = i64::try_from(byte).unwrap_or(i64::MAX);
    self.record_local_usage_delta(
      org_id,
      db_id,
      tso_physical_ms(commit_ts) / HOUR_MS,
      RawUsageDelta::new(0, 0, -signed),
    );
  }

  /// Sums encoded bytes under one physical prefix at `ts`.
  async fn scan_prefix_byte_total(
    &self,
    prefix: &[u8],
    ts: u64,
    include_key: bool,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let range = KeyRange::prefix_range(prefix);
    let (begin, end) = range.to_kv_bounds();
    let mut cursor = begin;
    let mut total = 0_u64;
    loop {
      let page = self
        .kv_backend()
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: 1_024,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: LocalHipStr::from("internal_usage"),
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let last_key = last_key.clone();
      for (key, value) in page {
        let entry_byte = if include_key {
          sidecar_object_byte(&key, &value)
        } else {
          u64::try_from(value.len()).unwrap_or(u64::MAX)
        };
        total = total.saturating_add(entry_byte);
      }
      let Some(next) = range.next_page_cursor(&cursor, &last_key) else {
        break;
      };
      cursor = next;
    }
    Ok(total)
  }
}
