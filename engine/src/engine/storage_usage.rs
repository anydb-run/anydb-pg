//! Database-level scalar storage usage reporting for DDL and sidecar bytes.

use std::time::Instant;

use anydb_base::{
  DatabaseId, KeyRange, OrgId, RawUsageDelta, TimeoutBudget, UserId, tso_physical_ms,
};
use anydb_catalog::{IndexMeta, TableMeta, tso_to_hlc_u64};
use anydb_ddl::{GcQueue, GcRange, GcTask};
use anydb_index::index_prefix;
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvStore};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{EngineId, KeyspaceSlot};
use anydb_store::{row_prefix, sidecar_object_byte};
use anydb_usage::HOUR_MS;

use super::*;

/// Maximum synchronous DDL pages spent accounting one drop or truncate.
const SYNC_USAGE_PAGE_LIMIT: u32 = 16;
/// Fixed rows read by one synchronous usage-accounting page.
const SYNC_USAGE_PAGE_SIZE: u32 = 1_024;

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

/// Inputs of one durable paged usage-accounting task.
struct UsageTaskReq<'a> {
  /// Physical table whose range is being accounted.
  phys_table_id: i64,
  /// Authenticated session that committed the DDL.
  auth: &'a SessionIdentity,
  /// Commit timestamp of the accounting DDL.
  commit_ts: u64,
  /// Whether the bytes are added or removed.
  adding: bool,
  /// Ranges left after the synchronous page cap.
  range_li: Vec<GcRange>,
  /// Statement deadline inherited by the accounting task.
  budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Records the encoded entry bytes newly written by an online index backfill.
  pub(crate) fn record_index_backfill_storage_usage(
    &self,
    auth: &SessionIdentity,
    commit_ts: u64,
    byte_cnt: u64,
  ) {
    if byte_cnt == 0 {
      return;
    }
    let signed = i64::try_from(byte_cnt).unwrap_or(i64::MAX);
    let delta = RawUsageDelta::new(0, 0, signed);
    self.record_local_usage_delta(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      UserId::new(0),
      tso_physical_ms(commit_ts) / HOUR_MS,
      delta,
    );
  }

  /// Records online index backfill bytes for integration tests.
  #[doc(hidden)]
  pub fn record_index_backfill_usage_for_test(
    &self,
    auth: &SessionIdentity,
    commit_ts: u64,
    byte_cnt: u64,
  ) {
    self.record_index_backfill_storage_usage(auth, commit_ts, byte_cnt);
  }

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
    let prefix = index_prefix(meta.phys_table_id, index.index_id)
      .map_err(|err| Error::Config(Box::new(err.to_string())))?;
    let (begin, end) = KeyRange::prefix_range(&prefix).to_kv_bounds();
    let ts = self.snapshot_ts_before(commit_ts).await?;
    let mut page_left = SYNC_USAGE_PAGE_LIMIT;
    let (total_byte, remaining) = self
      .scan_range_byte_total(begin, end, ts, budget, &mut page_left)
      .await?;
    if total_byte > 0 {
      let signed = i64::try_from(total_byte).unwrap_or(i64::MAX);
      let delta = RawUsageDelta::new(0, 0, if adding { signed } else { -signed });
      self.record_local_usage_delta(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        UserId::new(0),
        tso_physical_ms(commit_ts) / HOUR_MS,
        delta,
      );
    }
    if let Some(range) = remaining {
      self
        .queue_usage_task(UsageTaskReq {
          phys_table_id: meta.phys_table_id,
          auth,
          commit_ts,
          adding,
          range_li: vec![range],
          budget,
        })
        .await?;
    }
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
    phys_table_id: i64,
    prefix: &[u8],
    auth: &SessionIdentity,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if prefix.is_empty() {
      return Ok(());
    }
    let ts = self.snapshot_ts_before(commit_ts).await?;
    let (begin, end) = KeyRange::prefix_range(prefix).to_kv_bounds();
    let mut page_left = SYNC_USAGE_PAGE_LIMIT;
    let (total_byte, remaining) = self
      .scan_range_byte_total(begin, end, ts, budget, &mut page_left)
      .await?;
    if total_byte > 0 {
      self.record_storage_deduction(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        commit_ts,
        total_byte,
      );
    }
    if let Some(range) = remaining {
      self
        .queue_usage_task(UsageTaskReq {
          phys_table_id,
          auth,
          commit_ts,
          adding: false,
          range_li: vec![range],
          budget,
        })
        .await?;
    }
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
      UserId::new(0),
      tso_physical_ms(commit_ts) / HOUR_MS,
      *usage,
    );
  }

  /// Emits a database-level deduction for one table scope by summing main row
  /// and every index prefix's key+value bytes before `commit_ts`.
  pub(crate) async fn delete_table_storage_usage(
    &self,
    meta: &TableMeta,
    auth: &SessionIdentity,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let ts = self.snapshot_ts_before(commit_ts).await?;
    let mut page_left = SYNC_USAGE_PAGE_LIMIT;
    let mut total_byte = 0_u64;
    let mut remaining = Vec::new();
    let row_pfx = row_prefix(meta.phys_table_id);
    let (begin, end) = KeyRange::prefix_range(&row_pfx).to_kv_bounds();
    let (row_byte, row_remaining) = self
      .scan_range_byte_total(begin, end, ts, budget, &mut page_left)
      .await?;
    total_byte = total_byte.saturating_add(row_byte);
    if let Some(range) = row_remaining {
      remaining.push(range);
    }
    for index in &meta.index_li {
      let prefix = index_prefix(meta.phys_table_id, index.index_id)
        .map_err(|err| Error::Config(Box::new(err.to_string())))?;
      let (begin, end) = KeyRange::prefix_range(&prefix).to_kv_bounds();
      let (index_byte, index_remaining) = self
        .scan_range_byte_total(begin, end, ts, budget, &mut page_left)
        .await?;
      total_byte = total_byte.saturating_add(index_byte);
      if let Some(range) = index_remaining {
        remaining.push(range);
      }
    }
    if total_byte > 0 {
      self.record_storage_deduction(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        commit_ts,
        total_byte,
      );
    }
    if !remaining.is_empty() {
      self
        .queue_usage_task(UsageTaskReq {
          phys_table_id: meta.phys_table_id,
          auth,
          commit_ts,
          adding: false,
          range_li: remaining,
          budget,
        })
        .await?;
    }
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
    let user = UserId::new(auth.principal_id.get());
    self.record_local_usage_delta(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      user,
      tso_physical_ms(commit_ts) / HOUR_MS,
      *usage,
    );
  }

  /// Returns `commit_ts - 1` when non-zero, or the latest TSO otherwise.
  async fn snapshot_ts_before(&self, commit_ts: u64) -> Result<u64> {
    if commit_ts > 0 {
      Ok(commit_ts.saturating_sub(1))
    } else {
      Ok(self.store.tso.tso().await?)
    }
  }

  /// Emits one database-level storage deduction into the local raw map.
  fn record_storage_deduction(&self, org_id: OrgId, db_id: DatabaseId, commit_ts: u64, byte: u64) {
    let signed = i64::try_from(byte).unwrap_or(i64::MAX);
    self.record_local_usage_delta(
      org_id,
      db_id,
      UserId::new(0),
      tso_physical_ms(commit_ts) / HOUR_MS,
      RawUsageDelta::new(0, 0, -signed),
    );
  }

  /// Sums encoded key+value bytes in one range until the page budget ends.
  ///
  /// Returns the remaining half-open range when the scan stopped early so the
  /// caller can hand it to a durable asynchronous accounting task.
  async fn scan_range_byte_total(
    &self,
    begin: Vec<u8>,
    end: Vec<u8>,
    ts: u64,
    budget: TimeoutBudget,
    page_left: &mut u32,
  ) -> Result<(u64, Option<GcRange>)> {
    let range = KeyRange::new(&begin, &end);
    let mut cursor = begin;
    let mut total = 0_u64;
    loop {
      if *page_left == 0 || budget.expired_kind(Instant::now()).is_some() {
        return Ok((total, Some((cursor, end))));
      }
      *page_left = page_left.saturating_sub(1);
      let deadline = budget.effective_deadline_ms(Instant::now())?;
      let page = self
        .kv_backend()
        .scan(
          &SpiKeyRange::forward(cursor.clone(), end.clone(), SYNC_USAGE_PAGE_SIZE as usize),
          Some(tso_to_hlc_u64(ts)),
          deadline,
        )
        .await?;
      let Some(last) = page.last() else {
        return Ok((total, None));
      };
      let last_key = last.key.clone();
      for pair in page {
        total = total.saturating_add(sidecar_object_byte(&pair.key, &pair.val));
      }
      let Some(next) = range.next_page_cursor(&cursor, &last_key) else {
        return Ok((total, None));
      };
      cursor = next;
    }
  }

  /// Queues one durable paged accounting task for ranges left by the sync cap.
  async fn queue_usage_task(&self, req: UsageTaskReq<'_>) -> Result<()> {
    let UsageTaskReq {
      phys_table_id,
      auth,
      commit_ts,
      adding,
      range_li,
      budget,
    } = req;
    if range_li.is_empty() {
      return Ok(());
    }
    let task_id = self.store.tso.tso().await?;
    let at_hour = tso_physical_ms(commit_ts) / HOUR_MS;
    let mut task = GcTask::usage(anydb_ddl::GcTaskCtx {
      task_id,
      org_id: auth.tenant_id.get(),
      drop_start_ts: commit_ts,
      phys_table_id,
      db_id: auth.db_id.get(),
      at_hour,
      adding,
      range_li,
    });
    // Accounting scans the pre-drop snapshot and never destroys data, so it
    // can run before the table's real GC task becomes safe-point eligible.
    task.drop_ts = 1;
    task.stamp_keyspace(&self.store.keyspace, KeyspaceSlot::Engine(EngineId::PG));
    let backend = self.kv_backend();
    GcQueue::new()
      .persist(&self.store.keyspace, &backend, &task, budget)
      .await?;
    Ok(())
  }
}
