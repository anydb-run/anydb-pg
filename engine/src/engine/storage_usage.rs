//! Database-level in-memory storage usage reporting without `b'u'` owner keys.

use std::{collections::BTreeMap, mem::take, time::Instant};

use anydb_base::{DatabaseId, KeyRange, OrgId, TimeoutBudget, next_key, tso_physical_ms};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_index::index_prefix;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_store::{
  TableStore, UsageDelta, UsageHolder, UsageObject, row_prefix, sidecar_object_byte,
};
use anydb_usage::{StorageBatch, StorageObject, StorageTransition, StorageTxn, UsageOwner};
use hio::chan::{MAsyncRx, MAsyncTx, TrySendErr, mpmc};
use hipstr::LocalHipStr;

use super::*;
use crate::sql::exec_bridge::handle_col;

/// One committed batch of exact storage transitions sent to the Infra core.
pub(crate) type StorageTransitionBatch = Vec<StorageTransition>;
/// Worker endpoint of the storage transition ring.
pub(crate) type StorageTransitionTx = MAsyncTx<mpmc::Ring<StorageTransitionBatch>>;
/// Infra endpoint of the storage transition ring.
pub(crate) type StorageTransitionRx = MAsyncRx<mpmc::Ring<StorageTransitionBatch>>;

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

/// Physical Tier-2 sidecar family reconciled under one index prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SidecarKind {
  /// HNSW graph, mapping, queue and metadata rows.
  Hnsw,
}

/// Inputs of one physical sidecar key-space reconciliation.
pub(crate) struct SidecarReconcileReq<'a> {
  /// Sidecar family encoded under `prefix`.
  pub kind: SidecarKind,
  /// Physical index prefix owning the sidecar rows.
  pub prefix: &'a [u8],
  /// Organization scope of the index.
  pub org_id: OrgId,
  /// Database scope of the index.
  pub db_id: DatabaseId,
  /// Snapshot timestamp captured before the sidecar writes started.
  pub before_ts: u64,
  /// Transaction timestamp attributed to emitted transitions.
  pub commit_ts: u64,
  /// Statement deadline inherited by the snapshot scans.
  pub budget: TimeoutBudget,
}

/// Whether `key` is one encoded sidecar row under `prefix`.
pub(super) fn is_sidecar_key(_kind: SidecarKind, prefix: &[u8], key: &[u8]) -> bool {
  key.starts_with(prefix)
}

/// Drains committed batches from one ring into the storage batch.
pub(crate) fn drain_storage_rx(rx: &mut StorageTransitionRx, batch: &mut StorageBatch) {
  while let Ok(transition_li) = rx.try_recv() {
    let mut txn = StorageTxn::default();
    let mut accepted = true;
    for &transition in &transition_li {
      if txn.record(transition).is_err() {
        accepted = false;
        break;
      }
    }
    if accepted && txn.commit(batch).is_ok() {
      continue;
    }
    log::warn!("anydb: storage transition batch rejected");
  }
}

/// Converts one committed store delta into database-level storage transitions.
pub(crate) fn transition_li(
  base: UsageOwner,
  usage: &UsageDelta,
  commit_ts: u64,
) -> Vec<StorageTransition> {
  let at_ms = tso_physical_ms(commit_ts);
  let db_owner = UsageOwner {
    user_id: None,
    ..base
  };
  usage
    .object_li
    .iter()
    .filter_map(|object| {
      let before = object.before.map(|holder| StorageObject {
        owner: db_owner,
        byte: holder.byte,
      });
      let after = object.after.map(|holder| StorageObject {
        owner: db_owner,
        byte: holder.byte,
      });
      (before != after).then_some(StorageTransition {
        at_ms,
        before,
        after,
      })
    })
    .collect()
}

impl<B: KvClient> EngineCtx<B> {
  /// Emits one database-level delta for the encoded entry bytes of a B-tree
  /// index after its build or drop has committed, without reading or writing
  /// any per-row `b'u'` owner keys.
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
    let (begin, end) = KeyRange::prefix_range(&prefix).to_kv_bounds();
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
      let keyspace_id = self.kv_backend().keyspace().id();
      let full_page = page.len() == 1_024;
      let last = page.last().map(|(key, _)| key.clone());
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
      if !full_page {
        break;
      }
      let Some(last) = last else {
        break;
      };
      let next = next_key(&last);
      if (!end.is_empty() && next >= end) || next <= cursor {
        break;
      }
      cursor = next;
    }
    if total_index_byte == 0 {
      return Ok(());
    }
    let holder = UsageHolder {
      owner: None,
      byte: total_index_byte,
    };
    let object = if adding {
      UsageObject {
        key: Vec::new(),
        before: None,
        after: Some(holder),
      }
    } else {
      UsageObject {
        key: Vec::new(),
        before: Some(holder),
        after: None,
      }
    };
    self.record_txn_usage(
      &UsageDelta {
        object_li: vec![object],
      },
      auth,
      commit_ts,
    );
    Ok(())
  }

  /// Registers every GIN sidecar prefix of a logical table on a SQL transaction.
  pub(crate) fn track_gin_sidecars(&self, txn: &mut anydb_store::SqlTxn<B>, table_id: u64) {
    for prefix in self.tier2.gin_prefix_li_for_table(table_id) {
      txn.track_sidecar_prefix(&prefix);
    }
  }

  /// Diffs the physical sidecar key space under `prefix` between `before_ts`
  /// and the current snapshot, emitting database-level in-memory deltas with
  /// zero `b'u'` owner or marker writes.
  pub(crate) async fn reconcile_sidecar_usage(&self, req: SidecarReconcileReq<'_>) -> Result<()> {
    let SidecarReconcileReq {
      kind,
      prefix,
      org_id,
      db_id,
      before_ts,
      commit_ts,
      budget,
    } = req;
    if prefix.is_empty() {
      return Ok(());
    }
    let _guard = self.runtime.sidecar_lock.lock().await;
    let after_ts = self.kv_backend().tso().await?;
    let mut before_map: BTreeMap<Vec<u8>, u64> = self
      .scan_sidecar_li(kind, prefix, before_ts, budget)
      .await?
      .into_iter()
      .collect();
    let actual_li = self.scan_sidecar_li(kind, prefix, after_ts, budget).await?;
    let mut object_li = Vec::new();
    for (key, byte) in actual_li {
      let before = before_map.remove(&key).map(|byte| UsageHolder {
        owner: None,
        byte,
      });
      let after = Some(UsageHolder { owner: None, byte });
      if before == after {
        continue;
      }
      object_li.push(UsageObject { key, before, after });
    }
    for (key, byte) in before_map {
      object_li.push(UsageObject {
        key,
        before: Some(UsageHolder { owner: None, byte }),
        after: None,
      });
    }
    if !object_li.is_empty() {
      self.record_sidecar_usage(org_id, db_id, &UsageDelta { object_li }, commit_ts);
    }
    Ok(())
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
    let base = UsageOwner {
      org_id: auth.org_id,
      engine: EngineKind::Pg,
      db_id: auth.db_id,
      user_id: None,
    };
    self.record_storage_deduction(base, tso_physical_ms(commit_ts), total_byte);
    Ok(())
  }

  /// Queues one sidecar usage delta under the transaction organization scope.
  pub(crate) fn record_sidecar_usage(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    usage: &UsageDelta,
    commit_ts: u64,
  ) {
    if self.has_usage_output() {
      self.record_local_storage_usage(org_id, db_id, usage, tso_physical_ms(commit_ts));
      return;
    }
    let base = UsageOwner {
      org_id,
      engine: EngineKind::Pg,
      db_id,
      user_id: None,
    };
    self.submit_storage_transition_li(transition_li(base, usage, commit_ts));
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
    let base = UsageOwner {
      org_id: auth.org_id,
      engine: EngineKind::Pg,
      db_id: auth.db_id,
      user_id: None,
    };
    self.record_storage_deduction(base, tso_physical_ms(commit_ts), total_byte);
    Ok(())
  }

  /// Installs the worker endpoint of the storage transition ring.
  pub(crate) fn set_storage_transition_tx(&self, tx: StorageTransitionTx) {
    *self.runtime.storage_tx.borrow_mut() = Some(tx);
    self.flush_storage_transition_pending();
  }

  /// Queues one committed transaction's database-level transitions.
  pub(crate) fn record_txn_usage(
    &self,
    usage: &UsageDelta,
    auth: &SessionIdentity,
    commit_ts: u64,
  ) {
    if self.has_usage_output() {
      self.record_local_storage_usage(
        auth.org_id,
        auth.db_id,
        usage,
        tso_physical_ms(commit_ts),
      );
      return;
    }
    let base = UsageOwner {
      org_id: auth.org_id,
      engine: EngineKind::Pg,
      db_id: auth.db_id,
      user_id: None,
    };
    self.submit_storage_transition_li(transition_li(base, usage, commit_ts));
  }

  /// Queues an already built batch of storage transitions.
  pub(crate) fn submit_storage_transition_li(&self, transition_li: Vec<StorageTransition>) {
    if transition_li.is_empty() {
      return;
    }
    self
      .runtime
      .storage_pending
      .borrow_mut()
      .extend(transition_li);
    self.flush_storage_transition_pending();
  }

  /// Retries queued transitions without blocking the committing session.
  pub(crate) fn flush_storage_transition_pending(&self) {
    let tx = self.runtime.storage_tx.borrow().clone();
    let Some(tx) = tx else {
      return;
    };
    let batch = {
      let mut pending = self.runtime.storage_pending.borrow_mut();
      if pending.is_empty() {
        return;
      }
      take(&mut *pending)
    };
    if let Err(err) = tx.try_send(batch) {
      let rejected = match err {
        TrySendErr::Full(batch) | TrySendErr::Closed(batch) => batch,
      };
      let mut pending = self.runtime.storage_pending.borrow_mut();
      pending.splice(0..0, rejected);
    }
  }

  /// Drains queued transitions for a direct engine test without a ring.
  pub fn take_storage_transition_pending(&self) -> Vec<StorageTransition> {
    take(&mut *self.runtime.storage_pending.borrow_mut())
  }

  /// Returns `commit_ts - 1` when non-zero, or the latest TSO otherwise.
  async fn snapshot_ts_before(&self, commit_ts: u64) -> Result<u64> {
    if commit_ts > 0 {
      Ok(commit_ts.saturating_sub(1))
    } else {
      Ok(self.kv_backend().tso().await?)
    }
  }

  /// Emits one database-level deduction via the active usage output.
  fn record_storage_deduction(&self, base: UsageOwner, at_ms: u64, byte: u64) {
    if self.has_usage_output() {
      self
        .runtime
        .local_usage
        .borrow_mut()
        .record_storage_delta(base, at_ms, -i128::from(byte));
      if self.runtime.local_usage.borrow().should_flush() {
        self.flush_local_usage();
      }
      return;
    }
    self.submit_storage_transition_li(vec![StorageTransition {
      at_ms,
      before: Some(StorageObject { owner: base, byte }),
      after: None,
    }]);
  }

  /// Scans every live sidecar row under one index prefix.
  async fn scan_sidecar_li(
    &self,
    kind: SidecarKind,
    prefix: &[u8],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, u64)>> {
    let (begin, end) = KeyRange::prefix_range(prefix).to_kv_bounds();
    let mut cursor = begin;
    let mut out = Vec::new();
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
      let full_page = page.len() == 1_024;
      let last = page.last().map(|(key, _)| key.clone());
      for (key, value) in page {
        if !is_sidecar_key(kind, prefix, &key) {
          continue;
        }
        let byte = sidecar_object_byte(&key, &value);
        out.push((key, byte));
      }
      if !full_page {
        break;
      }
      let Some(last) = last else {
        break;
      };
      let next = next_key(&last);
      if (!end.is_empty() && next >= end) || next <= cursor {
        break;
      }
      cursor = next;
    }
    Ok(out)
  }

  /// Sums encoded bytes under one physical prefix at `ts`.
  async fn scan_prefix_byte_total(
    &self,
    prefix: &[u8],
    ts: u64,
    include_key: bool,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let (begin, end) = KeyRange::prefix_range(prefix).to_kv_bounds();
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
      let full_page = page.len() == 1_024;
      let last = page.last().map(|(key, _)| key.clone());
      for (key, value) in page {
        let entry_byte = if include_key {
          sidecar_object_byte(&key, &value)
        } else {
          u64::try_from(value.len()).unwrap_or(u64::MAX)
        };
        total = total.saturating_add(entry_byte);
      }
      if !full_page {
        break;
      }
      let Some(last) = last else {
        break;
      };
      let next = next_key(&last);
      if (!end.is_empty() && next >= end) || next <= cursor {
        break;
      }
      cursor = next;
    }
    Ok(total)
  }
}
