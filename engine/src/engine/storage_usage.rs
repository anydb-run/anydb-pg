//! Exact per-object storage ownership reporting and durable owner cleanup.

use std::{collections::BTreeMap, mem::take, time::Instant};

use anydb_base::{DatabaseId, KeyRange, OrgId, TimeoutBudget, UserId, next_key, tso_physical_ms};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_index::index_prefix;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_store::{
  TableStore, USAGE_OWNER_PREFIX, USAGE_SIDECAR_MARKER_VALUE, UsageDelta, UsageHolder, UsageObject,
  decode_usage_owner, encode_usage_owner, is_gin_sidecar_key, is_hnsw_sidecar_key, row_prefix,
  sidecar_object_byte, usage_owner_key, usage_owner_prefix, usage_sidecar_marker_key,
};
use anydb_usage::{
  HOUR_MS, StorageBatch, StorageGapKind, StorageObject, StorageTransition, StorageTxn, UsageOwner,
};
use hio::chan::{MAsyncRx, MAsyncTx, TrySendErr, mpmc};
use hipstr::LocalHipStr;

use super::*;
use crate::sql::exec_bridge::handle_col;

/// One committed batch of exact object transitions sent to the Infra core.
pub(crate) type StorageTransitionBatch = Vec<StorageTransition>;
/// Worker endpoint of the exact storage transition ring.
pub(crate) type StorageTransitionTx = MAsyncTx<mpmc::Ring<StorageTransitionBatch>>;
/// Infra endpoint of the exact storage transition ring.
pub(crate) type StorageTransitionRx = MAsyncRx<mpmc::Ring<StorageTransitionBatch>>;

/// One existing-row index ownership byte adjustment.
pub(crate) struct IndexUsageSyncReq<'a> {
  /// Table descriptor whose rows need the owner byte update.
  pub meta: &'a TableMeta,
  /// Index descriptor being added or removed.
  pub index: &'a IndexMeta,
  /// Authenticated session that committed the index DDL.
  pub auth: &'a SessionIdentity,
  /// Commit timestamp of the index build or drop.
  pub commit_ts: u64,
  /// Statement deadline inherited by the auxiliary transactions.
  pub budget: TimeoutBudget,
  /// Whether the index entry bytes are being added or removed.
  pub adding: bool,
}

/// Physical Tier-2 sidecar family reconciled under one index prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SidecarKind {
  /// GIN posting, document, handle and delta rows.
  Gin,
  /// HNSW graph, mapping, queue and metadata rows.
  Hnsw,
}

/// Inputs of one physical sidecar key-space reconciliation.
pub(crate) struct SidecarReconcileReq<'a> {
  /// Sidecar family encoded under `prefix`.
  pub kind: SidecarKind,
  /// Physical index prefix owning the sidecar rows.
  pub prefix: &'a [u8],
  /// Holder charged for newly created sidecar keys.
  pub owner: Option<u64>,
  /// Organization scope of the index.
  pub org_id: OrgId,
  /// Database scope of the index.
  pub db_id: DatabaseId,
  /// Transaction timestamp attributed to emitted transitions.
  pub commit_ts: u64,
  /// Statement deadline inherited by the auxiliary transaction.
  pub budget: TimeoutBudget,
}

/// Whether `key` is one encoded sidecar row of `kind` under `prefix`.
pub(super) fn is_sidecar_key(kind: SidecarKind, prefix: &[u8], key: &[u8]) -> bool {
  match kind {
    // GIN shares its prefix with regular secondary entries, so the family
    // layout must be checked instead of trusting a raw tag range.
    SidecarKind::Gin => is_gin_sidecar_key(prefix, key),
    SidecarKind::Hnsw => is_hnsw_sidecar_key(prefix, key),
  }
}

/// Drains committed batches from one ring into the exact storage batch.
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
    log::warn!("anydb: exact storage transition batch rejected");
    for transition in transition_li {
      if let Some(object) = transition.before.or(transition.after) {
        let _ = batch.record_gap(
          object.owner,
          transition.at_ms / HOUR_MS,
          StorageGapKind::Rejected,
        );
      }
    }
  }
}

/// Converts one committed store delta into exact usage transitions.
pub(crate) fn transition_li(
  base: UsageOwner,
  usage: &UsageDelta,
  commit_ts: u64,
) -> Vec<StorageTransition> {
  let at_ms = tso_physical_ms(commit_ts);
  let owner_of = |owner: Option<u64>| UsageOwner {
    user_id: owner.filter(|&id| id != 0).map(UserId::new),
    ..base
  };
  usage
    .object_li
    .iter()
    .filter_map(|object| {
      let before = object.before.map(|holder| StorageObject {
        owner: owner_of(holder.owner),
        byte: holder.byte,
      });
      let after = object.after.map(|holder| StorageObject {
        owner: owner_of(holder.owner),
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
  /// Adds or removes one index's encoded entry bytes from every existing row
  /// owner record after the index build or drop has committed.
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
    let store = TableStore::new(meta.clone(), handle_col(meta))?;
    let projection = store.full_projection();
    let prefix = store.row_prefix();
    let (begin, end) = KeyRange::prefix_range(&prefix).to_kv_bounds();
    let ts = self.kv_backend().tso().await?;
    let mut cursor = begin;
    let mut row_li = Vec::new();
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
      for (row_key, raw) in page {
        let handle = store.decode_row_handle(&row_key)?;
        let value_li = store.decode(&raw, &projection)?;
        if let Some(entry_bytes) = store.index_entry_byte_size(index, &handle, &value_li)? {
          row_li.push((row_key, entry_bytes));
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
    if row_li.is_empty() {
      return Ok(());
    }
    let mut txn = self.begin_aux_txn(budget).await?;
    let mut object_li = Vec::with_capacity(row_li.len());
    for (row_key, entry_bytes) in row_li {
      let owner_key = usage_owner_key(&row_key);
      let Some(raw) = txn.get(&owner_key).await? else {
        return Err(Error::Config(Box::new(String::from(
          "missing storage owner record",
        ))));
      };
      let Some(before) = decode_usage_owner(&raw) else {
        return Err(Error::Config(Box::new(String::from(
          "malformed storage owner record",
        ))));
      };
      let byte = if adding {
        before.byte.saturating_add(entry_bytes)
      } else {
        before
          .byte
          .checked_sub(entry_bytes)
          .ok_or_else(|| Error::Config(Box::new(String::from("storage owner byte underflow"))))?
      };
      let after = UsageHolder {
        owner: before.owner,
        byte,
      };
      txn.put(&owner_key, &encode_usage_owner(after.owner, after.byte))?;
      object_li.push(UsageObject {
        key: row_key,
        before: Some(before),
        after: Some(after),
      });
    }
    txn.commit().await?;
    self.record_txn_usage(&UsageDelta { object_li }, auth, commit_ts);
    Ok(())
  }

  /// Registers every GIN sidecar prefix of a logical table on a SQL transaction.
  pub(crate) fn track_gin_sidecars(&self, txn: &mut anydb_store::SqlTxn<B>, table_id: u64) {
    for prefix in self.tier2.gin_prefix_li_for_table(table_id) {
      txn.track_gin_sidecar_prefix(&prefix);
    }
  }

  /// Records zero-baseline calibration markers for newly created sidecar
  /// prefixes.
  pub(crate) async fn mark_sidecar_prefix_li(
    &self,
    prefix_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> Result<()> {
    if prefix_li.is_empty() {
      return Ok(());
    }
    let mut txn = self.begin_aux_txn(budget).await?;
    for prefix in prefix_li {
      txn.mark_sidecar_prefix(prefix)?;
    }
    txn.commit().await?;
    Ok(())
  }

  /// Reconciles the durable sidecar owner records of one index prefix against
  /// the current physical key space and emits exact transitions for every change.
  ///
  /// Existing physical keys keep their first-creator holder even when a later
  /// writer updates or merges the shared row. Keys that disappeared emit a
  /// `before -> None` transition for their original holder and drop their owner
  /// record. Running this again on the same key space is a no-op.
  pub(crate) async fn reconcile_sidecar_usage(&self, req: SidecarReconcileReq<'_>) -> Result<()> {
    let SidecarReconcileReq {
      kind,
      prefix,
      owner,
      org_id,
      db_id,
      commit_ts,
      budget,
    } = req;
    if prefix.is_empty() {
      return Ok(());
    }
    let _guard = self.runtime.sidecar_lock.lock().await;
    let mut txn = self.begin_aux_txn_with_owner(budget, owner).await?;
    let ts = txn.start_ts();
    let actual_li = self.scan_sidecar_li(kind, prefix, ts, budget).await?;
    let mut before_map: BTreeMap<Vec<u8>, UsageHolder> = self
      .scan_owner_record_li(&usage_owner_prefix(prefix), ts, budget)
      .await?
      .into_iter()
      .collect();
    let mut object_li = Vec::new();
    for (key, byte) in actual_li {
      let before = before_map.remove(&key);
      let after = UsageHolder {
        owner: before.map_or(owner, |holder| holder.owner),
        byte,
      };
      if before == Some(after) {
        continue;
      }
      let owner_key = usage_owner_key(&key);
      txn.put(&owner_key, &encode_usage_owner(after.owner, after.byte))?;
      object_li.push(UsageObject {
        key,
        before,
        after: Some(after),
      });
    }
    for (key, before) in before_map {
      let owner_key = usage_owner_key(&key);
      txn.delete(&owner_key)?;
      object_li.push(UsageObject {
        key,
        before: Some(before),
        after: None,
      });
    }
    txn.put(
      &usage_sidecar_marker_key(prefix),
      &USAGE_SIDECAR_MARKER_VALUE,
    )?;
    txn.commit().await?;
    if !object_li.is_empty() {
      self.record_sidecar_usage(org_id, db_id, &UsageDelta { object_li }, commit_ts);
    }
    Ok(())
  }

  /// Emits delete transitions for every sidecar owner record under one physical
  /// index prefix, used when an index family is dropped.
  pub(crate) async fn delete_sidecar_storage_usage(
    &self,
    prefix: &[u8],
    auth: &SessionIdentity,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let base = UsageOwner {
      org_id: auth.org_id,
      engine: EngineKind::Pg,
      db_id: auth.db_id,
      user_id: None,
    };
    self
      .delete_owner_prefix_li(
        &usage_owner_prefix(prefix),
        &base,
        tso_physical_ms(commit_ts),
        budget,
      )
      .await?;
    let mut txn = self.begin_aux_txn(budget).await?;
    txn.delete(&usage_sidecar_marker_key(prefix))?;
    txn.commit().await?;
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

  /// Scans durable owner records under one owner-record prefix.
  async fn scan_owner_record_li(
    &self,
    owner_prefix: &[u8],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, UsageHolder)>> {
    let (begin, end) = KeyRange::prefix_range(owner_prefix).to_kv_bounds();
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
        let Some(holder) = decode_usage_owner(&value) else {
          return Err(Error::Config(Box::new(String::from(
            "malformed storage owner record",
          ))));
        };
        let Some((&tag, actual_key)) = key.split_first() else {
          return Err(Error::Config(Box::new(String::from(
            "malformed storage owner key",
          ))));
        };
        if tag != USAGE_OWNER_PREFIX {
          return Err(Error::Config(Box::new(String::from(
            "malformed storage owner key",
          ))));
        }
        out.push((actual_key.to_vec(), holder));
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

  /// Emits delete transitions and removes every owner record under one prefix.
  ///
  /// Pages are deleted and reported one at a time so a large table never
  /// accumulates every owner key into one transaction or transition batch.
  async fn delete_owner_prefix_li(
    &self,
    owner_prefix: &[u8],
    base: &UsageOwner,
    at_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let ts = self.kv_backend().tso().await?;
    let (begin, end) = KeyRange::prefix_range(owner_prefix).to_kv_bounds();
    let mut cursor = begin;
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
      let page_cnt = page.len();
      let use_local = self.has_usage_output();
      let mut owner_key_li = Vec::with_capacity(page_cnt);
      let mut transition_li = Vec::with_capacity(if use_local { 0 } else { page_cnt });
      for (key, value) in page {
        let Some(holder) = decode_usage_owner(&value) else {
          return Err(Error::Config(Box::new(String::from(
            "malformed storage owner record",
          ))));
        };
        if use_local {
          self.runtime.local_usage.borrow_mut().record_storage_delta(
            UsageOwner {
              user_id: holder.owner.map(UserId::new),
              ..*base
            },
            at_ms,
            -i128::from(holder.byte),
          );
        } else {
          transition_li.push(StorageTransition {
            at_ms,
            before: Some(StorageObject {
              owner: UsageOwner {
                user_id: holder.owner.map(UserId::new),
                ..*base
              },
              byte: holder.byte,
            }),
            after: None,
          });
        }
        owner_key_li.push(key);
      }
      if !owner_key_li.is_empty() {
        self.delete_owner_key_li(&owner_key_li, budget).await?;
        if use_local {
          if self.runtime.local_usage.borrow().should_flush() {
            self.flush_local_usage();
          }
        } else {
          self.submit_storage_transition_li(transition_li);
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
    Ok(())
  }

  /// Installs the worker endpoint of the exact storage transition ring.
  pub(crate) fn set_storage_transition_tx(&self, tx: StorageTransitionTx) {
    *self.runtime.storage_tx.borrow_mut() = Some(tx);
    self.flush_storage_transition_pending();
  }

  /// Queues one committed transaction's exact transitions.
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

  /// Queues an already built batch of exact transitions.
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

  /// Emits delete transitions for every row owned by one table scope.
  pub(crate) async fn delete_table_storage_usage(
    &self,
    meta: &TableMeta,
    auth: &SessionIdentity,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let base = UsageOwner {
      org_id: auth.org_id,
      engine: EngineKind::Pg,
      db_id: auth.db_id,
      user_id: None,
    };
    let at_ms = tso_physical_ms(commit_ts);
    let row_owner_prefix = usage_owner_prefix(&row_prefix(meta.phys_table_id, meta.scope_id));
    self
      .delete_owner_prefix_li(&row_owner_prefix, &base, at_ms, budget)
      .await?;
    let mut marker_li = Vec::new();
    for index in &meta.index_li {
      if index.is_btree() {
        continue;
      }
      let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id)
        .map_err(|err| Error::Config(Box::new(err.to_string())))?;
      self
        .delete_owner_prefix_li(&usage_owner_prefix(&prefix), &base, at_ms, budget)
        .await?;
      marker_li.push(usage_sidecar_marker_key(&prefix));
    }
    if !marker_li.is_empty() {
      self.delete_owner_key_li(&marker_li, budget).await?;
    }
    Ok(())
  }

  async fn delete_owner_key_li(&self, key_li: &[Vec<u8>], budget: TimeoutBudget) -> Result<()> {
    let mut txn = self.begin_aux_txn(budget).await?;
    for key in key_li {
      txn.delete(key)?;
    }
    txn.commit().await?;
    Ok(())
  }
}
