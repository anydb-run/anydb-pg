//! Durable undetermined-commit record and recovery helpers for inbound apply.

use core::{result::Result as StdResult, slice::from_ref, str::from_utf8};

use anydb_base::{RawUsageDelta, TimeoutBudget};
use anydb_kv_spi::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use log::warn;

use super::{
  EmbedInboundSink, Rc, ReplError, ReplResult, copy_cursor_key, decode_copy_cursor,
  decode_pending_ack, pending_ack_key, tso_physical_ms,
};
use crate::{
  engine::SubscriptionSyncState,
  sql::dml_host::{HnswUsageCtx, flush_hnsw, replay_hnsw_intent_li},
};

/// Key suffix of one subscription's durable undetermined-commit record.
const PENDING_COMMIT_SUFFIX: &[u8] = b"pend";
/// Wire version of the undetermined-commit record.
const PENDING_COMMIT_WIRE_VER: u8 = 1;
/// Key suffix of the durable side-effect record of an undetermined commit.
const PENDING_RECOVERY_SUFFIX: &[u8] = b"pusg";
/// Wire version of the durable pending side-effect record.
const PENDING_RECOVERY_WIRE_VER: u8 = 1;

/// One table-copy batch that the undetermined commit may have advanced.
#[derive(Debug, Clone)]
pub(super) struct CopyCommitTarget {
  /// Publisher schema name.
  pub(super) schema: String,
  /// Publisher table name.
  pub(super) table: String,
  /// Row cursor value written by the transaction.
  pub(super) next: u64,
}

/// Durable decision reached for one undetermined inbound commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PendingResolution {
  /// The commit record proves the transaction durably landed.
  Committed,
  /// The transaction is proven rolled back, missing or expired.
  RolledBack,
  /// The primary lock is still alive or the probe failed transiently.
  Undetermined,
}

/// Identity and durable evidence of an inbound commit whose outcome is unknown.
#[derive(Debug, Clone)]
pub(super) struct PendingCommit {
  /// Transaction start timestamp used to identify the commit attempt.
  pub(super) start_ts: u64,
  /// Persisted applied LSN before the transaction.
  pub(super) before_lsn: u64,
  /// Applied LSN the transaction wrote into the sync row.
  pub(super) expected_lsn: u64,
  /// Raw sync row before the transaction.
  pub(super) before_raw: Option<Vec<u8>>,
  /// Encoded sync row the transaction wrote.
  pub(super) expected_raw: Vec<u8>,
  /// Initial-copy batch cursor the transaction may have advanced.
  pub(super) copy: Option<CopyCommitTarget>,
  /// Whether the pending record is already durable in storage.
  pub(super) persisted: bool,
}

impl PendingCommit {
  /// Whether the durable sync row proves that the transaction committed.
  pub(super) fn sync_confirmed(&self, raw: Option<&[u8]>) -> StdResult<bool, &'static str> {
    let changed = raw != self.before_raw.as_deref();
    if raw == Some(self.expected_raw.as_slice()) && changed {
      return Ok(true);
    }
    match raw {
      Some(bytes) => {
        let state = SubscriptionSyncState::decode(bytes)?;
        Ok(self.expected_lsn > self.before_lsn && state.applied_lsn >= self.expected_lsn)
      }
      None => Ok(false),
    }
  }

  /// Serializes the pending commit record.
  pub(super) fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(49 + self.expected_raw.len());
    out.push(PENDING_COMMIT_WIRE_VER);
    out.extend_from_slice(&self.start_ts.to_be_bytes());
    out.extend_from_slice(&self.before_lsn.to_be_bytes());
    out.extend_from_slice(&self.expected_lsn.to_be_bytes());
    match &self.before_raw {
      Some(raw) => {
        out.push(1);
        out.extend_from_slice(&(raw.len() as u32).to_be_bytes());
        out.extend_from_slice(raw);
      }
      None => out.push(0),
    }
    out.extend_from_slice(&(self.expected_raw.len() as u32).to_be_bytes());
    out.extend_from_slice(&self.expected_raw);
    match &self.copy {
      Some(copy) => {
        out.push(1);
        for text in [copy.schema.as_str(), copy.table.as_str()] {
          out.extend_from_slice(&(text.len() as u32).to_be_bytes());
          out.extend_from_slice(text.as_bytes());
        }
        out.extend_from_slice(&copy.next.to_be_bytes());
      }
      None => out.push(0),
    }
    out
  }

  /// Decodes a pending commit record, rejecting truncated or trailing bytes.
  pub(super) fn decode(raw: &[u8]) -> StdResult<Self, &'static str> {
    let mut pos = 0_usize;
    if next_pending_u8(raw, &mut pos)? != PENDING_COMMIT_WIRE_VER {
      return Err("unsupported pending commit version");
    }
    let start_ts = next_pending_u64(raw, &mut pos)?;
    let before_lsn = next_pending_u64(raw, &mut pos)?;
    let expected_lsn = next_pending_u64(raw, &mut pos)?;
    let before_raw = match next_pending_u8(raw, &mut pos)? {
      0 => None,
      1 => Some(next_pending_bytes(raw, &mut pos)?.to_vec()),
      _ => return Err("invalid pending commit marker"),
    };
    let expected_raw = next_pending_bytes(raw, &mut pos)?.to_vec();
    let copy = match next_pending_u8(raw, &mut pos)? {
      0 => None,
      1 => {
        let schema = from_utf8(next_pending_bytes(raw, &mut pos)?)
          .map_err(|_| "pending commit schema is not UTF-8")?
          .to_owned();
        let table = from_utf8(next_pending_bytes(raw, &mut pos)?)
          .map_err(|_| "pending commit table is not UTF-8")?
          .to_owned();
        let next = next_pending_u64(raw, &mut pos)?;
        Some(CopyCommitTarget {
          schema,
          table,
          next,
        })
      }
      _ => return Err("invalid pending copy marker"),
    };
    if pos != raw.len() {
      return Err("trailing bytes in pending commit payload");
    }
    Ok(Self {
      start_ts,
      before_lsn,
      expected_lsn,
      before_raw,
      expected_raw,
      copy,
      persisted: true,
    })
  }
}

/// Raw key of one subscription's durable undetermined-commit record.
pub(super) fn pending_commit_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(sync_key.len() + PENDING_COMMIT_SUFFIX.len());
  key.extend_from_slice(sync_key);
  key.extend_from_slice(PENDING_COMMIT_SUFFIX);
  key
}

/// Usage and HNSW flush context applied once an undetermined commit landed.
pub(super) struct PendingRecovery {
  pub(super) pending: PendingCommit,
  usage: RawUsageDelta,
  had_hnsw: bool,
}

pub(super) fn pending_recovery_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(sync_key.len() + PENDING_RECOVERY_SUFFIX.len());
  key.extend_from_slice(sync_key);
  key.extend_from_slice(PENDING_RECOVERY_SUFFIX);
  key
}

impl PendingRecovery {
  fn encode(&self) -> Vec<u8> {
    let pending = self.pending.encode();
    let mut out = Vec::with_capacity(5 + pending.len() + 41);
    out.push(PENDING_RECOVERY_WIRE_VER);
    out.extend_from_slice(&(pending.len() as u32).to_be_bytes());
    out.extend_from_slice(&pending);
    out.extend_from_slice(&self.usage.read_row_cnt.to_be_bytes());
    out.extend_from_slice(&self.usage.write_row_cnt.to_be_bytes());
    out.extend_from_slice(&self.usage.storage_byte_delta.to_be_bytes());
    out.extend_from_slice(&self.usage.read_byte.to_be_bytes());
    out.extend_from_slice(&self.usage.write_byte.to_be_bytes());
    out.push(u8::from(self.had_hnsw));
    out
  }

  pub(super) fn decode(raw: &[u8]) -> Result<Self, &'static str> {
    if raw.first().copied() != Some(PENDING_RECOVERY_WIRE_VER) {
      return Err("unsupported pending recovery version");
    }
    let len = raw
      .get(1..5)
      .and_then(|bytes| bytes.try_into().ok())
      .map(u32::from_be_bytes)
      .ok_or("truncated pending recovery length")? as usize;
    let pending_end = 5_usize
      .checked_add(len)
      .ok_or("pending recovery length overflow")?;
    let pending_raw = raw
      .get(5..pending_end)
      .ok_or("truncated pending recovery payload")?;
    let pending = PendingCommit::decode(pending_raw)?;
    let tail = raw
      .get(pending_end..)
      .ok_or("truncated pending recovery payload")?;
    if tail.len() != 41 {
      return Err("invalid pending recovery payload length");
    }
    let usage = RawUsageDelta {
      read_row_cnt: u64::from_be_bytes(tail[0..8].try_into().map_err(|_| "usage width")?),
      write_row_cnt: u64::from_be_bytes(tail[8..16].try_into().map_err(|_| "usage width")?),
      storage_byte_delta: i64::from_be_bytes(tail[16..24].try_into().map_err(|_| "usage width")?),
      read_byte: u64::from_be_bytes(tail[24..32].try_into().map_err(|_| "usage width")?),
      write_byte: u64::from_be_bytes(tail[32..40].try_into().map_err(|_| "usage width")?),
    };
    let had_hnsw = match tail[40] {
      0 => false,
      1 => true,
      _ => return Err("invalid pending recovery HNSW marker"),
    };
    Ok(Self {
      pending,
      usage,
      had_hnsw,
    })
  }
}

fn next_pending_u8(raw: &[u8], pos: &mut usize) -> StdResult<u8, &'static str> {
  let byte = raw
    .get(*pos)
    .copied()
    .ok_or("truncated pending commit payload")?;
  *pos += 1;
  Ok(byte)
}

fn next_pending_u32(raw: &[u8], pos: &mut usize) -> StdResult<u32, &'static str> {
  let end = pos.checked_add(4).ok_or("pending commit length overflow")?;
  let bytes = raw
    .get(*pos..end)
    .ok_or("truncated pending commit payload")?;
  *pos = end;
  Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn next_pending_u64(raw: &[u8], pos: &mut usize) -> StdResult<u64, &'static str> {
  let end = pos.checked_add(8).ok_or("pending commit length overflow")?;
  let bytes = raw
    .get(*pos..end)
    .ok_or("truncated pending commit payload")?;
  *pos = end;
  Ok(u64::from_be_bytes([
    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
  ]))
}

fn next_pending_bytes<'a>(raw: &'a [u8], pos: &mut usize) -> StdResult<&'a [u8], &'static str> {
  let len = next_pending_u32(raw, pos)? as usize;
  let end = pos
    .checked_add(len)
    .ok_or("pending commit length overflow")?;
  let bytes = raw
    .get(*pos..end)
    .ok_or("truncated pending commit payload")?;
  *pos = end;
  Ok(bytes)
}

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  pub(super) async fn apply_pending_side_effects(
    &mut self,
    start_ts: u64,
    usage_delta: RawUsageDelta,
    had_hnsw: bool,
  ) -> ReplResult<()> {
    let trigger = self
      .trigger_cfg
      .as_ref()
      .map(|cfg| (Rc::clone(&cfg.engine), cfg.auth.org_id, cfg.auth.db_id));
    let Some((engine, org_id, db_id)) = trigger else {
      self.hnsw_pending.borrow_mut().clear();
      self.record_pending_usage(start_ts, usage_delta);
      return Ok(());
    };
    let flush_res = if self.hnsw_pending.borrow().is_empty() {
      if had_hnsw {
        replay_hnsw_intent_li(engine.as_ref(), org_id, db_id, TimeoutBudget::empty())
          .await
          .map(|_| ())
          .map_err(|err| ReplError::Hook(err.message.to_string()))
      } else {
        Ok(())
      }
    } else {
      let usage = HnswUsageCtx { org_id, db_id };
      flush_hnsw(
        engine.as_ref(),
        &self.hnsw_pending,
        usage,
        Some(start_ts),
        TimeoutBudget::empty(),
      )
      .await
      .map(|_| ())
      .map_err(|err| ReplError::Hook(err.message.to_string()))
    };
    self.hnsw_pending.borrow_mut().clear();
    flush_res?;
    self.record_pending_usage(start_ts, usage_delta);
    Ok(())
  }

  fn record_pending_usage(&self, start_ts: u64, usage_delta: RawUsageDelta) {
    if let Some(meter) = self.usage_meter.as_ref() {
      meter(
        self.org_id,
        self.db_id,
        tso_physical_ms(start_ts) / anydb_usage::HOUR_MS,
        usage_delta,
      );
      return;
    }
    if let Some(cfg) = self.trigger_cfg.as_ref() {
      cfg
        .engine
        .record_txn_usage(&usage_delta, &cfg.auth, start_ts);
    }
  }

  pub(super) async fn persist_pending_recovery(
    &mut self,
    usage_delta: RawUsageDelta,
    had_hnsw: bool,
  ) -> ReplResult<bool> {
    let Some(sync_key) = self.sync_key() else {
      return Ok(false);
    };
    let Some(pending) = self.pending_commit.as_ref() else {
      return Ok(false);
    };
    let recovery = PendingRecovery {
      pending: pending.clone(),
      usage: usage_delta,
      had_hnsw,
    };
    let pending_key = pending_commit_key(&sync_key);
    let pending_raw = pending.encode();
    let key = pending_recovery_key(&sync_key);
    let raw = recovery.encode();
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.put(&pending_key, &pending_raw) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    if let Err(err) = txn.put(&key, &raw) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    if let Some(ctx) = self.pending_commit.as_mut() {
      ctx.persisted = true;
    }
    Ok(true)
  }

  async fn restore_pending_recovery_row(&self, key: &[u8], raw: &[u8]) -> ReplResult<()> {
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.put(key, raw) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    Ok(())
  }

  async fn clear_pending_recovery_row(&self, key: &[u8]) -> ReplResult<()> {
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.delete(key) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    Ok(())
  }

  async fn recovery_confirmed(
    &self,
    sync_key: &[u8],
    recovery: &PendingRecovery,
  ) -> ReplResult<bool> {
    if let Some(copy) = &recovery.pending.copy {
      let cursor_key = copy_cursor_key(sync_key, &copy.schema, &copy.table);
      let raw = self
        .leader_get_li(&[cursor_key])
        .await?
        .into_iter()
        .next()
        .flatten();
      let cursor = match raw.as_deref() {
        Some(bytes) => decode_copy_cursor(bytes).map_err(|msg| ReplError::Hook(msg.to_owned()))?,
        None => 0,
      };
      if cursor >= copy.next {
        return Ok(true);
      }
    }
    let sync_raw = self
      .leader_get_li(&[sync_key.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    recovery
      .pending
      .sync_confirmed(sync_raw.as_deref())
      .map_err(|msg| ReplError::Hook(msg.to_owned()))
  }

  pub(crate) async fn settle_pending_commit_recovery(&mut self) -> ReplResult<bool> {
    self.settle_pending_commit_recovery_with(None).await
  }

  pub(super) async fn settle_pending_commit_recovery_with(
    &mut self,
    confirmed_override: Option<bool>,
  ) -> ReplResult<bool> {
    let Some(sync_key) = self.sync_key() else {
      return Ok(false);
    };
    let key = pending_recovery_key(&sync_key);
    let raw = self
      .leader_get_li(from_ref(&key))
      .await?
      .into_iter()
      .next()
      .flatten();
    let Some(raw) = raw else {
      return Ok(false);
    };
    let recovery = PendingRecovery::decode(&raw)
      .map_err(|msg| ReplError::Hook(format!("corrupt pending recovery row: {msg}")))?;
    let confirmed = match confirmed_override {
      Some(confirmed) => confirmed,
      None => self.recovery_confirmed(&sync_key, &recovery).await?,
    };
    if !confirmed {
      self.hnsw_pending.borrow_mut().clear();
      self.clear_pending_recovery_row(&key).await?;
      return Ok(false);
    }
    // Remove the durable recovery record before applying side effects so a
    // failed delete can be retried without replaying them.
    self.clear_pending_recovery_row(&key).await?;
    if let Err(err) = self
      .apply_pending_side_effects(recovery.pending.start_ts, recovery.usage, recovery.had_hnsw)
      .await
    {
      if let Err(restore_err) = self.restore_pending_recovery_row(&key, &raw).await {
        warn!(
          "failed to restore subscription pending recovery row after apply failure: {restore_err}"
        );
      }
      return Err(err);
    }
    Ok(true)
  }

  /// Reads logical keys at a fresh snapshot.
  pub(super) async fn leader_get_li(&self, key_li: &[Vec<u8>]) -> ReplResult<Vec<Option<Vec<u8>>>> {
    let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self
      .backend
      .batch_get(&key_refs, None, None)
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))
  }

  /// Removes the durable unresolved-commit record once it is settled.
  async fn clear_pending_commit_row(&self, sync_key: &[u8]) -> ReplResult<()> {
    let key = pending_commit_key(sync_key);
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.delete(&key) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    Ok(())
  }

  /// Loads a durable pending commit record left by an earlier worker.
  pub(super) async fn ensure_pending_loaded(&mut self) -> ReplResult<()> {
    if self.pending_checked {
      return Ok(());
    }
    if self.pending_commit.is_some() {
      self.pending_checked = true;
      return Ok(());
    }
    let Some(sync_key) = self.sync_key() else {
      self.pending_checked = true;
      return Ok(());
    };
    let pending_key = pending_commit_key(&sync_key);
    let recovery_key = pending_recovery_key(&sync_key);
    let mut raw_li = self
      .leader_get_li(&[pending_key, recovery_key])
      .await?
      .into_iter();
    let pending_raw = raw_li.next().flatten();
    let recovery_raw = raw_li.next().flatten();
    if let Some(raw) = pending_raw {
      let pending = PendingCommit::decode(&raw)
        .map_err(|msg| ReplError::Hook(format!("corrupt pending commit row: {msg}")))?;
      self.pending_commit = Some(pending);
    } else if let Some(raw) = recovery_raw {
      let recovery = PendingRecovery::decode(&raw)
        .map_err(|msg| ReplError::Hook(format!("corrupt pending recovery row: {msg}")))?;
      self.pending_commit = Some(recovery.pending);
    }
    self.pending_checked = true;
    Ok(())
  }

  /// Resolves one pending commit using a strongly consistent sync row read.
  ///
  /// Returns [`PendingResolution::Committed`] once the persisted sync row proves
  /// the commit landed and the in-memory cursors are updated from that durable
  /// state. A transient status-probe failure remains undetermined instead of
  /// surfacing an error to the subscription loop.
  pub(super) async fn resolve_pending_with_sync(
    &mut self,
    sync_raw: Option<&[u8]>,
  ) -> ReplResult<PendingResolution> {
    self
      .resolve_pending_with_sync_detail(sync_raw)
      .await
      .map(|(resolution, _)| resolution)
  }

  /// Resolves one pending commit and reports whether recovery side effects ran.
  async fn resolve_pending_with_sync_detail(
    &mut self,
    sync_raw: Option<&[u8]>,
  ) -> ReplResult<(PendingResolution, bool)> {
    let Some(pending) = self.pending_commit.clone() else {
      return Ok((PendingResolution::Committed, false));
    };
    let Some(sync_key) = self.sync_key() else {
      self.active_txn = None;
      self.pending_commit = None;
      return Ok((PendingResolution::Committed, false));
    };
    let sync_confirmed = pending
      .sync_confirmed(sync_raw)
      .map_err(|msg| ReplError::Hook(msg.to_owned()))?;
    let mut copy_cursor = None;
    // A copy cursor reaching `next` proves the transaction committed: the
    // cursor advances atomically with the rows, while later copy batches
    // leave the sync row bytes unchanged because `commit(0)` keeps the LSN.
    let confirmed = if let Some(copy) = &pending.copy {
      let cursor_key = copy_cursor_key(&sync_key, &copy.schema, &copy.table);
      let raw = self
        .leader_get_li(&[cursor_key])
        .await?
        .into_iter()
        .next()
        .flatten();
      let cursor = match raw.as_deref() {
        Some(bytes) => decode_copy_cursor(bytes).map_err(|msg| ReplError::Hook(msg.to_owned()))?,
        None => 0,
      };
      if cursor >= copy.next {
        copy_cursor = Some(cursor);
        true
      } else {
        false
      }
    } else {
      sync_confirmed
    };
    if !confirmed {
      // The durable rows cannot prove the outcome. Probe the primary key of
      // the inbound transaction via a non-blocking exclusive lock probe.
      let mut probe_txn = match self.backend.begin(None).await {
        Ok(txn) => txn,
        Err(err) => {
          warn!("subscription commit probe could not begin probe transaction: {err}");
          return Ok((PendingResolution::Undetermined, false));
        }
      };
      match probe_txn
        .lock_keys(&[&sync_key], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
        .await
      {
        Ok(()) => {}
        Err(KvErr::KeyLocked | KvErr::Conflict | KvErr::LockTimeout | KvErr::Unavailable(_)) => {
          let _ = probe_txn.rollback().await;
          return Ok((PendingResolution::Undetermined, false));
        }
        Err(err) => {
          let _ = probe_txn.rollback().await;
          warn!("subscription commit probe failed: {err}");
          return Ok((PendingResolution::Undetermined, false));
        }
      }
      let ack_key = pending_ack_key(&sync_key);
      let probed = match probe_txn.batch_get(&[&sync_key, &ack_key], None).await {
        Ok(val_li) => val_li,
        Err(err) => {
          let _ = probe_txn.rollback().await;
          warn!("subscription commit probe read failed: {err}");
          return Ok((PendingResolution::Undetermined, false));
        }
      };
      let fresh_sync = probed.first().and_then(Option::as_deref);
      let acked = probed
        .get(1)
        .and_then(Option::as_deref)
        .and_then(decode_pending_ack)
        == Some(pending.start_ts);
      let landed = if acked {
        true
      } else if let Some(copy) = &pending.copy {
        let cursor_key = copy_cursor_key(&sync_key, &copy.schema, &copy.table);
        let fresh_cursor = match probe_txn.get(&cursor_key, None).await {
          Ok(val) => val,
          Err(err) => {
            let _ = probe_txn.rollback().await;
            warn!("subscription commit copy probe failed: {err}");
            return Ok((PendingResolution::Undetermined, false));
          }
        };
        let cursor = match fresh_cursor.as_deref() {
          Some(bytes) => {
            decode_copy_cursor(bytes).map_err(|msg| ReplError::Hook(msg.to_owned()))?
          }
          None => 0,
        };
        cursor >= copy.next
      } else {
        pending
          .sync_confirmed(fresh_sync)
          .map_err(|msg| ReplError::Hook(msg.to_owned()))?
      };
      let _ = probe_txn.rollback().await;
      if landed {
        // The commit landed. Refresh the durable sync row so the in-memory
        // cursor and applied LSN catch up before acknowledging progress.
        let fresh = self
          .leader_get_li(from_ref(&sync_key))
          .await?
          .into_iter()
          .next()
          .flatten();
        let state = match fresh.as_deref() {
          Some(raw) => SubscriptionSyncState::decode(raw)
            .map_err(|msg| ReplError::Hook(format!("subscription sync row is corrupt: {msg}")))?,
          None => SubscriptionSyncState::default(),
        };
        if let Some(ctx) = self.sub_sync.as_mut() {
          ctx.state = state.clone();
          ctx.committed = state;
        }
        // The probe proved the transaction committed, which also committed
        // its COPY cursor advance. Restore the in-memory batch cursor from the
        // pending target so the next batch cannot regress the durable cursor.
        if let Some(copy) = &pending.copy
          && let Some(ctx) = self.copy_ctx.as_mut()
          && ctx.schema == copy.schema
          && ctx.table == copy.table
        {
          ctx.committed = ctx.committed.max(copy.next);
          ctx.pending = 0;
          ctx.cursor_loaded = true;
        }
        self.active_txn = None;
        self.pending_commit = None;
        let applied = self
          .settle_pending_commit_recovery_with(Some(true))
          .await?;
        if pending.persisted
          && let Err(err) = self.clear_pending_commit_row(&sync_key).await
        {
          warn!("failed to clear pending subscription commit row: {err}");
        }
        return Ok((PendingResolution::Committed, applied));
      }
      // The primary proved the transaction rolled back or expired. Discard
      // the pending row and restore the pre-transaction cursor so the caller
      // replays from `before_lsn`.
      let state = match sync_raw {
        Some(raw) => SubscriptionSyncState::decode(raw)
          .map_err(|msg| ReplError::Hook(format!("subscription sync row is corrupt: {msg}")))?,
        None => SubscriptionSyncState::default(),
      };
      if let Some(ctx) = self.sub_sync.as_mut() {
        ctx.state = state.clone();
        ctx.committed = state;
      }
      self.active_txn = None;
      self.pending_commit = None;
      self.copy_ctx = None;
      let applied = self
        .settle_pending_commit_recovery_with(Some(false))
        .await?;
      if pending.persisted
        && let Err(err) = self.clear_pending_commit_row(&sync_key).await
      {
        warn!("failed to clear pending subscription commit row: {err}");
      }
      return Ok((PendingResolution::RolledBack, applied));
    }
    let state = match sync_raw {
      Some(raw) => SubscriptionSyncState::decode(raw)
        .map_err(|msg| ReplError::Hook(format!("subscription sync row is corrupt: {msg}")))?,
      None => SubscriptionSyncState::default(),
    };
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state = state.clone();
      ctx.committed = state;
    }
    if let Some(copy) = &pending.copy
      && let Some(cursor) = copy_cursor
      && let Some(ctx) = self.copy_ctx.as_mut()
      && ctx.schema == copy.schema
      && ctx.table == copy.table
    {
      ctx.committed = ctx.committed.max(cursor);
      ctx.pending = 0;
      ctx.cursor_loaded = true;
    }
    // The durable sync row in this transaction proved the commit landed, so
    // the undetermined transaction identity is no longer needed.
    self.active_txn = None;
    self.pending_commit = None;
    let applied = self
      .settle_pending_commit_recovery_with(Some(true))
      .await?;
    if pending.persisted
      && let Err(err) = self.clear_pending_commit_row(&sync_key).await
    {
      warn!("failed to clear pending subscription commit row: {err}");
    }
    Ok((PendingResolution::Committed, applied))
  }

  /// Attempts to resolve a pending commit without trusting an in-memory lsn.
  pub(super) async fn try_resolve_pending_commit(&mut self) -> ReplResult<PendingResolution> {
    self
      .try_resolve_pending_commit_detail()
      .await
      .map(|(resolution, _)| resolution)
  }

  /// Attempts to resolve a pending commit and reports whether recovery applied.
  pub(super) async fn try_resolve_pending_commit_detail(
    &mut self,
  ) -> ReplResult<(PendingResolution, bool)> {
    let Some(sync_key) = self.sync_key() else {
      self.active_txn = None;
      self.pending_commit = None;
      return Ok((PendingResolution::Committed, false));
    };
    let raw = self
      .leader_get_li(&[sync_key])
      .await?
      .into_iter()
      .next()
      .flatten();
    self.resolve_pending_with_sync_detail(raw.as_deref()).await
  }
}
