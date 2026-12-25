use core::future::Future;
use std::rc::Rc;

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, WriteCond,
};
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;

use super::{ProbeFault, ProbeMetric};

/// Transaction handle returned by [`super::ProbeStore`].
pub struct ProbeTxn {
  pub(super) inner: <ScopedMemKvStore as KvStore>::Txn,
  pub(super) metric: Rc<ProbeMetric>,
  pub(super) has_delete_prefix_hit: bool,
  pub(super) has_table_lock_key: bool,
  pub(super) has_node_lease_key: bool,
  pub(super) assigned_ts: HlcTs,
}

impl KvTxn for ProbeTxn {
  fn start_ts(&self) -> HlcTs {
    self.assigned_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.metric.wait_yield_or_pause().await;
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.get(key, deadline).await?;
    let byte = out.as_ref().map_or(0_u64, |v| v.len() as u64);
    self
      .metric
      .record_get_keys(&[key], Some(self.start_ts()), byte);
    Ok(out)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.batch_get(key_li, deadline).await?;
    let byte: u64 = out
      .iter()
      .filter_map(|v| v.as_ref().map(|b| b.len() as u64))
      .sum();
    self
      .metric
      .batch_get_req_cnt
      .set(self.metric.batch_get_req_cnt.get().saturating_add(1));
    self
      .metric
      .record_get_keys(key_li, Some(self.start_ts()), byte);
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.metric.wait_yield_or_pause().await;
    let gate = self.metric.scan_gate.borrow_mut().take();
    if let Some((entered, resume)) = gate {
      entered.notify_one();
      resume.notified().await;
    }
    if let Some(ProbeFault::ScanErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::ScanErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.scan(range, deadline).await?;
    self.metric.record_scan(range, Some(self.start_ts()), &out);
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.metric.wait_yield_or_pause().await;
    let gate = self.metric.scan_gate.borrow_mut().take();
    if let Some((entered, resume)) = gate {
      entered.notify_one();
      resume.notified().await;
    }
    if let Some(ProbeFault::ScanErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::ScanErr(_)))
    {
      return Err(err);
    }
    let before_len = out.len();
    let before_byte = out.byte_len();
    let status = self.inner.scan_into(range, out, deadline).await?;
    self.metric.record_scan_stats(
      range,
      Some(self.start_ts()),
      out.len().saturating_sub(before_len),
      out.byte_len().saturating_sub(before_byte),
    );
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if anydb_catalog::table_id_of(&key) == Some(anydb_catalog::SYS_NODE_LEASE) {
      self.has_node_lease_key = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if anydb_catalog::table_id_of(&key) == Some(anydb_catalog::SYS_NODE_LEASE) {
      self.has_node_lease_key = true;
    }
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if anydb_catalog::table_id_of(&key) == Some(anydb_catalog::SYS_NODE_LEASE) {
      self.has_node_lease_key = true;
    }
    if self.metric.fail_any_delete.get() {
      self.has_delete_prefix_hit = true;
    } else if let Some(pref) = self.metric.fail_delete_prefix.borrow().as_deref()
      && !pref.is_empty()
      && key.starts_with(pref)
    {
      self.has_delete_prefix_hit = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if self.metric.fail_any_delete.get() {
      self.has_delete_prefix_hit = true;
    } else if let Some(pref) = self.metric.fail_delete_prefix.borrow().as_deref()
      && !pref.is_empty()
      && key.starts_with(pref)
    {
      self.has_delete_prefix_hit = true;
    }
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self
      .metric
      .lock_req_cnt
      .set(self.metric.lock_req_cnt.get().saturating_add(1));
    if self.metric.fail_lock_always.get() {
      return Err(KvErr::KeyLocked);
    }
    if let Some(ProbeFault::LockErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::LockErr(_)))
    {
      return Err(err);
    }
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.metric.wait_yield_or_pause().await;
    self
      .metric
      .commit_is_table_lock_li
      .borrow_mut()
      .push(self.has_table_lock_key);
    let data_fault = if self.has_table_lock_key {
      None
    } else {
      self.metric.data_commit_fault_q.borrow_mut().pop_front()
    };
    if let Some(err) = data_fault {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    if self.has_delete_prefix_hit {
      let _ = self.inner.rollback().await;
      self
        .metric
        .delete_prefix_fail_cnt
        .set(self.metric.delete_prefix_fail_cnt.get().saturating_add(1));
      let msg = self.metric.fail_delete_msg.borrow().clone();
      if msg.is_empty() {
        return Err(KvErr::Unavailable(
          "injected hnsw intent cleanup failure".into(),
        ));
      }
      return Err(KvErr::Internal(msg.into_boxed_str()));
    }
    if let Some(fault) = self.metric.pop_matching(|f| {
      matches!(
        f,
        ProbeFault::CommitErr(_)
          | ProbeFault::CommitReplyLoss(_)
          | ProbeFault::CommitReplyLossThenGetErr(_, _)
      )
    }) {
      match fault {
        ProbeFault::CommitErr(err) => {
          let _ = self.inner.rollback().await;
          return Err(err);
        }
        ProbeFault::CommitReplyLoss(err) => {
          let _ = self.inner.commit(fence_li, deadline).await?;
          return Err(err);
        }
        ProbeFault::CommitReplyLossThenGetErr(commit_err, get_err) => {
          let _ = self.inner.commit(fence_li, deadline).await?;
          self.metric.push_fault(ProbeFault::GetErr(get_err));
          return Err(commit_err);
        }
        _ => {}
      }
    }
    if self.has_node_lease_key {
      self
        .metric
        .node_lease_commit_cnt
        .set(self.metric.node_lease_commit_cnt.get().saturating_add(1));
    }
    self
      .metric
      .write_commit_cnt
      .set(self.metric.write_commit_cnt.get().saturating_add(1));
    let res = self.inner.commit(fence_li, deadline).await?;
    if let Ok(tso) = anydb_cdc::hlc_to_tso(res.commit_ts) {
      self
        .metric
        .max_tso
        .set(self.metric.max_tso.get().max(tso.get()));
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self
      .metric
      .rollback_cnt
      .set(self.metric.rollback_cnt.get().saturating_add(1));
    if self.metric.fail_rollback.get() {
      if let Some(ev) = self.metric.rollback_event_li.borrow().as_ref() {
        ev.borrow_mut().push("rollback_err");
      }
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable("injected rollback failure".into()));
    }
    let res = self.inner.rollback().await;
    if let Some(ev) = self.metric.rollback_event_li.borrow().as_ref() {
      ev.borrow_mut().push("rollback_ok");
    }
    res
  }
}
