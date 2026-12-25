use std::rc::Rc;

use anydb_base::{TSO_LOGICAL_BIT, Tso};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;

use super::{ProbeFault, ProbeStore, ProbeTxn};

impl KvStore for ProbeStore {
  type Txn = ProbeTxn;

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.get(key, read_ts, deadline).await?;
    let byte = out.as_ref().map_or(0_u64, |v| v.len() as u64);
    self.metric.record_get_keys(&[key], read_ts, byte);
    Ok(out)
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.get_versioned(key, read_ts, deadline).await?;
    let byte = out.as_ref().map_or(0_u64, |v| v.val.len() as u64);
    self.metric.record_get_keys(&[key], read_ts, byte);
    Ok(out)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.batch_get(key_li, read_ts, deadline).await?;
    let byte: u64 = out
      .iter()
      .filter_map(|v| v.as_ref().map(|b| b.len() as u64))
      .sum();
    self
      .metric
      .batch_get_req_cnt
      .set(self.metric.batch_get_req_cnt.get().saturating_add(1));
    self.metric.record_get_keys(key_li, read_ts, byte);
    Ok(out)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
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
    let out = self.inner.scan(range, read_ts, deadline).await?;
    self.metric.record_scan(range, read_ts, &out);
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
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
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    self.metric.record_scan_stats(
      range,
      read_ts,
      out.len().saturating_sub(before_len),
      out.byte_len().saturating_sub(before_byte),
    );
    Ok(status)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    if let Some(ProbeFault::CommitErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::CommitErr(_)))
    {
      return Err(err);
    }
    if item_li
      .iter()
      .any(|item| anydb_catalog::table_id_of(&item.key) == Some(anydb_catalog::SYS_NODE_LEASE))
    {
      self
        .metric
        .node_lease_commit_cnt
        .set(self.metric.node_lease_commit_cnt.get().saturating_add(1));
    }
    self
      .metric
      .write_commit_cnt
      .set(self.metric.write_commit_cnt.get().saturating_add(1));
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .metric
      .delete_range_cnt
      .set(self.metric.delete_range_cnt.get().saturating_add(1));
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.metric.wait_yield_or_pause().await;
    self
      .metric
      .begin_cnt
      .set(self.metric.begin_cnt.get().saturating_add(1));
    let inner = self.inner.begin(deadline).await?;
    let mut assigned_ts = if let Some(raw_tso) = self.metric.scripted_tso_q.borrow_mut().pop_front()
    {
      let tso = Tso::new(raw_tso);
      let logical = (tso.get() & ((1_u64 << TSO_LOGICAL_BIT) - 1)) as u32;
      HlcTs {
        physical_ms: tso.physical_ms(),
        logical,
      }
    } else {
      let mut ts = inner.start_ts();
      ts.physical_ms = ts
        .physical_ms
        .saturating_add(self.metric.ts_offset_ms.get());
      ts
    };
    if let Some(prev) = self.metric.last_hlc.get()
      && assigned_ts <= prev
    {
      assigned_ts = HlcTs {
        physical_ms: prev.physical_ms,
        logical: prev.logical.saturating_add(1),
      };
    }
    self.metric.last_hlc.set(Some(assigned_ts));
    Ok(ProbeTxn {
      inner,
      metric: Rc::clone(&self.metric),
      has_delete_prefix_hit: false,
      has_table_lock_key: false,
      has_node_lease_key: false,
      assigned_ts,
    })
  }
}
