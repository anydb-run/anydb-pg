//! Placeholder [`KvStore`] implementation pending Stage 4 node store assembly.

use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hlc_clock::HlcTs;

const UNWIRED_MSG: &str = "node storage backend is pending Stage 4 hyperconverged assembly";

fn unwired_err<T>() -> KvResult<T> {
  Err(KvErr::Unavailable(UNWIRED_MSG.into()))
}

/// Zero-sized placeholder [`KvStore`] used by Stage 0 unparameterized assembly.
#[derive(Debug, Clone, Copy, Default)]
pub struct PendingKvStore;

/// Placeholder [`KvTxn`] returned when [`PendingKvStore`] is used unwired.
#[derive(Debug, Default)]
pub struct PendingKvTxn;

impl KvTxn for PendingKvTxn {
  fn start_ts(&self) -> HlcTs {
    HlcTs::ZERO
  }

  async fn get(&self, _key: &[u8], _deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    unwired_err()
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    unwired_err()
  }

  async fn scan(&self, _range: &KeyRange, _deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    unwired_err()
  }

  async fn scan_into(
    &self,
    _range: &KeyRange,
    _out: &mut KvBatch,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    unwired_err()
  }

  fn put(&mut self, _key: Vec<u8>, _val: Vec<u8>) -> KvResult<()> {
    unwired_err()
  }

  fn put_cond(&mut self, _key: Vec<u8>, _val: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    unwired_err()
  }

  fn delete(&mut self, _key: Vec<u8>) -> KvResult<()> {
    unwired_err()
  }

  fn delete_cond(&mut self, _key: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    unwired_err()
  }

  async fn lock_keys(
    &mut self,
    _key_li: &[&[u8]],
    _mode: LockMode,
    _wait: LockWaitPolicy,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    unwired_err()
  }

  async fn unlock_keys(&mut self, _key_li: &[&[u8]]) -> KvResult<()> {
    unwired_err()
  }

  async fn commit(self, _deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    unwired_err()
  }

  async fn rollback(self) -> KvResult<()> {
    unwired_err()
  }
}

impl KvStore for PendingKvStore {
  type Txn = PendingKvTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    Epoch::new(0)
  }

  async fn get(
    &self,
    _key: &[u8],
    _read_ts: Option<HlcTs>,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    unwired_err()
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _read_ts: Option<HlcTs>,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    unwired_err()
  }

  async fn scan(
    &self,
    _range: &KeyRange,
    _read_ts: Option<HlcTs>,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    unwired_err()
  }

  async fn scan_into(
    &self,
    _range: &KeyRange,
    _read_ts: Option<HlcTs>,
    _out: &mut KvBatch,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    unwired_err()
  }

  async fn write_batch(
    &self,
    _item_li: &[WriteItem],
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    unwired_err()
  }

  async fn delete_range(
    &self,
    _start: &[u8],
    _end: &[u8],
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    unwired_err()
  }

  async fn begin(&self, _deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    unwired_err()
  }
}

impl CdcSource for PendingKvStore {
  async fn poll_cdc(
    &self,
    _after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    unwired_err()
  }
}
