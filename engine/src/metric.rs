//! Per-core runtime counters exported for monitoring.

use core::cell::Cell;
use std::time::Instant;

/// Counters of one SQL worker core.
#[derive(Debug)]
pub struct RuntimeMetric {
  active_conn: Cell<u64>,
  idle_conn: Cell<u64>,
  request_cnt: Cell<u64>,
  usage_flush_cnt: Cell<u64>,
  auto_id_fetch_cnt: Cell<u64>,
  paging_split_cnt: Cell<u64>,
  skip_bucket_cnt: Cell<u64>,
  lock_resolve_cnt: Cell<u64>,
  region_retry_cnt: Cell<u64>,
  tso_us: Cell<u64>,
  tikv_slow_score: Cell<f64>,
  cdc_lag_ms: Cell<u64>,
  replication_lag_ms: Cell<u64>,
  started: Instant,
}

impl Default for RuntimeMetric {
  fn default() -> Self {
    Self::new()
  }
}

impl RuntimeMetric {
  /// Creates a zeroed counter set.
  #[must_use]
  pub fn new() -> Self {
    Self {
      active_conn: Cell::new(0),
      idle_conn: Cell::new(0),
      request_cnt: Cell::new(0),
      usage_flush_cnt: Cell::new(0),
      auto_id_fetch_cnt: Cell::new(0),
      paging_split_cnt: Cell::new(0),
      skip_bucket_cnt: Cell::new(0),
      lock_resolve_cnt: Cell::new(0),
      region_retry_cnt: Cell::new(0),
      tso_us: Cell::new(0),
      tikv_slow_score: Cell::new(0.0),
      cdc_lag_ms: Cell::new(0),
      replication_lag_ms: Cell::new(0),
      started: Instant::now(),
    }
  }

  /// Records one completed statement.
  #[inline]
  pub fn record_request(&self) {
    self
      .request_cnt
      .set(self.request_cnt.get().saturating_add(1));
  }

  /// Records one usage slice flushed to the Infra core.
  #[inline]
  pub fn record_usage_flush(&self) {
    self
      .usage_flush_cnt
      .set(self.usage_flush_cnt.get().saturating_add(1));
  }

  /// Records AutoID reservations issued by one statement.
  #[inline]
  pub fn record_auto_id(&self, count: u64) {
    self
      .auto_id_fetch_cnt
      .set(self.auto_id_fetch_cnt.get().saturating_add(count));
  }

  /// Marks one connection active for as long as the returned guard lives.
  #[inline]
  pub fn enter_active(&self) -> ActiveGuard<'_> {
    self.mark_busy();
    self.mark_active();
    ActiveGuard(self)
  }

  /// Marks one connection as executing.
  #[inline]
  pub fn mark_active(&self) {
    self
      .active_conn
      .set(self.active_conn.get().saturating_add(1));
  }

  /// Marks one connection as no longer executing.
  #[inline]
  pub fn mark_idle(&self) {
    self
      .active_conn
      .set(self.active_conn.get().saturating_sub(1));
    self.idle_conn.set(self.idle_conn.get().saturating_add(1));
  }

  /// Records that one idle connection became active again.
  #[inline]
  pub fn mark_busy(&self) {
    self.idle_conn.set(self.idle_conn.get().saturating_sub(1));
  }

  /// Number of statements completed.
  #[inline]
  pub const fn request_cnt(&self) -> u64 {
    self.request_cnt.get()
  }

  /// Number of usage slices flushed.
  #[inline]
  pub const fn usage_flush_cnt(&self) -> u64 {
    self.usage_flush_cnt.get()
  }

  /// Number of AutoID reservations issued.
  #[inline]
  pub const fn auto_id_fetch_cnt(&self) -> u64 {
    self.auto_id_fetch_cnt.get()
  }

  /// Connections currently executing.
  #[inline]
  pub const fn active_conn(&self) -> u64 {
    self.active_conn.get()
  }

  /// Connections parked in the idle set.
  #[inline]
  pub const fn idle_conn(&self) -> u64 {
    self.idle_conn.get()
  }

  /// Records one coprocessor paging split.
  #[inline]
  pub fn record_paging_split(&self) {
    self
      .paging_split_cnt
      .set(self.paging_split_cnt.get().saturating_add(1));
  }

  /// Records one scan that skipped region buckets.
  #[inline]
  pub fn record_skip_bucket(&self) {
    self
      .skip_bucket_cnt
      .set(self.skip_bucket_cnt.get().saturating_add(1));
  }

  /// Records one resolved lock transaction.
  #[inline]
  pub fn record_lock_resolve(&self) {
    self
      .lock_resolve_cnt
      .set(self.lock_resolve_cnt.get().saturating_add(1));
  }

  /// Records one region retry.
  #[inline]
  pub fn record_region_retry(&self) {
    self
      .region_retry_cnt
      .set(self.region_retry_cnt.get().saturating_add(1));
  }

  /// Records the latest TSO round trip in microseconds.
  #[inline]
  pub fn record_tso_us(&self, micros: u64) {
    self.tso_us.set(micros);
  }

  /// Records the latest TiKV slow score.
  #[inline]
  pub fn record_slow_score(&self, score: f64) {
    self.tikv_slow_score.set(score);
  }

  /// Records the latest CDC resolved-timestamp lag.
  #[inline]
  pub fn record_cdc_lag_ms(&self, lag_ms: u64) {
    self.cdc_lag_ms.set(lag_ms);
  }

  /// Records the latest replication lag.
  #[inline]
  pub fn record_replication_lag_ms(&self, lag_ms: u64) {
    self.replication_lag_ms.set(lag_ms);
  }

  /// Coprocessor paging splits observed.
  #[inline]
  pub const fn paging_split_cnt(&self) -> u64 {
    self.paging_split_cnt.get()
  }

  /// Scans that skipped region buckets.
  #[inline]
  pub const fn skip_bucket_cnt(&self) -> u64 {
    self.skip_bucket_cnt.get()
  }

  /// Resolved lock transactions.
  #[inline]
  pub const fn lock_resolve_cnt(&self) -> u64 {
    self.lock_resolve_cnt.get()
  }

  /// Region retries observed.
  #[inline]
  pub const fn region_retry_cnt(&self) -> u64 {
    self.region_retry_cnt.get()
  }

  /// Latest TSO round trip in microseconds.
  #[inline]
  pub const fn tso_us(&self) -> u64 {
    self.tso_us.get()
  }

  /// Latest TiKV slow score.
  #[inline]
  pub const fn tikv_slow_score(&self) -> f64 {
    self.tikv_slow_score.get()
  }

  /// Latest CDC lag in milliseconds.
  #[inline]
  pub const fn cdc_lag_ms(&self) -> u64 {
    self.cdc_lag_ms.get()
  }

  /// Latest replication lag in milliseconds.
  #[inline]
  pub const fn replication_lag_ms(&self) -> u64 {
    self.replication_lag_ms.get()
  }

  /// Whole seconds since the worker started.
  #[inline]
  pub fn uptime_s(&self) -> u64 {
    self.started.elapsed().as_secs()
  }
}

/// Marks one connection idle again when the statement guard is dropped.
pub struct ActiveGuard<'a>(&'a RuntimeMetric);

impl Drop for ActiveGuard<'_> {
  fn drop(&mut self) {
    self.0.mark_idle();
  }
}
