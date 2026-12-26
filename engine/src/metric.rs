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
