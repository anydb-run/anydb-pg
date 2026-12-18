//! Billing arithmetic over `SYS_USAGE_*` counters.
//!
//! `storage_byte_sec` is a `u128`, so a long-lived org cannot overflow a
//! 64-bit counter. Idle databases write no empty bucket: the current logical
//! size is multiplied by the elapsed seconds when the view is read.

/// Seconds in one 30-day month used for GB-month pricing.
pub const BYTE_SEC_PER_GB_MONTH: f64 = 1_000_000_000.0 * 2_592_000.0;
/// Seconds in one 30-day month using binary gigabytes.
pub const BYTE_SEC_PER_GIB_MONTH: f64 = 1_073_741_824.0 * 2_592_000.0;

/// Byte-seconds with lazy carry-forward applied at `now_ts`.
pub fn carried_byte_sec(
  storage_byte: u64,
  rolled_byte_sec: u128,
  last_rollup_ts: i64,
  now_ts: i64,
) -> u128 {
  let elapsed = now_ts.saturating_sub(last_rollup_ts).max(0) as u128;
  rolled_byte_sec.saturating_add(u128::from(storage_byte).saturating_mul(elapsed))
}

/// CPU hour of a millisecond counter.
pub fn cpu_hour(cpu_ms: f64) -> f64 {
  cpu_ms / 3_600_000.0
}

/// PostgreSQL `pg_size_pretty` formatting.
///
/// Mirrors `dbsize.c`: each step half-rounds before shrinking the unit, so
/// `10_485_759` bytes renders as `10 MB`, not `10240 kB`.
pub fn pg_size_pretty(byte: i64) -> String {
  const UNIT_LI: [&str; 6] = ["bytes", "kB", "MB", "GB", "TB", "PB"];
  let sign = if byte < 0 { "-" } else { "" };
  let mut value = byte.unsigned_abs();
  if value < 10 * 1024 {
    return format!("{sign}{value} bytes");
  }
  let mut unit = 0_usize;
  while value >= 10 * 1024 && unit + 1 < UNIT_LI.len() {
    value = (value + 512) / 1024;
    unit += 1;
  }
  format!("{sign}{value} {}", UNIT_LI[unit])
}
