//! PostgreSQL display helpers shared by the usage views.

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
