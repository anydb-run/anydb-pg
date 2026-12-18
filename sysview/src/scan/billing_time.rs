//! Billing period arithmetic and hourly/daily rollups.

use super::*;

pub(super) fn daily_row(bucket: &UsageBucket) -> Row {
  vec![
    datum::int(bucket.org_id.get() as i64),
    datum::int(bucket.db_id.get() as i64),
    datum::int(sec_day(bucket.bucket_start)),
    datum::numeric_u128(bucket.storage_byte_sec),
    datum::float(bucket.cpu_ms),
    datum::float(usage::cpu_hour(bucket.cpu_ms)),
    datum::int(bucket.row_read_cnt as i64),
    datum::int(bucket.row_write_cnt as i64),
    datum::int(bucket.kv_read_byte as i64),
    datum::int(bucket.kv_write_byte as i64),
    datum::int(bucket.query_cnt as i64),
    datum::int(bucket.txn_commit_cnt as i64),
    datum::int(bucket.txn_rollback_cnt as i64),
  ]
}

pub(super) fn accumulate_bucket(acc: &mut UsageBucket, bucket: &UsageBucket) {
  acc.storage_byte_sec = acc.storage_byte_sec.saturating_add(bucket.storage_byte_sec);
  acc.cpu_ms += bucket.cpu_ms;
  acc.row_read_cnt = acc.row_read_cnt.saturating_add(bucket.row_read_cnt);
  acc.row_write_cnt = acc.row_write_cnt.saturating_add(bucket.row_write_cnt);
  acc.kv_read_byte = acc.kv_read_byte.saturating_add(bucket.kv_read_byte);
  acc.kv_write_byte = acc.kv_write_byte.saturating_add(bucket.kv_write_byte);
  acc.query_cnt = acc.query_cnt.saturating_add(bucket.query_cnt);
  acc.txn_commit_cnt = acc.txn_commit_cnt.saturating_add(bucket.txn_commit_cnt);
  acc.txn_rollback_cnt = acc.txn_rollback_cnt.saturating_add(bucket.txn_rollback_cnt);
}

pub(super) fn database_name<S: MetaSource>(source: &S, scope: Scope) -> String {
  source
    .database_by_id(scope.org, scope.db)
    .map_or_else(String::new, |db| db.name.to_string())
}

pub(super) fn database_oid<S: MetaSource>(source: &S, scope: Scope) -> u32 {
  source
    .database_by_id(scope.org, scope.db)
    .map_or(0, |db| db.pg_oid)
}

pub(super) fn org_name<S: MetaSource>(source: &S, session: &SessionAuth, org: OrgId) -> String {
  source.org_name(org).unwrap_or_else(|| {
    if org == session.org_id {
      session.org_name.clone()
    } else {
      String::new()
    }
  })
}

/// Calendar month start of `now_ts`, as Unix days.
pub(super) fn period_start_day(now_ts: i64) -> i64 {
  month_start_day(now_ts.div_euclid(86_400))
}

/// Calendar month start of `now_ts`, as microseconds since the Unix epoch.
pub(super) fn period_start_ts(now_ts: i64) -> i64 {
  period_start_day(now_ts)
    .saturating_mul(86_400)
    .saturating_mul(1_000_000)
}

/// Seconds since the Unix epoch to microseconds.
pub(super) const fn sec_micros(second: i64) -> i64 {
  second.saturating_mul(1_000_000)
}

/// Seconds since the Unix epoch to Unix days.
pub(super) const fn sec_day(second: i64) -> i64 {
  second.div_euclid(86_400)
}

/// Start of the Gregorian month containing `day` (Unix days).
pub(super) fn month_start_day(day: i64) -> i64 {
  let (year, month, _) = civil_from_days(day);
  days_from_civil(year, month, 1)
}

/// Civil date of a Unix day.
pub(super) fn civil_from_days(day: i64) -> (i64, i64, i64) {
  let z = day.saturating_add(719_468);
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let year = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day_of_month = doy - (153 * mp + 2) / 5 + 1;
  let month = if mp < 10 { mp + 3 } else { mp - 9 };
  (year + i64::from(month <= 2), month, day_of_month)
}

/// Unix day of a civil date.
pub(super) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
  let year = year - i64::from(month <= 2);
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let yoe = year - era * 400;
  let mp = if month > 2 { month - 3 } else { month + 9 };
  let doy = (153 * mp + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}
