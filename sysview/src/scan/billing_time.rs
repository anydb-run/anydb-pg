//! Billing period arithmetic and hourly/daily rollups.

use super::*;

pub(super) fn daily_row(bucket: &UsageBucket) -> Row {
  vec![
    datum::int(bucket.org_id.get() as i64),
    datum::int(bucket.db_id.get() as i64),
    datum::int(sec_day(bucket.bucket_start)),
    datum::int(bucket.storage_byte),
    datum::int(bucket.read_row_cnt as i64),
    datum::int(bucket.write_row_cnt as i64),
  ]
}

pub(super) fn accumulate_bucket(acc: &mut UsageBucket, bucket: &UsageBucket) {
  acc.storage_byte = acc.storage_byte.saturating_add(bucket.storage_byte);
  acc.read_row_cnt = acc.read_row_cnt.saturating_add(bucket.read_row_cnt);
  acc.write_row_cnt = acc.write_row_cnt.saturating_add(bucket.write_row_cnt);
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
  let clamped = day.clamp(i64::MIN + 719_468, i64::MAX - 719_468);
  let (year, month, _) = civil_date::civil_from_days(clamped);
  civil_date::days_from_civil(year, month, 1)
}
