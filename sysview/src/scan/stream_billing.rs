//! Usage-view row synthesis.

use super::*;
use crate::UsageUserSummary;

pub(super) fn billing_row_li<S: MetaSource>(
  kind: BillingKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  match kind {
    BillingKind::OrgUsage => {
      let mut row_li = Vec::new();
      let mut seen = HashSet::default();
      for scope in scope_li {
        if !ctx.session.admits(scope.org, scope.db) || !seen.insert(scope.org) {
          continue;
        }
        row_li.push(org_usage_row(source, ctx, scope.org));
      }
      for summary in &ctx.usage.org_summary_li {
        if !ctx.session.admits(summary.org_id, ctx.session.db_id) || !seen.insert(summary.org_id) {
          continue;
        }
        row_li.push(org_usage_row(source, ctx, summary.org_id));
      }
      row_li
    }
    BillingKind::DatabaseUsage => scope_li
      .iter()
      .filter(|scope| ctx.session.admits(scope.org, scope.db))
      .map(|scope| database_usage_row(source, ctx, *scope))
      .collect(),
    BillingKind::UsageHourly => {
      let mut row_li = Vec::new();
      for scope in scope_li {
        if !ctx.session.admits(scope.org, scope.db) {
          continue;
        }
        for bucket in ctx
          .usage
          .bucket_li_for(&ctx.session, scope.org, scope.db, None)
        {
          row_li.push(hourly_row(bucket));
        }
      }
      row_li
    }
    BillingKind::UsageDaily => {
      let mut scope_slot = HashMap::default();
      let mut per_scope_day_li: Vec<Vec<UsageBucket>> = Vec::with_capacity(scope_li.len());
      for scope in scope_li {
        if ctx.session.admits(scope.org, scope.db) {
          scope_slot
            .entry((scope.org.get(), scope.db.get()))
            .or_insert_with(|| {
              let slot = per_scope_day_li.len();
              per_scope_day_li.push(Vec::new());
              slot
            });
        }
      }
      let mut day_index: HashMap<(usize, i64), usize> = HashMap::default();
      for bucket in &ctx.usage.bucket_li {
        if !ctx.session.admits(bucket.org_id, bucket.db_id) {
          continue;
        }
        let Some(&slot) = scope_slot.get(&(bucket.org_id.get(), bucket.db_id.get())) else {
          continue;
        };
        let day = bucket.bucket_start.div_euclid(86_400) * 86_400;
        let scope_days = &mut per_scope_day_li[slot];
        if let Some(&day_slot) = day_index.get(&(slot, day)) {
          accumulate_bucket(&mut scope_days[day_slot], bucket);
        } else {
          let mut acc = bucket.clone();
          acc.bucket_start = day;
          day_index.insert((slot, day), scope_days.len());
          scope_days.push(acc);
        }
      }
      let mut row_li = Vec::new();
      for scope_days in &per_scope_day_li {
        for bucket in scope_days {
          row_li.push(daily_row(bucket));
        }
      }
      row_li
    }
    BillingKind::Current => scope_li
      .iter()
      .filter(|scope| ctx.session.admits(scope.org, scope.db))
      .map(|scope| current_row(ctx, *scope))
      .collect(),
    BillingKind::UserUsage => user_usage_row_li(ctx),
  }
}

/// Builds one organization usage row from the O(1) materialized summary.
pub(super) fn org_usage_row<S: MetaSource>(source: &S, ctx: &SysContext, org: OrgId) -> Row {
  let summary = ctx.usage.org_summary_for(org).cloned().unwrap_or_default();
  let data_bytes = summary.data_byte;
  let meta_bytes = summary.meta_byte;
  let org_meta_bytes = summary.org_meta_byte;
  let total_bytes = summary.total_byte();
  vec![
    datum::int(org.get() as i64),
    datum::text(org_name(source, &ctx.session, org)),
    datum::int(summary.db_cnt as i64),
    datum::int(summary.table_cnt as i64),
    datum::int(data_bytes as i64),
    datum::int(data_bytes as i64),
    datum::int(meta_bytes as i64),
    datum::int(org_meta_bytes as i64),
    datum::int(total_bytes as i64),
    datum::int(summary.read_row_cnt as i64),
    datum::int(summary.write_row_cnt as i64),
    datum::int(summary.read_byte as i64),
    datum::int(summary.write_byte as i64),
    datum::int(period_start_ts(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// Builds one per-database raw usage row with that database's own name.
pub(super) fn database_usage_row<S: MetaSource>(source: &S, ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
  let (table_cnt, data_bytes, meta_bytes, total_bytes) =
    match ctx.usage.db_summary_for(scope.org, scope.db) {
      Some(summary) => (
        summary.table_cnt,
        summary.data_byte,
        summary.meta_byte,
        summary.total_byte(),
      ),
      None => {
        let live_bytes = u64::try_from(counter.storage_byte).unwrap_or(0);
        (
          source.table_count(scope.org, scope.db),
          live_bytes,
          0,
          live_bytes,
        )
      }
    };
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::text(database_name(source, scope)),
    datum::int(table_cnt as i64),
    datum::int(data_bytes as i64),
    datum::int(data_bytes as i64),
    datum::int(meta_bytes as i64),
    datum::int(total_bytes as i64),
    datum::int(counter.read_row_cnt as i64),
    datum::int(counter.write_row_cnt as i64),
    datum::int(counter.read_byte as i64),
    datum::int(counter.write_byte as i64),
    datum::int(period_start_ts(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// Builds one current-usage row from raw counters.
pub(super) fn current_row(ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
  let (data_bytes, meta_bytes, total_bytes) = match ctx.usage.db_summary_for(scope.org, scope.db) {
    Some(summary) => (summary.data_byte, summary.meta_byte, summary.total_byte()),
    None => {
      let live_bytes = u64::try_from(counter.storage_byte).unwrap_or(0);
      (live_bytes, 0, live_bytes)
    }
  };
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::int(period_start_day(ctx.now_ts)),
    datum::int(data_bytes as i64),
    datum::int(data_bytes as i64),
    datum::int(meta_bytes as i64),
    datum::int(total_bytes as i64),
    datum::int(counter.read_row_cnt as i64),
    datum::int(counter.write_row_cnt as i64),
    datum::int(counter.read_byte as i64),
    datum::int(counter.write_byte as i64),
  ]
}

/// Builds the per-user usage rows visible to the current session.
fn user_usage_row_li(ctx: &SysContext) -> Vec<Row> {
  let session = &ctx.session;
  let mut row_li = Vec::new();
  for summary in &ctx.usage.user_summary_li {
    if !session.admits(summary.org_id, session.db_id) {
      continue;
    }
    if !session.is_superuser && session.cap_mask.raw() != 0 && summary.org_id != session.org_id {
      continue;
    }
    if session.is_db_scoped()
      && session
        .user_id
        .is_some_and(|user_id| user_id != summary.user_id)
    {
      continue;
    }
    row_li.push(user_usage_row(summary, ctx.now_ts));
  }
  row_li
}

/// Real number of hours in the calendar month containing `now_ts`.
fn month_hours(now_ts: i64) -> f64 {
  let day = now_ts.div_euclid(86_400);
  let (year, month, _) = civil_date::civil_from_days(day);
  let start = civil_date::days_from_civil(year, month, 1);
  let (next_year, next_month) = if month == 12 {
    (year.saturating_add(1), 1)
  } else {
    (year, month + 1)
  };
  let end = civil_date::days_from_civil(next_year, next_month, 1);
  ((end - start) * 24) as f64
}

/// Builds one user usage row with calendar-month normalized capacity.
pub(super) fn user_usage_row(summary: &UsageUserSummary, now_ts: i64) -> Row {
  let total_bytes = summary.total_byte();
  let hours = month_hours(now_ts);
  let gb_month = summary.byte_hour as f64 / (1_000_000_000.0 * hours);
  let gib_month = summary.byte_hour as f64 / (1_073_741_824.0 * hours);
  vec![
    datum::int(summary.org_id.get() as i64),
    datum::int(summary.user_id as i64),
    datum::text(&summary.user_name),
    datum::int(summary.db_cnt as i64),
    datum::int(summary.table_cnt as i64),
    datum::int(summary.obj_cnt as i64),
    datum::int(summary.data_byte as i64),
    datum::int(summary.meta_byte as i64),
    datum::int(total_bytes as i64),
    datum::int(summary.read_row_cnt as i64),
    datum::int(summary.write_row_cnt as i64),
    datum::int(summary.read_byte as i64),
    datum::int(summary.write_byte as i64),
    datum::float(gb_month),
    datum::float(gib_month),
    datum::int(period_start_ts(now_ts)),
    datum::int(sec_micros(now_ts)),
  ]
}

pub(super) fn hourly_row(bucket: &UsageBucket) -> Row {
  vec![
    datum::int(bucket.org_id.get() as i64),
    datum::int(bucket.db_id.get() as i64),
    datum::int(sec_micros(bucket.bucket_start)),
    datum::int(bucket.storage_byte),
    datum::int(bucket.read_row_cnt as i64),
    datum::int(bucket.write_row_cnt as i64),
  ]
}
