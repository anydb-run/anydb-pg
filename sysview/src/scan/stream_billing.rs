//! Usage-view row synthesis.

use super::*;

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
        row_li.push(org_usage_row(source, ctx, scope.org, scope_li));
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
      let mut row_li = Vec::new();
      for scope in scope_li {
        if !ctx.session.admits(scope.org, scope.db) {
          continue;
        }
        let mut day_bucket_li: Vec<UsageBucket> = Vec::new();
        let mut day_index = HashMap::default();
        for bucket in ctx
          .usage
          .bucket_li_for(&ctx.session, scope.org, scope.db, None)
        {
          let day = bucket.bucket_start.div_euclid(86_400) * 86_400;
          if let Some(slot) = day_index.get(&day).copied() {
            accumulate_bucket(&mut day_bucket_li[slot], bucket);
          } else {
            let mut acc = bucket.clone();
            acc.bucket_start = day;
            day_index.insert(day, day_bucket_li.len());
            day_bucket_li.push(acc);
          }
        }
        for bucket in &day_bucket_li {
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
  }
}

/// Aggregates every visible database of `org` into one raw usage row.
pub(super) fn org_usage_row<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  org: OrgId,
  scope_li: &[Scope],
) -> Row {
  let mut db_cnt = 0_i64;
  let mut table_cnt = 0_u64;
  let mut storage_byte = 0_i64;
  let mut read_row_cnt = 0_u64;
  let mut write_row_cnt = 0_u64;
  for scope in scope_li {
    if scope.org != org || !ctx.session.admits(scope.org, scope.db) {
      continue;
    }
    let counter = ctx
      .usage
      .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
    db_cnt += 1;
    table_cnt = table_cnt.saturating_add(table_count(source, scope.org, scope.db));
    storage_byte = storage_byte.saturating_add(counter.storage_byte);
    read_row_cnt = read_row_cnt.saturating_add(counter.read_row_cnt);
    write_row_cnt = write_row_cnt.saturating_add(counter.write_row_cnt);
  }
  vec![
    datum::int(org.get() as i64),
    datum::text(org_name(source, &ctx.session, org)),
    datum::int(db_cnt),
    datum::int(table_cnt as i64),
    datum::int(storage_byte),
    datum::int(read_row_cnt as i64),
    datum::int(write_row_cnt as i64),
    datum::int(period_start_ts(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// Builds one per-database raw usage row with that database's own name.
pub(super) fn database_usage_row<S: MetaSource>(source: &S, ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::text(database_name(source, scope)),
    datum::int(table_count(source, scope.org, scope.db) as i64),
    datum::int(counter.storage_byte),
    datum::int(counter.read_row_cnt as i64),
    datum::int(counter.write_row_cnt as i64),
    datum::int(period_start_ts(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// Builds one current-usage row from raw counters.
pub(super) fn current_row(ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::int(period_start_day(ctx.now_ts)),
    datum::int(counter.storage_byte),
    datum::int(counter.read_row_cnt as i64),
    datum::int(counter.write_row_cnt as i64),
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
