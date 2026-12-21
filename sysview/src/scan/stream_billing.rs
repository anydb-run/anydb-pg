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
    BillingKind::UserUsage => user_usage_row_li(ctx),
  }
}

/// Builds one organization usage row from the O(1) materialized summary.
pub(super) fn org_usage_row<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  org: OrgId,
  scope_li: &[Scope],
) -> Row {
  let summary = ctx.usage.org_summary_for(org).cloned();
  let (
    db_cnt,
    table_cnt,
    data_bytes,
    meta_bytes,
    org_meta_bytes,
    total_bytes,
    read_row_cnt,
    write_row_cnt,
    read_bytes,
    write_bytes,
  ) = if let Some(summary) = summary {
    (
      summary.db_cnt,
      summary.table_cnt,
      summary.data_byte,
      summary.meta_byte,
      summary.org_meta_byte,
      summary.total_byte(),
      summary.read_row_cnt,
      summary.write_row_cnt,
      summary.read_byte,
      summary.write_byte,
    )
  } else {
    let legacy = legacy_org_usage(source, ctx, org, scope_li);
    (
      legacy.0,
      legacy.1,
      u64::try_from(legacy.2).unwrap_or(0),
      0,
      0,
      u64::try_from(legacy.2).unwrap_or(0),
      legacy.3,
      legacy.4,
      0,
      0,
    )
  };
  vec![
    datum::int(org.get() as i64),
    datum::text(org_name(source, &ctx.session, org)),
    datum::int(db_cnt as i64),
    datum::int(table_cnt as i64),
    datum::int(total_bytes as i64),
    datum::int(data_bytes as i64),
    datum::int(meta_bytes as i64),
    datum::int(org_meta_bytes as i64),
    datum::int(total_bytes as i64),
    datum::int(read_row_cnt as i64),
    datum::int(write_row_cnt as i64),
    datum::int(read_bytes as i64),
    datum::int(write_bytes as i64),
    datum::int(period_start_ts(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// Legacy snapshot aggregation kept for snapshots without materialized rows.
fn legacy_org_usage<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  org: OrgId,
  _scope_li: &[Scope],
) -> (u64, u64, i64, u64, u64) {
  let mut db_cnt = 0_u64;
  let mut table_cnt = 0_u64;
  let mut storage_byte = 0_i64;
  let mut read_row_cnt = 0_u64;
  let mut write_row_cnt = 0_u64;
  let mut seen = HashSet::default();
  for counter in &ctx.usage.current_li {
    if counter.org_id != org
      || !ctx.session.admits(org, counter.db_id)
      || !seen.insert(counter.db_id)
    {
      continue;
    }
    db_cnt = db_cnt.saturating_add(1);
    table_cnt = table_cnt.saturating_add(table_count(source, org, counter.db_id));
    storage_byte = storage_byte.saturating_add(counter.storage_byte);
    read_row_cnt = read_row_cnt.saturating_add(counter.read_row_cnt);
    write_row_cnt = write_row_cnt.saturating_add(counter.write_row_cnt);
  }
  (db_cnt, table_cnt, storage_byte, read_row_cnt, write_row_cnt)
}

/// Builds one per-database raw usage row with that database's own name.
pub(super) fn database_usage_row<S: MetaSource>(source: &S, ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
  let summary = ctx.usage.db_summary_for(scope.org, scope.db);
  let (table_cnt, data_bytes, meta_bytes, total_bytes) = match summary {
    Some(summary) => (
      summary.table_cnt,
      summary.data_byte,
      summary.meta_byte,
      summary.total_byte(),
    ),
    None => (
      table_count(source, scope.org, scope.db),
      u64::try_from(counter.storage_byte).unwrap_or(0),
      0,
      u64::try_from(counter.storage_byte).unwrap_or(0),
    ),
  };
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::text(database_name(source, scope)),
    datum::int(table_cnt as i64),
    datum::int(counter.storage_byte),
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
  let summary = ctx.usage.db_summary_for(scope.org, scope.db);
  let (data_bytes, meta_bytes, total_bytes) = match summary {
    Some(summary) => (
      summary.data_byte,
      summary.meta_byte,
      summary.total_byte(),
    ),
    None => (
      u64::try_from(counter.storage_byte).unwrap_or(0),
      0,
      u64::try_from(counter.storage_byte).unwrap_or(0),
    ),
  };
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::int(period_start_day(ctx.now_ts)),
    datum::int(total_bytes as i64),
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
  const HOURS_PER_MONTH: f64 = 720.0;
  let session = &ctx.session;
  let mut row_li = Vec::new();
  for summary in &ctx.usage.user_summary_li {
    if !session.admits(summary.org_id, session.db_id) {
      continue;
    }
    if session.scope == RoleScope::OrgAdmin && summary.org_id != session.org_id {
      continue;
    }
    if session.scope == RoleScope::DatabaseScoped
      && session.user_id.is_some_and(|user_id| user_id != summary.user_id)
    {
      continue;
    }
    let total_bytes = summary.total_byte();
    let gb_month = summary.byte_hour as f64 / (1_000_000_000.0 * HOURS_PER_MONTH);
    let gib_month = summary.byte_hour as f64 / (1_073_741_824.0 * HOURS_PER_MONTH);
    row_li.push(vec![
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
      datum::int(period_start_ts(ctx.now_ts)),
      datum::int(sec_micros(ctx.now_ts)),
    ]);
  }
  row_li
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
