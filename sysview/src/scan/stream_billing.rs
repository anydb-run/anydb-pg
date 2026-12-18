//! Billing-view row synthesis.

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

/// Aggregates every visible database of `org` into one usage row.
pub(super) fn org_usage_row<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  org: OrgId,
  scope_li: &[Scope],
) -> Row {
  let now_ts = ctx.now_ts;
  let period_start = period_start_ts(now_ts);
  let mut db_cnt = 0_i64;
  let mut table_cnt = 0_u64;
  let mut storage_byte = 0_u64;
  let mut index_byte = 0_u64;
  let mut byte_sec = 0_u128;
  let mut cpu_ms = 0.0_f64;
  let mut active_ms = 0_u64;
  let mut query_cnt = 0_u64;
  let mut txn_commit_cnt = 0_u64;
  let mut txn_rollback_cnt = 0_u64;
  let mut row_read_cnt = 0_u64;
  let mut row_write_cnt = 0_u64;
  let mut kv_read_byte = 0_u64;
  let mut kv_write_byte = 0_u64;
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
    index_byte = index_byte.saturating_add(counter.index_byte);
    byte_sec = byte_sec.saturating_add(counter.carried_byte_sec(now_ts));
    cpu_ms += counter.cpu_ms;
    active_ms = active_ms.saturating_add(counter.active_ms);
    query_cnt = query_cnt.saturating_add(counter.query_cnt);
    txn_commit_cnt = txn_commit_cnt.saturating_add(counter.txn_commit_cnt);
    txn_rollback_cnt = txn_rollback_cnt.saturating_add(counter.txn_rollback_cnt);
    row_read_cnt = row_read_cnt.saturating_add(counter.row_read_cnt);
    row_write_cnt = row_write_cnt.saturating_add(counter.row_write_cnt);
    kv_read_byte = kv_read_byte.saturating_add(counter.kv_read_byte);
    kv_write_byte = kv_write_byte.saturating_add(counter.kv_write_byte);
  }
  vec![
    datum::int(org.get() as i64),
    datum::text(org_name(source, &ctx.session, org)),
    datum::int(db_cnt),
    datum::int(table_cnt as i64),
    datum::int(0),
    datum::int(storage_byte as i64),
    datum::int(index_byte as i64),
    datum::numeric_u128(byte_sec),
    datum::float(cpu_ms),
    datum::float(usage::cpu_hour(cpu_ms)),
    datum::int(active_ms as i64),
    datum::int(query_cnt as i64),
    datum::int(txn_commit_cnt as i64),
    datum::int(txn_rollback_cnt as i64),
    datum::int(row_read_cnt as i64),
    datum::int(row_write_cnt as i64),
    datum::int(kv_read_byte as i64),
    datum::int(kv_write_byte as i64),
    datum::int(period_start),
    datum::int(sec_micros(now_ts)),
  ]
}

/// Builds one per-database usage row with that database's own name.
pub(super) fn database_usage_row<S: MetaSource>(source: &S, ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
  let byte_sec = counter.carried_byte_sec(ctx.now_ts);
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::text(database_name(source, scope)),
    datum::int(table_count(source, scope.org, scope.db) as i64),
    datum::int(0),
    datum::int(counter.storage_byte as i64),
    datum::int(counter.index_byte as i64),
    datum::numeric_u128(byte_sec),
    datum::float(counter.cpu_ms),
    datum::float(usage::cpu_hour(counter.cpu_ms)),
    datum::int(counter.active_ms as i64),
    datum::int(counter.query_cnt as i64),
    datum::int(counter.txn_commit_cnt as i64),
    datum::int(counter.txn_rollback_cnt as i64),
    datum::int(counter.kv_read_byte as i64),
    datum::int(counter.kv_write_byte as i64),
    datum::int(period_start_ts(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// Builds one current-billing row using the lazy carry-forward byte-seconds.
pub(super) fn current_row(ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.org, scope.db, ctx.now_ts);
  let byte_sec = counter.carried_byte_sec(ctx.now_ts);
  vec![
    datum::int(scope.org.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::int(period_start_day(ctx.now_ts)),
    datum::int(counter.storage_byte as i64),
    datum::int(counter.index_byte as i64),
    datum::float(byte_sec as f64 / usage::BYTE_SEC_PER_GB_MONTH),
    datum::float(byte_sec as f64 / usage::BYTE_SEC_PER_GIB_MONTH),
    datum::float(counter.cpu_ms),
    datum::float(usage::cpu_hour(counter.cpu_ms)),
    datum::int(counter.row_write_cnt as i64),
    datum::int(counter.query_cnt as i64),
  ]
}

pub(super) fn hourly_row(bucket: &UsageBucket) -> Row {
  vec![
    datum::int(bucket.org_id.get() as i64),
    datum::int(bucket.db_id.get() as i64),
    datum::int(sec_micros(bucket.bucket_start)),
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
