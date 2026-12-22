//! Preloads materialized usage summaries for billing views.

use std::collections::BTreeMap;

use anydb_admin_core::{AdminIdentity, KvAdminPlane};
use anydb_base::{
  DatabaseId, EngineKind, KeyBound, KeyRange, OrgId, PgDiag, PrefixRange, RoleScope, UserId, now_ms,
};
use anydb_catalog::table_prefix_with;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_org::{SYS_ORG, UserRecord, parse_org_key, parse_user_key, user_org_prefix};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{
  BillingKind, RelSource, UsageBucket, UsageDbSummary, UsageOrgSummary, UsageSnapshot,
  UsageUserSummary, relation_by_oid,
};
use anydb_plan::{PlanNode, PlanRef};
use anydb_tuple::ID_LEN;
use anydb_usage::{
  DbSummary, Error as UsageError, HOUR_MS, KvUsageStore, MonthSummary, OrgSpaceSummary,
  SETTLE_GRACE_MS, SYS_USAGE_DB_SUMMARY, SYS_USAGE_ORG_SUMMARY, SYS_USAGE_USER_SUMMARY,
  UsageTarget, UserSpaceSummary, decode_db_summary_key, decode_org_summary_key, decode_raw_delta,
  decode_raw_hourly_key, decode_user_summary_key, month_of_hour, month_start_hour,
  raw_hour_range, settleable_hour_from_ms, table_range,
};
use ordkey::next_key;

use super::{admin_err_diag, identity::admin_identity_of};
use crate::sql::exec_bridge::{BridgeCtx, build_usage_snapshot};

#[derive(Default)]
struct NeededViews {
  org: bool,
  user: bool,
  database: bool,
  hourly: bool,
  daily: bool,
}

/// Shared state for preloading one statement's materialized usage snapshot.
struct UsageSnapshotCtx<'a, 'b, B: KvStore + Clone + 'static> {
  store: &'a KvUsageStore<B>,
  target: UsageTarget,
  plane: &'a KvAdminPlane<B>,
  identity: &'a AdminIdentity,
  bridge: &'a BridgeCtx<'b, B>,
  snapshot: &'a mut UsageSnapshot,
}

/// Inputs used to build one user billing row.
struct UserSummaryInput {
  org_id: OrgId,
  user_id: UserId,
  user_name: String,
  space: Option<UserSpaceSummary>,
  month_summary: Option<MonthSummary>,
  now_hour: u64,
  month: u32,
}

type OrgSummaryAcc = (Option<OrgSpaceSummary>, Option<MonthSummary>);

fn needed_views(plan: &PlanRef<'_>) -> NeededViews {
  let mut needed = NeededViews::default();
  for node in plan.node_li {
    let PlanNode::SysViewScan(scan) = node else {
      continue;
    };
    let Some(spec) = relation_by_oid(scan.view_id) else {
      continue;
    };
    let RelSource::Billing(kind) = spec.source else {
      continue;
    };
    match kind {
      BillingKind::OrgUsage => needed.org = true,
      BillingKind::UserUsage => needed.user = true,
      BillingKind::DatabaseUsage | BillingKind::Current => needed.database = true,
      BillingKind::UsageHourly => needed.hourly = true,
      BillingKind::UsageDaily => needed.daily = true,
    }
  }
  needed
}

fn usage_diag(err: UsageError) -> Box<PgDiag> {
  pg_error("58000", format!("usage summary read failed: {err}"))
}

fn summary_range(table_id: i64, org: Option<OrgId>) -> KeyRange {
  match org {
    Some(org) => {
      let mut prefix = table_prefix_with(table_id, ID_LEN);
      prefix.extend_from_slice(&org.get().to_be_bytes());
      KeyRange::prefix_range(&prefix)
    }
    None => table_range(table_id),
  }
}

/// Paginates one control-plane key prefix at a single snapshot timestamp.
async fn scan_control_prefix<B: KvStore + Clone + 'static>(
  plane: &KvAdminPlane<B>,
  prefix: &[u8],
  ctx: &BridgeCtx<'_, B>,
  mut on_pair: impl FnMut(&[u8], &[u8]) -> PgResult<()>,
) -> PgResult<()> {
  const PAGE_CNT: u32 = 256;
  let txn = plane
    .control()
    .begin(ctx.budget.effective_deadline())
    .await
    .map_err(|err| admin_err_diag(err.into()))?;
  let ts = txn.start_ts();
  let _ = txn.rollback().await;
  let end = PrefixRange::new(prefix).end().map(<[u8]>::to_vec);
  let mut begin = prefix.to_vec();
  loop {
    let range = match &end {
      Some(end) => KeyRange::new(&begin, end),
      None => KeyRange::with_bound(KeyBound::Included(begin.clone()), KeyBound::Unbounded),
    };
    let pair_li = plane
      .scan_range_at(range, PAGE_CNT, ts, ctx.budget)
      .await
      .map_err(admin_err_diag)?;
    let page_cnt = pair_li.len();
    let Some(last_key) = pair_li.last().map(|(key, _)| key.clone()) else {
      break;
    };
    for (key, raw) in &pair_li {
      on_pair(key, raw)?;
    }
    if page_cnt < PAGE_CNT as usize {
      break;
    }
    begin = next_key(&last_key);
    if let Some(end) = &end
      && begin.as_slice() >= end.as_slice()
    {
      break;
    }
  }
  Ok(())
}

/// Loads materialized usage summaries into `ctx.usage_snapshot` when a billing
/// view is present in the plan. Absent billing views leave the snapshot lazy.
pub(crate) async fn preload_usage_snapshot<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
) -> PgResult<()> {
  let needed = needed_views(plan);
  if !needed.org && !needed.user && !needed.database && !needed.hourly && !needed.daily {
    return Ok(());
  }
  if ctx.usage_snapshot.get().is_some() {
    return Ok(());
  }
  let store = ctx
    .engine
    .usage_store()
    .map_err(|err| pg_error("58000", format!("usage store unavailable: {err}")))?;
  let target = UsageTarget::Engine(EngineKind::Pg);
  let now_ms = now_ms();
  let now_hour = now_ms / HOUR_MS;
  let month = month_of_hour(now_hour);
  // Management reads must never seal the in-flight hour: they fold only hours
  // already covered by the shared settle grace and expose the current hour
  // through bounded read-only pending accrual instead.
  let sealed_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS);
  let identity = admin_identity_of(ctx.auth);
  let plane = ctx.engine.admin_plane();
  let mut snapshot = build_usage_snapshot(ctx.engine, ctx.auth.org_id, ctx.auth.db_id);
  // Read raw hourly buckets before folding retires sealed rows. The snapshot
  // then keeps both already-settled history and the unsealed current hour,
  // while the summaries loaded below observe the post-fold state.
  if needed.hourly || needed.daily {
    let mut bucket_ctx = UsageSnapshotCtx {
      store: &store,
      target,
      plane: &plane,
      identity: &identity,
      bridge: ctx,
      snapshot: &mut snapshot,
    };
    load_buckets(&mut bucket_ctx, month, now_hour, sealed_hour).await?;
  }
  store
    .fold_sealed_hours([target], sealed_hour, ctx.budget, ctx.abort)
    .await
    .map_err(usage_diag)?;
  let org_id_li = if needed.org {
    let mut org_id_li = if identity.is_platform_admin() {
      load_org_id_li(&plane, ctx).await?
    } else {
      vec![ctx.auth.org_id]
    };
    if !org_id_li.contains(&ctx.auth.org_id) {
      org_id_li.push(ctx.auth.org_id);
    }
    org_id_li
  } else {
    Vec::new()
  };
  {
    let mut load_ctx = UsageSnapshotCtx {
      store: &store,
      target,
      plane: &plane,
      identity: &identity,
      bridge: ctx,
      snapshot: &mut snapshot,
    };
    if needed.org {
      load_org_summaries(&mut load_ctx, &org_id_li, month, now_hour).await?;
    }
    if needed.user {
      load_user_summaries(&mut load_ctx, month, now_hour).await?;
    }
    if needed.database {
      load_db_summaries(&mut load_ctx).await?;
    }
  }
  let _ = ctx.usage_snapshot.set(snapshot);
  Ok(())
}

async fn load_org_id_li<B: KvStore + Clone + 'static>(
  plane: &KvAdminPlane<B>,
  ctx: &BridgeCtx<'_, B>,
) -> PgResult<Vec<OrgId>> {
  let mut prefix = table_prefix_with(SYS_ORG, 1);
  prefix.push(b'r');
  let mut out = Vec::new();
  scan_control_prefix(plane, &prefix, ctx, |key, _raw| {
    if let Some(org) = parse_org_key(key) {
      out.push(org);
    }
    Ok(())
  })
  .await?;
  Ok(out)
}

async fn load_org_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  org_id_li: &[OrgId],
  month: u32,
  now_hour: u64,
) -> PgResult<()> {
  if org_id_li.is_empty() {
    return Ok(());
  }
  let mut map: BTreeMap<u64, OrgSummaryAcc> = BTreeMap::new();
  for org in org_id_li {
    map.insert(org.get(), (None, None));
  }
  let range = if org_id_li.len() == 1 {
    summary_range(SYS_USAGE_ORG_SUMMARY, Some(org_id_li[0]))
  } else {
    table_range(SYS_USAGE_ORG_SUMMARY)
  };
  let store = ctx.store;
  let target = ctx.target;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  store
    .scan_stream(target, &range, budget, abort, |row| {
      let Some((org_id, row_month)) = decode_org_summary_key(&row.key) else {
        return Err(UsageError::CorruptValue);
      };
      let Some(entry) = map.get_mut(&org_id) else {
        return Ok(());
      };
      if row_month == 0 {
        entry.0 = Some(OrgSpaceSummary::decode(&row.value)?);
      } else if row_month == month {
        entry.1 = Some(MonthSummary::decode(&row.value)?);
      }
      Ok(())
    })
    .await
    .map_err(usage_diag)?;
  for (org_raw, (space, month_summary)) in map {
    ctx.snapshot.org_summary_li.push(build_org_summary(
      OrgId::new(org_raw),
      space,
      month_summary,
      now_hour,
      month,
    ));
  }
  Ok(())
}

async fn load_user_name_map<B: KvStore + Clone + 'static>(
  ctx: &UsageSnapshotCtx<'_, '_, B>,
) -> PgResult<BTreeMap<(u64, u64), String>> {
  let mut map = BTreeMap::new();
  let scope = ctx.bridge.auth.scope;
  let auth_org = ctx.bridge.auth.org_id;
  if scope == RoleScope::DatabaseScoped {
    if let Some(user_id) = ctx.bridge.auth.user_id {
      map.insert(
        (auth_org.get(), user_id.get()),
        ctx.bridge.auth.role_name.to_string(),
      );
    }
    return Ok(map);
  }
  let platform = ctx.identity.is_platform_admin();
  let prefix = if platform {
    let mut prefix = table_prefix_with(SYS_ORG, 1);
    prefix.push(b'u');
    prefix
  } else {
    user_org_prefix(auth_org)
  };
  let org_filter = (!platform).then_some(auth_org);
  scan_control_prefix(ctx.plane, &prefix, ctx.bridge, |key, raw| {
    let Some((org, user_id)) = parse_user_key(key) else {
      return Ok(());
    };
    if org_filter.is_some_and(|filter| org != filter) {
      return Ok(());
    }
    let record = UserRecord::decode(raw)
      .map_err(|err| pg_error("58000", format!("usage directory decode failed: {err}")))?;
    if record.org_id == org && record.user_id == user_id {
      map.insert((org.get(), user_id.get()), record.name.to_string());
    }
    Ok(())
  })
  .await?;
  Ok(map)
}

async fn load_user_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  month: u32,
  now_hour: u64,
) -> PgResult<()> {
  let scope = ctx.bridge.auth.scope;
  let auth_org = ctx.bridge.auth.org_id;
  let auth_user = ctx.bridge.auth.user_id;
  if scope == RoleScope::DatabaseScoped && auth_user.is_none() {
    return Ok(());
  }
  let name_map = load_user_name_map(ctx).await?;
  let mut space_map: BTreeMap<(u64, u64), UserSpaceSummary> = BTreeMap::new();
  let mut month_map: BTreeMap<(u64, u64), MonthSummary> = BTreeMap::new();
  let org_scope = (!ctx.identity.is_platform_admin()).then_some(auth_org);
  let range = summary_range(SYS_USAGE_USER_SUMMARY, org_scope);
  let store = ctx.store;
  let target = ctx.target;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  store
    .scan_stream(target, &range, budget, abort, |row| {
      let Some((org, user_id, row_month)) = decode_user_summary_key(&row.key) else {
        return Err(UsageError::CorruptValue);
      };
      if org_scope.is_some_and(|filter| org != filter.get()) {
        return Ok(());
      }
      if scope == RoleScope::DatabaseScoped
        && auth_user.is_some_and(|user| user_id != user.get())
      {
        return Ok(());
      }
      if row_month == 0 {
        space_map.insert((org, user_id), UserSpaceSummary::decode(&row.value)?);
      } else if row_month == month {
        month_map.insert((org, user_id), MonthSummary::decode(&row.value)?);
      }
      Ok(())
    })
    .await
    .map_err(usage_diag)?;
  for ((org, user_id), user_name) in name_map {
    let space = space_map.get(&(org, user_id)).copied();
    let month_summary = month_map.get(&(org, user_id)).copied();
    ctx.snapshot.user_summary_li.push(build_user_summary(UserSummaryInput {
      org_id: OrgId::new(org),
      user_id: UserId::new(user_id),
      user_name,
      space,
      month_summary,
      now_hour,
      month,
    }));
  }
  Ok(())
}

async fn load_db_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
) -> PgResult<()> {
  let scope = ctx.bridge.auth.scope;
  let auth_org = ctx.bridge.auth.org_id;
  let auth_db = ctx.bridge.auth.db_id;
  let org_scope = (!ctx.identity.is_platform_admin()).then_some(auth_org);
  let single_db = (scope == RoleScope::DatabaseScoped).then_some(auth_db);
  let range = summary_range(SYS_USAGE_DB_SUMMARY, org_scope);
  let mut map: BTreeMap<(u64, u64), UsageDbSummary> = BTreeMap::new();
  let store = ctx.store;
  let target = ctx.target;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  store
    .scan_stream(target, &range, budget, abort, |row| {
      let Some((org, db)) = decode_db_summary_key(&row.key) else {
        return Err(UsageError::CorruptValue);
      };
      if org_scope.is_some_and(|filter| org != filter.get()) {
        return Ok(());
      }
      if single_db.is_some_and(|db_id| db != db_id.get()) {
        return Ok(());
      }
      let summary = DbSummary::decode(&row.value)?;
      if summary.is_retired() {
        return Ok(());
      }
      map.insert(
        (org, db),
        UsageDbSummary {
          org_id: OrgId::new(org),
          db_id: DatabaseId::new(db),
          owner_user_id: summary.owner_user_id,
          as_of_hour: summary.as_of_hour,
          data_byte: summary.data_byte,
          meta_byte: summary.meta_byte,
          table_cnt: summary.table_cnt,
          obj_cnt: summary.obj_cnt,
        },
      );
      Ok(())
    })
    .await
    .map_err(usage_diag)?;
  ctx.snapshot.db_summary_li.extend(map.into_values());
  Ok(())
}

async fn load_buckets<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  month: u32,
  now_hour: u64,
  sealed_hour: u64,
) -> PgResult<()> {
  let scope = ctx.bridge.auth.scope;
  let auth_org = ctx.bridge.auth.org_id;
  let auth_db = ctx.bridge.auth.db_id;
  let platform = ctx.identity.is_platform_admin();
  // Raw keys are hour-first, so a non-platform scan cannot be narrowed to one
  // organization in a contiguous KV range. Bound it to the active billing
  // month, plus the single sealed boundary hour when the grace window crosses
  // into the new month.
  let range = if platform {
    raw_hour_range(0, now_hour.saturating_add(1))
  } else {
    let begin_hour = sealed_hour.min(month_start_hour(month));
    raw_hour_range(begin_hour, now_hour.saturating_add(1))
  };
  let mut map: BTreeMap<(u64, u64, u64), UsageBucket> = BTreeMap::new();
  let store = ctx.store;
  let target = ctx.target;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  store
    .scan_stream(target, &range, budget, abort, |row| {
      let Some(key) = decode_raw_hourly_key(&row.key) else {
        return Err(UsageError::CorruptValue);
      };
      if !platform && key.org_id != auth_org.get() {
        return Ok(());
      }
      if scope == RoleScope::DatabaseScoped && key.db_id != auth_db.get() {
        return Ok(());
      }
      let delta = decode_raw_delta(&row.value)?;
      let bucket = map
        .entry((key.org_id, key.db_id, key.hour))
        .or_insert_with(|| UsageBucket {
          org_id: OrgId::new(key.org_id),
          db_id: DatabaseId::new(key.db_id),
          bucket_start: i64::try_from(key.hour)
            .unwrap_or(i64::MAX)
            .saturating_mul(3_600),
          ..UsageBucket::default()
        });
      bucket.storage_byte = bucket.storage_byte.saturating_add(delta.storage_byte_delta);
      bucket.read_row_cnt = bucket.read_row_cnt.saturating_add(delta.read_row_cnt);
      bucket.write_row_cnt = bucket.write_row_cnt.saturating_add(delta.write_row_cnt);
      Ok(())
    })
    .await
    .map_err(usage_diag)?;
  ctx.snapshot.bucket_li.extend(map.into_values());
  Ok(())
}

fn build_org_summary(
  org_id: OrgId,
  space: Option<OrgSpaceSummary>,
  month_summary: Option<MonthSummary>,
  now_hour: u64,
  month: u32,
) -> UsageOrgSummary {
  let space = space.unwrap_or_default();
  let traffic = month_summary.unwrap_or_default();
  let byte_hour = if month_summary.is_some() {
    traffic.settled_byte_hour
  } else {
    u128::from(space.total_byte())
      .saturating_mul(u128::from(now_hour.saturating_sub(month_start_hour(month))))
  };
  UsageOrgSummary {
    org_id,
    as_of_hour: space.as_of_hour,
    db_cnt: space.db_cnt,
    table_cnt: space.table_cnt,
    obj_cnt: space.obj_cnt,
    data_byte: space.data_byte,
    meta_byte: space.meta_byte,
    org_meta_byte: space.org_meta_byte,
    read_row_cnt: traffic.read_row_cnt,
    write_row_cnt: traffic.write_row_cnt,
    read_byte: traffic.read_byte,
    write_byte: traffic.write_byte,
    byte_hour,
  }
}

fn build_user_summary(input: UserSummaryInput) -> UsageUserSummary {
  let UserSummaryInput {
    org_id,
    user_id,
    user_name,
    space,
    month_summary,
    now_hour,
    month,
  } = input;
  let space = space.unwrap_or_default();
  let traffic = month_summary.unwrap_or_default();
  let byte_hour = if month_summary.is_some() {
    traffic.settled_byte_hour
  } else {
    u128::from(space.total_byte())
      .saturating_mul(u128::from(now_hour.saturating_sub(month_start_hour(month))))
  };
  UsageUserSummary {
    org_id,
    user_id: user_id.get(),
    user_name,
    as_of_hour: space.as_of_hour,
    db_cnt: space.db_cnt,
    table_cnt: space.table_cnt,
    obj_cnt: space.obj_cnt,
    data_byte: space.data_byte,
    meta_byte: space.meta_byte,
    read_row_cnt: traffic.read_row_cnt,
    write_row_cnt: traffic.write_row_cnt,
    read_byte: traffic.read_byte,
    write_byte: traffic.write_byte,
    byte_hour,
  }
}
