//! Preloads materialized usage summaries for billing views using R03 `KvUsageStore`
//! and `KvRelEngine`.

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{
  BillingKind, RelSource, UsageBucket, UsageDbSummary, UsageOrgSummary, UsageSnapshot,
  UsageUserSummary, relation_by_oid,
};
use anydb_plan::{PlanNode, PlanRef};
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, USAGE_ROLLUP_SCHEMA, UsageDeltaRow, UsageRollupRow};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::RelRow;
use anydb_spi_type::{EngineId, TenantId};
use anydb_usage::{
  Error as UsageError, GRANULARITY_LIFETIME, HOUR_MS, KvUsageStore, MonthSummary, OrgSpaceSummary,
  SETTLE_GRACE_MS, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, UsageRow, UsageTarget,
  UserSpaceSummary, all_colocated_range, decode_usage_delta_row, decode_usage_rollup_row,
  month_of_hour, month_start_hour, parse_colocated_usage_key, raw_delta_from_row,
  settleable_hour_from_ms, tenant_table_range,
};
use ihash::HashMap;

use crate::{
  sql::exec_bridge::{BridgeCtx, build_usage_snapshot},
  static_rel::is_root_admin,
};

mod rollup;

use rollup::{
  RollupSlotAcc, finish_org_summaries, finish_user_summaries, load_org_single, load_tenant_id_li,
  load_user_name_map, load_user_single, record_rollup_slot,
};

/// Secondary granularity slot storing metadata bytes & table count alongside lifetime rollups.
pub(super) const GRANULARITY_META_EXTRA: u8 = 4;

type UsageRollupPairMap = HashMap<(u64, u64), (Option<UsageRollupRow>, Option<UsageRollupRow>)>;

#[derive(Default)]
struct NeededViews {
  org: bool,
  user: bool,
  database: bool,
  hourly: bool,
  daily: bool,
}

pub(super) struct UsageSnapshotCtx<'a, 'b, B: KvStore + Clone + 'static> {
  pub(super) store: &'a KvUsageStore<B>,
  pub(super) target: UsageTarget,
  pub(super) bridge: &'a BridgeCtx<'b, B>,
  pub(super) snapshot: &'a mut UsageSnapshot,
}

pub(super) struct UserSummaryInput {
  pub(super) org_id: OrgId,
  pub(super) user_id: UserId,
  pub(super) user_name: String,
  pub(super) space: Option<UserSpaceSummary>,
  pub(super) month_summary: Option<MonthSummary>,
  pub(super) now_hour: u64,
  pub(super) month: u32,
}

struct UsageScanAcc {
  need_org: bool,
  need_user: bool,
  need_db: bool,
  need_bucket: bool,
  platform: bool,
  org_scope: Option<TenantId>,
  single_db: Option<anydb_spi_type::DatabaseId>,
  begin_hour: u64,
  now_hour: u64,
  month: u32,
  engine_id: u16,
  org_acc: HashMap<u64, RollupSlotAcc>,
  user_acc: HashMap<(u64, u64), RollupSlotAcc>,
  db_acc: UsageRollupPairMap,
  bucket_map: HashMap<(u64, u64, u64), UsageBucket>,
}

impl UsageScanAcc {
  fn record_row(&mut self, row: &UsageRow) -> anydb_usage::Result<()> {
    let Some((_, table_id, tag)) = parse_colocated_usage_key(&row.key) else {
      return Ok(());
    };
    if tag != b'r' {
      return Ok(());
    }
    if self.need_bucket && table_id == UsageDeltaRow::TABLE {
      self.record_bucket(row)?;
      return Ok(());
    }
    if (self.need_org || self.need_user || self.need_db) && table_id == UsageRollupRow::TABLE {
      self.record_rollup(row)?;
    }
    Ok(())
  }

  fn record_bucket(&mut self, row: &UsageRow) -> anydb_usage::Result<()> {
    let delta_row = decode_usage_delta_row(&row.value)?;
    if delta_row.sealed
      || delta_row.subject_kind != SUBJECT_DB
      || delta_row.engine_id != self.engine_id
      || delta_row.hour_ts < self.begin_hour
      || delta_row.hour_ts > self.now_hour
    {
      return Ok(());
    }
    if self
      .org_scope
      .is_some_and(|filter| delta_row.tenant_id != filter.get())
    {
      return Ok(());
    }
    if self
      .single_db
      .is_some_and(|db_id| delta_row.subject_id != db_id.get())
    {
      return Ok(());
    }
    let delta = raw_delta_from_row(&delta_row);
    let org_id = OrgId::new(delta_row.tenant_id);
    let bucket = self
      .bucket_map
      .entry((delta_row.tenant_id, delta_row.subject_id, delta_row.hour_ts))
      .or_insert_with(|| UsageBucket {
        org_id,
        db_id: DatabaseId::new(delta_row.subject_id),
        bucket_start: i64::try_from(delta_row.hour_ts)
          .unwrap_or(i64::MAX)
          .saturating_mul(3_600),
        ..UsageBucket::default()
      });
    bucket.storage_byte = bucket.storage_byte.saturating_add(delta.storage_byte_delta);
    bucket.read_row_cnt = bucket.read_row_cnt.saturating_add(delta.read_row_cnt);
    bucket.write_row_cnt = bucket.write_row_cnt.saturating_add(delta.write_row_cnt);
    Ok(())
  }

  fn record_rollup(&mut self, row: &UsageRow) -> anydb_usage::Result<()> {
    let rollup = decode_usage_rollup_row(&row.value)?;
    if rollup.engine_id != self.engine_id {
      return Ok(());
    }
    match rollup.subject_kind {
      SUBJECT_TENANT if self.need_org => {
        let acc = self.org_acc.entry(rollup.tenant_id).or_default();
        record_rollup_slot(acc, rollup, self.month);
      }
      SUBJECT_USER if self.need_user => {
        if !self.platform
          && self
            .org_scope
            .is_some_and(|filter| rollup.tenant_id != filter.get())
        {
          return Ok(());
        }
        let acc = self
          .user_acc
          .entry((rollup.tenant_id, rollup.subject_id))
          .or_default();
        record_rollup_slot(acc, rollup, self.month);
      }
      SUBJECT_DB if self.need_db => {
        if self
          .org_scope
          .is_some_and(|filter| rollup.tenant_id != filter.get())
        {
          return Ok(());
        }
        if self
          .single_db
          .is_some_and(|db_id| rollup.subject_id != db_id.get())
        {
          return Ok(());
        }
        if rollup.period_ts != 0 {
          return Ok(());
        }
        let entry = self
          .db_acc
          .entry((rollup.tenant_id, rollup.subject_id))
          .or_insert((None, None));
        if rollup.granularity == GRANULARITY_LIFETIME {
          entry.0 = Some(rollup);
        } else if rollup.granularity == GRANULARITY_META_EXTRA {
          entry.1 = Some(rollup);
        }
      }
      _ => {}
    }
    Ok(())
  }
}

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

pub(super) fn usage_diag(err: UsageError) -> Box<anydb_base::PgDiag> {
  pg_error("58000", format!("usage summary read failed: {err}"))
}

/// Loads materialized usage summaries into `ctx.usage_snapshot` when a billing
/// view is present in the plan.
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
  let target = UsageTarget::Engine(EngineId::PG);
  let now_ms = now_ms();
  let now_hour = now_ms / HOUR_MS;
  let month = month_of_hour(now_hour);
  let sealed_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS);
  let mut snapshot = build_usage_snapshot(
    ctx.engine,
    OrgId::new(ctx.auth.tenant_id.get()),
    DatabaseId::new(ctx.auth.db_id.get()),
  );

  let auth = ctx.auth;
  let db_scoped = !auth.is_superuser && !auth.is_system;
  let platform = is_root_admin(auth);
  let org_scope = (!platform).then_some(auth.tenant_id);
  let single_db = db_scoped.then_some(auth.db_id);

  // Discover tenant list at most once when org summaries or multi-user names need it.
  let tenant_id_li = if needed.org || (needed.user && !db_scoped) {
    let mut ids = if platform {
      load_tenant_id_li(ctx).await?
    } else {
      vec![auth.tenant_id]
    };
    if !ids.contains(&auth.tenant_id) {
      ids.push(auth.tenant_id);
    }
    ids
  } else {
    Vec::new()
  };

  let need_org_scan = needed.org && tenant_id_li.len() > 1;
  let user_name_map = if needed.user && !db_scoped {
    load_user_name_map(ctx, &tenant_id_li).await?
  } else {
    HashMap::default()
  };
  let need_user_scan = needed.user && !db_scoped && !user_name_map.is_empty();
  let need_db_scan = needed.database && !(org_scope.is_some() && single_db.is_some());
  let need_bucket_scan = needed.hourly || needed.daily;

  let mut load_ctx = UsageSnapshotCtx {
    store: &store,
    target,
    bridge: ctx,
    snapshot: &mut snapshot,
  };

  if needed.org && !need_org_scan {
    load_org_single(&mut load_ctx, &tenant_id_li, month, now_hour).await?;
  }
  if needed.user && db_scoped {
    load_user_single(&mut load_ctx, month, now_hour).await?;
  }
  if needed.database
    && let (Some(tid), Some(db_id)) = (org_scope, single_db)
  {
    load_db_single(&mut load_ctx, tid, db_id).await?;
  }

  let begin_hour = if platform {
    0
  } else {
    sealed_hour.min(month_start_hour(month))
  };
  let mut acc = UsageScanAcc {
    need_org: need_org_scan,
    need_user: need_user_scan,
    need_db: need_db_scan,
    need_bucket: need_bucket_scan,
    platform,
    org_scope,
    single_db,
    begin_hour,
    now_hour,
    month,
    engine_id: EngineId::PG.get(),
    org_acc: HashMap::default(),
    user_acc: HashMap::default(),
    db_acc: HashMap::default(),
    bucket_map: HashMap::default(),
  };
  if need_org_scan {
    acc.org_acc.reserve(tenant_id_li.len());
  }
  if need_user_scan {
    acc.user_acc.reserve(user_name_map.len());
  }

  let need_rollup_scan = need_org_scan || need_user_scan || need_db_scan;
  if platform {
    if need_rollup_scan || need_bucket_scan {
      let range = all_colocated_range();
      store
        .scan_stream(target, &range, ctx.budget, ctx.abort, |row| {
          acc.record_row(&row)
        })
        .await
        .map_err(usage_diag)?;
    }
  } else {
    if need_rollup_scan {
      let range = tenant_table_range(auth.tenant_id.get(), &USAGE_ROLLUP_SCHEMA);
      store
        .scan_stream(target, &range, ctx.budget, ctx.abort, |row| {
          acc.record_row(&row)
        })
        .await
        .map_err(usage_diag)?;
    }
    if need_bucket_scan {
      let range = tenant_table_range(auth.tenant_id.get(), &USAGE_DELTA_SCHEMA);
      store
        .scan_stream(target, &range, ctx.budget, ctx.abort, |row| {
          acc.record_row(&row)
        })
        .await
        .map_err(usage_diag)?;
    }
  }

  if need_org_scan {
    finish_org_summaries(&mut load_ctx, &tenant_id_li, acc.org_acc, month, now_hour)?;
  }
  if need_user_scan {
    finish_user_summaries(&mut load_ctx, user_name_map, acc.user_acc, month, now_hour)?;
  }
  if need_db_scan {
    finish_db_summaries(&mut load_ctx, acc.db_acc);
  }
  if need_bucket_scan {
    load_ctx
      .snapshot
      .bucket_li
      .extend(acc.bucket_map.into_values());
    load_ctx
      .snapshot
      .bucket_li
      .sort_unstable_by_key(|row| (row.org_id.get(), row.db_id.get(), row.bucket_start));
  }

  let _ = ctx.usage_snapshot.set(snapshot);
  Ok(())
}

async fn load_db_single<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  tid: TenantId,
  db_id: anydb_spi_type::DatabaseId,
) -> PgResult<()> {
  let org_id = OrgId::new(tid.get());
  if let Some(summary) = ctx
    .store
    .read_db_summary(
      ctx.target,
      org_id,
      DatabaseId::new(db_id.get()),
      ctx.bridge.budget,
      ctx.bridge.abort,
    )
    .await
    .map_err(usage_diag)?
  {
    ctx.snapshot.db_summary_li.push(UsageDbSummary {
      org_id,
      db_id: DatabaseId::new(db_id.get()),
      owner_user_id: summary.owner_user_id,
      as_of_hour: summary.as_of_hour,
      data_byte: summary.data_byte,
      meta_byte: summary.meta_byte,
      table_cnt: summary.table_cnt,
      obj_cnt: summary.obj_cnt,
    });
  }
  Ok(())
}

fn finish_db_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  acc: UsageRollupPairMap,
) {
  for ((org, db), (base, extra)) in acc {
    let Some(base) = base else {
      continue;
    };
    if base.out_byte != u64::MAX {
      continue;
    }
    let org_id = OrgId::new(org);
    ctx.snapshot.db_summary_li.push(UsageDbSummary {
      org_id,
      db_id: DatabaseId::new(db),
      owner_user_id: base.in_byte,
      as_of_hour: base.req_cnt,
      data_byte: u64::try_from(base.byte_cnt.max(0)).unwrap_or(0),
      meta_byte: extra
        .as_ref()
        .map_or(0, |ext| u64::try_from(ext.byte_cnt.max(0)).unwrap_or(0)),
      table_cnt: extra
        .as_ref()
        .map_or(0, |ext| u64::try_from(ext.obj_cnt.max(0)).unwrap_or(0)),
      obj_cnt: u64::try_from(base.obj_cnt.max(0)).unwrap_or(0),
    });
  }
  ctx
    .snapshot
    .db_summary_li
    .sort_unstable_by_key(|row| (row.org_id.get(), row.db_id.get()));
}

pub(super) fn build_org_summary(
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

pub(super) fn build_user_summary(input: UserSummaryInput) -> UsageUserSummary {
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
