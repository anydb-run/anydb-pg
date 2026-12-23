//! Preloads materialized usage summaries for billing views using R03 `KvUsageStore`
//! and `KvRelEngine`.

use std::collections::BTreeMap;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{
  BillingKind, RelSource, UsageBucket, UsageDbSummary, UsageOrgSummary, UsageSnapshot,
  UsageUserSummary, relation_by_oid,
};
use anydb_plan::{PlanNode, PlanRef};
use anydb_rel_sys::{
  PrincipalRow, TenantChildRow, USAGE_DELTA_SCHEMA, USAGE_ROLLUP_SCHEMA, UsageDeltaRow,
  UsageRollupRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec, StaticTable,
};
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, EngineId, RowCodec, RowRef, RowScratch, SchemaId, TenantId,
};
use anydb_usage::{
  Error as UsageError, GRANULARITY_LIFETIME, HOUR_MS, KvUsageStore, MonthSummary, OrgSpaceSummary,
  SETTLE_GRACE_MS, SUBJECT_DB, UsageCtx, UsageTarget, UserSpaceSummary, all_colocated_range,
  decode_usage_delta_row, decode_usage_rollup_row, month_of_hour, month_start_hour,
  parse_colocated_usage_key, raw_delta_from_row, settleable_hour_from_ms, tenant_table_range,
};

use crate::{
  sql::exec_bridge::{BridgeCtx, build_usage_snapshot},
  static_rel::is_root_admin,
};

/// Secondary granularity slot storing metadata bytes & table count alongside lifetime rollups.
const GRANULARITY_META_EXTRA: u8 = 4;

type UsageRollupPairMap = BTreeMap<(u64, u64), (Option<UsageRollupRow>, Option<UsageRollupRow>)>;

#[derive(Default)]
struct NeededViews {
  org: bool,
  user: bool,
  database: bool,
  hourly: bool,
  daily: bool,
}

struct UsageSnapshotCtx<'a, 'b, B: KvStore + Clone + 'static> {
  store: &'a KvUsageStore<B>,
  target: UsageTarget,
  bridge: &'a BridgeCtx<'b, B>,
  snapshot: &'a mut UsageSnapshot,
}

struct UserSummaryInput {
  org_id: OrgId,
  user_id: UserId,
  user_name: String,
  space: Option<UserSpaceSummary>,
  month_summary: Option<MonthSummary>,
  now_hour: u64,
  month: u32,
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

fn usage_diag(err: UsageError) -> Box<anydb_base::PgDiag> {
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

  if needed.hourly || needed.daily {
    let mut bucket_ctx = UsageSnapshotCtx {
      store: &store,
      target,
      bridge: ctx,
      snapshot: &mut snapshot,
    };
    load_buckets(&mut bucket_ctx, month, now_hour, sealed_hour).await?;
  }
  store
    .fold_sealed_hours([target], sealed_hour, ctx.budget, ctx.abort)
    .await
    .map_err(usage_diag)?;

  let tenant_id_li = if needed.org {
    let mut ids = if is_root_admin(ctx.auth) {
      load_tenant_id_li(ctx).await?
    } else {
      vec![ctx.auth.tenant_id]
    };
    if !ids.contains(&ctx.auth.tenant_id) {
      ids.push(ctx.auth.tenant_id);
    }
    ids
  } else {
    Vec::new()
  };

  {
    let mut load_ctx = UsageSnapshotCtx {
      store: &store,
      target,
      bridge: ctx,
      snapshot: &mut snapshot,
    };
    if needed.org {
      load_org_summaries(&mut load_ctx, &tenant_id_li, month, now_hour).await?;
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

async fn load_tenant_id_li<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
) -> PgResult<Vec<TenantId>> {
  let rel = ctx.engine.rel_catalog();
  let txn = rel
    .begin(
      TenantId::ROOT,
      AnydbSpiTypeDatabaseId::new(0),
      SchemaId::new(0),
      TenantChildRow::TABLE,
    )
    .await
    .map_err(|err| pg_error("58000", err.to_string()))?;
  let mut out = vec![TenantId::ROOT];
  let mut idx = 0usize;
  let mut scratch = RowScratch::new();
  while idx < out.len() {
    let parent_id = out[idx];
    idx = idx.saturating_add(1);
    let mut scan = txn
      .scan(
        TenantChildRow::TABLE,
        &RowRange::all_in_shard(ShardKey::from_u64(parent_id.get()), usize::MAX),
      )
      .await
      .map_err(|err| pg_error("58000", err.to_string()))?;
    let mut batch = RowBatch::new();
    while scan
      .next_batch(&mut batch, 256)
      .await
      .map_err(|err| pg_error("58000", err.to_string()))?
      > 0
    {
      for raw in batch.iter() {
        let decoded = SpiRowCodec
          .decode_row(TenantChildRow::SCHEMA.col_li, raw.val, &[], &mut scratch)
          .map_err(|err| pg_error("58000", err.to_string()))?;
        let mut cids = Vec::with_capacity(decoded.len());
        let mut datums = Vec::with_capacity(decoded.len());
        for (cid, d) in decoded.iter() {
          cids.push(cid);
          datums.push(d);
        }
        if let Ok(child) = TenantChildRow::decode(&RowRef::new(&cids, &datums))
          && let Some(cid) = TenantId::new(child.child_id)
          && !out.contains(&cid)
        {
          out.push(cid);
        }
      }
    }
  }
  txn
    .rollback()
    .await
    .map_err(|err| pg_error("58000", err.to_string()))?;
  Ok(out)
}

async fn load_org_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  tenant_id_li: &[TenantId],
  month: u32,
  now_hour: u64,
) -> PgResult<()> {
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  for tenant in tenant_id_li {
    let org_id = OrgId::new(tenant.get());
    let space = ctx
      .store
      .read_org_space(ctx.target, org_id, budget, abort)
      .await
      .map_err(usage_diag)?;
    let month_summary = ctx
      .store
      .read_org_month(
        UsageCtx {
          target: ctx.target,
          org_id,
          budget,
          abort,
        },
        month,
        now_hour,
      )
      .await
      .map_err(usage_diag)?;
    ctx.snapshot.org_summary_li.push(build_org_summary(
      org_id,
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
  let auth = ctx.bridge.auth;
  if !auth.is_superuser && !auth.is_system {
    map.insert(
      (auth.tenant_id.get(), auth.principal_id.get()),
      auth.principal_name.to_string(),
    );
    return Ok(map);
  }
  let tenant_li = if is_root_admin(auth) {
    load_tenant_id_li(ctx.bridge).await?
  } else {
    vec![auth.tenant_id]
  };
  let rel = ctx.bridge.engine.rel_catalog();
  let txn = rel
    .begin(
      auth.tenant_id,
      AnydbSpiTypeDatabaseId::new(0),
      SchemaId::new(0),
      PrincipalRow::TABLE,
    )
    .await
    .map_err(|err| pg_error("58000", err.to_string()))?;
  let mut scratch = RowScratch::new();
  for tenant_id in tenant_li {
    let mut scan = txn
      .scan(
        PrincipalRow::TABLE,
        &RowRange::all_in_shard(ShardKey::from_u64(tenant_id.get()), usize::MAX),
      )
      .await
      .map_err(|err| pg_error("58000", err.to_string()))?;
    let mut batch = RowBatch::new();
    while scan
      .next_batch(&mut batch, 256)
      .await
      .map_err(|err| pg_error("58000", err.to_string()))?
      > 0
    {
      for raw in batch.iter() {
        let decoded = SpiRowCodec
          .decode_row(PrincipalRow::SCHEMA.col_li, raw.val, &[], &mut scratch)
          .map_err(|err| pg_error("58000", err.to_string()))?;
        let mut cids = Vec::with_capacity(decoded.len());
        let mut datums = Vec::with_capacity(decoded.len());
        for (cid, d) in decoded.iter() {
          cids.push(cid);
          datums.push(d);
        }
        if let Ok(row) = PrincipalRow::decode(&RowRef::new(&cids, &datums)) {
          map.insert((row.tenant_id, row.principal_id), row.name);
        }
      }
    }
  }
  txn
    .rollback()
    .await
    .map_err(|err| pg_error("58000", err.to_string()))?;
  Ok(map)
}

async fn load_user_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  month: u32,
  now_hour: u64,
) -> PgResult<()> {
  let auth = ctx.bridge.auth;
  let db_scoped = !auth.is_superuser && !auth.is_system;
  let name_map = load_user_name_map(ctx).await?;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  for ((org, user_id), user_name) in name_map {
    if db_scoped && user_id != auth.principal_id.get() {
      continue;
    }
    let org_id = OrgId::new(org);
    let uid = UserId::new(user_id);
    let space = ctx
      .store
      .read_user_space(ctx.target, org_id, uid, budget, abort)
      .await
      .map_err(usage_diag)?;
    let month_summary = ctx
      .store
      .read_user_month(
        UsageCtx {
          target: ctx.target,
          org_id,
          budget,
          abort,
        },
        uid,
        month,
        now_hour,
      )
      .await
      .map_err(usage_diag)?;
    ctx
      .snapshot
      .user_summary_li
      .push(build_user_summary(UserSummaryInput {
        org_id,
        user_id: uid,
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
  let auth = ctx.bridge.auth;
  let db_scoped = !auth.is_superuser && !auth.is_system;
  let org_scope = (!is_root_admin(auth)).then_some(auth.tenant_id);
  let single_db = db_scoped.then_some(auth.db_id);
  if let (Some(tid), Some(db_id)) = (org_scope, single_db) {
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
    return Ok(());
  }

  let range = match org_scope {
    Some(tid) => tenant_table_range(tid.get(), &USAGE_ROLLUP_SCHEMA),
    None => all_colocated_range(),
  };
  let mut acc: UsageRollupPairMap = BTreeMap::new();
  let engine_id = EngineId::PG.get();
  let store = ctx.store;
  let target = ctx.target;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  store
    .scan_stream(target, &range, budget, abort, |row| {
      let Some((_, table_id, tag)) = parse_colocated_usage_key(&row.key) else {
        return Ok(());
      };
      if tag != b'r' || table_id != UsageRollupRow::TABLE {
        return Ok(());
      }
      let rollup = decode_usage_rollup_row(&row.value)?;
      if rollup.subject_kind != SUBJECT_DB || rollup.engine_id != engine_id {
        return Ok(());
      }
      if org_scope.is_some_and(|filter| rollup.tenant_id != filter.get()) {
        return Ok(());
      }
      if single_db.is_some_and(|db_id| rollup.subject_id != db_id.get()) {
        return Ok(());
      }
      if rollup.period_ts != 0 {
        return Ok(());
      }
      let entry = acc
        .entry((rollup.tenant_id, rollup.subject_id))
        .or_insert((None, None));
      if rollup.granularity == GRANULARITY_LIFETIME {
        entry.0 = Some(rollup);
      } else if rollup.granularity == GRANULARITY_META_EXTRA {
        entry.1 = Some(rollup);
      }
      Ok(())
    })
    .await
    .map_err(usage_diag)?;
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
  Ok(())
}

async fn load_buckets<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  month: u32,
  now_hour: u64,
  sealed_hour: u64,
) -> PgResult<()> {
  let auth = ctx.bridge.auth;
  let db_scoped = !auth.is_superuser && !auth.is_system;
  let platform = is_root_admin(auth);
  let begin_hour = if platform {
    0
  } else {
    sealed_hour.min(month_start_hour(month))
  };
  let range = if platform {
    all_colocated_range()
  } else {
    tenant_table_range(auth.tenant_id.get(), &USAGE_DELTA_SCHEMA)
  };
  let engine_id = EngineId::PG.get();
  let mut map: BTreeMap<(u64, u64, u64), UsageBucket> = BTreeMap::new();
  let store = ctx.store;
  let target = ctx.target;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  store
    .scan_stream(target, &range, budget, abort, |row| {
      let Some((_, table_id, tag)) = parse_colocated_usage_key(&row.key) else {
        return Ok(());
      };
      if tag != b'r' || table_id != UsageDeltaRow::TABLE {
        return Ok(());
      }
      let delta_row = decode_usage_delta_row(&row.value)?;
      if delta_row.sealed
        || delta_row.subject_kind != SUBJECT_DB
        || delta_row.engine_id != engine_id
        || delta_row.hour_ts < begin_hour
        || delta_row.hour_ts > now_hour
      {
        return Ok(());
      }
      if !platform && delta_row.tenant_id != auth.tenant_id.get() {
        return Ok(());
      }
      if db_scoped && delta_row.subject_id != auth.db_id.get() {
        return Ok(());
      }
      let delta = raw_delta_from_row(&delta_row);
      let org_id = OrgId::new(delta_row.tenant_id);
      let bucket = map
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
