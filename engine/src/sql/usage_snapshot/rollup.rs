//! Tenant discovery and org/user rollup scans for usage billing views.

use core::{
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_base::{OrgId, UserId};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_rel_sys::{PrincipalRow, TenantChildRow, USAGE_ROLLUP_SCHEMA, UsageRollupRow};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec, StaticTable,
};
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, EngineId, RowCodec, RowScratch, SchemaId, TenantId,
};
use anydb_usage::{
  GRANULARITY_LIFETIME, GRANULARITY_MONTH, MonthSummary, OrgSpaceSummary, SUBJECT_TENANT,
  SUBJECT_USER, UsageCtx, UserSpaceSummary, all_colocated_range, decode_usage_rollup_row,
  month_end_hour, parse_colocated_usage_key, tenant_table_range,
};
use ihash::{HashMap, HashSet};

use super::{
  GRANULARITY_META_EXTRA, UsageSnapshotCtx, UserSummaryInput, build_org_summary,
  build_user_summary, usage_diag,
};
use crate::{sql::exec_bridge::BridgeCtx, static_rel::is_root_admin};

/// Bounded number of shard scans issued concurrently in one wave.
const SCAN_WAVE_CONCURRENCY: usize = 32;

type WaveFut<'a, T> = Pin<Box<dyn Future<Output = PgResult<T>> + 'a>>;
type UserNameRow = (u64, u64, String);

#[derive(Default)]
struct RollupSlotAcc {
  space_base: Option<UsageRollupRow>,
  space_extra: Option<UsageRollupRow>,
  month_base: Option<UsageRollupRow>,
  month_extra: Option<UsageRollupRow>,
}

async fn join_wave<'a, T>(mut fut_li: Vec<WaveFut<'a, T>>) -> PgResult<Vec<T>> {
  let mut out: Vec<Option<T>> = (0..fut_li.len()).map(|_| None).collect();
  let mut pending = fut_li.len();
  poll_fn(|cx: &mut Context<'_>| {
    for (idx, fut) in fut_li.iter_mut().enumerate() {
      if out[idx].is_some() {
        continue;
      }
      match fut.as_mut().poll(cx) {
        Poll::Ready(Ok(val)) => {
          out[idx] = Some(val);
          pending -= 1;
        }
        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
        Poll::Pending => {}
      }
    }
    if pending == 0 {
      Poll::Ready(Ok(take(&mut out).into_iter().flatten().collect()))
    } else {
      Poll::Pending
    }
  })
  .await
}

pub(super) async fn load_tenant_id_li<B: KvStore + Clone + 'static>(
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
  let mut seen: HashSet<u64> = HashSet::default();
  seen.insert(TenantId::ROOT.get());
  let mut idx = 0usize;
  while idx < out.len() {
    let end = out.len();
    let parents: Vec<TenantId> = out[idx..end].to_vec();
    idx = end;
    for chunk in parents.chunks(SCAN_WAVE_CONCURRENCY) {
      let mut fut_li: Vec<WaveFut<'_, Vec<TenantId>>> = Vec::with_capacity(chunk.len());
      let txn = &txn;
      for &parent_id in chunk {
        fut_li.push(Box::pin(async move {
          let mut scan = txn
            .scan(
              TenantChildRow::TABLE,
              &RowRange::all_in_shard(ShardKey::from_u64(parent_id.get()), usize::MAX),
            )
            .await
            .map_err(|err| pg_error("58000", err.to_string()))?;
          let mut batch = RowBatch::new();
          let mut scratch = RowScratch::new();
          let mut child_li = Vec::new();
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
              let child = TenantChildRow::decode(&decoded)
                .map_err(|err| pg_error("58000", format!("corrupt tenant child row: {err}")))?;
              let Some(cid) = TenantId::new(child.child_id) else {
                return Err(pg_error(
                  "58000",
                  "corrupt tenant child row: zero child tenant id",
                ));
              };
              child_li.push(cid);
            }
          }
          Ok(child_li)
        }));
      }
      for child_li in join_wave(fut_li).await? {
        for cid in child_li {
          if seen.insert(cid.get()) {
            out.push(cid);
          }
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

fn org_space_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> OrgSpaceSummary {
  let (meta_byte, org_meta_byte, table_cnt) = extra.map_or((0, 0, 0), |row| {
    (
      u64::try_from(row.byte_cnt.max(0)).unwrap_or(0),
      row.in_byte,
      u64::try_from(row.obj_cnt.max(0)).unwrap_or(0),
    )
  });
  OrgSpaceSummary {
    as_of_hour: base.in_byte,
    data_byte: u64::try_from(base.byte_cnt.max(0)).unwrap_or(0),
    meta_byte,
    org_meta_byte,
    db_cnt: base.req_cnt,
    table_cnt,
    obj_cnt: u64::try_from(base.obj_cnt.max(0)).unwrap_or(0),
  }
}

fn user_space_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> UserSpaceSummary {
  let (meta_byte, table_cnt) = extra.map_or((0, 0), |row| {
    (
      u64::try_from(row.byte_cnt.max(0)).unwrap_or(0),
      u64::try_from(row.obj_cnt.max(0)).unwrap_or(0),
    )
  });
  UserSpaceSummary {
    as_of_hour: base.in_byte,
    data_byte: u64::try_from(base.byte_cnt.max(0)).unwrap_or(0),
    meta_byte,
    db_cnt: base.req_cnt,
    table_cnt,
    obj_cnt: u64::try_from(base.obj_cnt.max(0)).unwrap_or(0),
  }
}

fn month_summary_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> MonthSummary {
  let (write_row_cnt, settled_until_hour) =
    extra.map_or((0, 0), |row| (row.obj_cnt as u64, row.req_cnt));
  let lo = u128::from(base.byte_cnt as u64);
  let hi = u128::from(base.obj_cnt as u64);
  MonthSummary {
    settled_until_hour,
    read_row_cnt: base.req_cnt,
    write_row_cnt,
    read_byte: base.in_byte,
    write_byte: base.out_byte,
    settled_byte_hour: lo | (hi << 64),
  }
}

fn record_rollup_slot(acc: &mut RollupSlotAcc, rollup: UsageRollupRow, month: u32) {
  let month_period = u64::from(month);
  if rollup.period_ts == 0 {
    if rollup.granularity == GRANULARITY_LIFETIME {
      acc.space_base = Some(rollup);
    } else if rollup.granularity == GRANULARITY_META_EXTRA {
      acc.space_extra = Some(rollup);
    }
  } else if rollup.period_ts == month_period {
    if rollup.granularity == GRANULARITY_MONTH {
      acc.month_base = Some(rollup);
    } else if rollup.granularity == GRANULARITY_MONTH + 1 {
      acc.month_extra = Some(rollup);
    }
  }
}

pub(super) async fn load_org_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  tenant_id_li: &[TenantId],
  month: u32,
  now_hour: u64,
) -> PgResult<()> {
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  if tenant_id_li.len() <= 1 {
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
    return Ok(());
  }

  let range = all_colocated_range();
  let engine_id = EngineId::PG.get();
  let mut acc_map: HashMap<u64, RollupSlotAcc> = HashMap::default();
  acc_map.reserve(tenant_id_li.len());
  ctx
    .store
    .scan_stream(ctx.target, &range, budget, abort, |row| {
      let Some((_, table_id, tag)) = parse_colocated_usage_key(&row.key) else {
        return Ok(());
      };
      if tag != b'r' || table_id != UsageRollupRow::TABLE {
        return Ok(());
      }
      let rollup = decode_usage_rollup_row(&row.value)?;
      if rollup.subject_kind != SUBJECT_TENANT || rollup.engine_id != engine_id {
        return Ok(());
      }
      let acc = acc_map.entry(rollup.tenant_id).or_default();
      record_rollup_slot(acc, rollup, month);
      Ok(())
    })
    .await
    .map_err(usage_diag)?;

  let until = now_hour.min(month_end_hour(month));
  for tenant in tenant_id_li {
    let org_id = OrgId::new(tenant.get());
    let acc = acc_map.remove(&tenant.get());
    let (space, month_summary) = match acc {
      Some(slot) => {
        let space = slot
          .space_base
          .as_ref()
          .map(|base| org_space_from_rollups(base, slot.space_extra.as_ref()));
        let mut month_summary = slot
          .month_base
          .as_ref()
          .map(|base| month_summary_from_rollups(base, slot.month_extra.as_ref()));
        if let Some(summary) = month_summary.as_mut() {
          summary
            .accrue_until(space.unwrap_or_default().total_byte(), until)
            .map_err(usage_diag)?;
        }
        (space, month_summary)
      }
      None => (None, None),
    };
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
) -> PgResult<HashMap<(u64, u64), String>> {
  let mut map: HashMap<(u64, u64), String> = HashMap::default();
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
  for chunk in tenant_li.chunks(SCAN_WAVE_CONCURRENCY) {
    let mut fut_li: Vec<WaveFut<'_, Vec<UserNameRow>>> = Vec::with_capacity(chunk.len());
    let txn = &txn;
    for &tenant_id in chunk {
      fut_li.push(Box::pin(async move {
        let mut scan = txn
          .scan(
            PrincipalRow::TABLE,
            &RowRange::all_in_shard(ShardKey::from_u64(tenant_id.get()), usize::MAX),
          )
          .await
          .map_err(|err| pg_error("58000", err.to_string()))?;
        let mut batch = RowBatch::new();
        let mut scratch = RowScratch::new();
        let mut user_li = Vec::new();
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
            let row = PrincipalRow::decode(&decoded)
              .map_err(|err| pg_error("58000", format!("corrupt principal row: {err}")))?;
            user_li.push((row.tenant_id, row.principal_id, row.name));
          }
        }
        Ok(user_li)
      }));
    }
    for user_li in join_wave(fut_li).await? {
      for (tid, uid, name) in user_li {
        map.insert((tid, uid), name);
      }
    }
  }
  txn
    .rollback()
    .await
    .map_err(|err| pg_error("58000", err.to_string()))?;
  Ok(map)
}

pub(super) async fn load_user_summaries<B: KvStore + Clone + 'static>(
  ctx: &mut UsageSnapshotCtx<'_, '_, B>,
  month: u32,
  now_hour: u64,
) -> PgResult<()> {
  let auth = ctx.bridge.auth;
  let db_scoped = !auth.is_superuser && !auth.is_system;
  let budget = ctx.bridge.budget;
  let abort = ctx.bridge.abort;
  if db_scoped {
    let org_id = OrgId::new(auth.tenant_id.get());
    let uid = UserId::new(auth.principal_id.get());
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
        user_name: auth.principal_name.to_string(),
        space,
        month_summary,
        now_hour,
        month,
      }));
    return Ok(());
  }

  let name_map = load_user_name_map(ctx).await?;
  if name_map.is_empty() {
    return Ok(());
  }
  let platform = is_root_admin(auth);
  let range = if platform {
    all_colocated_range()
  } else {
    tenant_table_range(auth.tenant_id.get(), &USAGE_ROLLUP_SCHEMA)
  };
  let engine_id = EngineId::PG.get();
  let mut acc_map: HashMap<(u64, u64), RollupSlotAcc> = HashMap::default();
  acc_map.reserve(name_map.len());
  ctx
    .store
    .scan_stream(ctx.target, &range, budget, abort, |row| {
      let Some((_, table_id, tag)) = parse_colocated_usage_key(&row.key) else {
        return Ok(());
      };
      if tag != b'r' || table_id != UsageRollupRow::TABLE {
        return Ok(());
      }
      let rollup = decode_usage_rollup_row(&row.value)?;
      if rollup.subject_kind != SUBJECT_USER || rollup.engine_id != engine_id {
        return Ok(());
      }
      if !platform && rollup.tenant_id != auth.tenant_id.get() {
        return Ok(());
      }
      let acc = acc_map
        .entry((rollup.tenant_id, rollup.subject_id))
        .or_default();
      record_rollup_slot(acc, rollup, month);
      Ok(())
    })
    .await
    .map_err(usage_diag)?;

  let until = now_hour.min(month_end_hour(month));
  ctx.snapshot.user_summary_li.reserve(name_map.len());
  for ((org, user_id), user_name) in name_map {
    let org_id = OrgId::new(org);
    let uid = UserId::new(user_id);
    let (space, month_summary) = match acc_map.remove(&(org, user_id)) {
      Some(slot) => {
        let space = slot
          .space_base
          .as_ref()
          .map(|base| user_space_from_rollups(base, slot.space_extra.as_ref()));
        let mut month_summary = slot
          .month_base
          .as_ref()
          .map(|base| month_summary_from_rollups(base, slot.month_extra.as_ref()));
        if let Some(summary) = month_summary.as_mut() {
          summary
            .accrue_until(space.unwrap_or_default().total_byte(), until)
            .map_err(usage_diag)?;
        }
        (space, month_summary)
      }
      None => (None, None),
    };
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
  ctx
    .snapshot
    .user_summary_li
    .sort_unstable_by_key(|row| (row.org_id.get(), row.user_id));
  Ok(())
}
