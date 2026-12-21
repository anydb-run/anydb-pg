//! Preloads materialized usage summaries for billing views.

use anydb_admin_core::{OrgAdminSpi, UserAdminSpi};
use anydb_base::{EngineKind, OrgId, UserId};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{
  BillingKind, RelSource, UsageDbSummary, UsageOrgSummary, UsageSnapshot, UsageUserSummary,
  relation_by_oid,
};
use anydb_plan::{PlanNode, PlanRef};
use anydb_usage::{
  MonthSummary, OrgSpaceSummary, TiKvUsageStore, UsageTarget, UserSpaceSummary, month_of_hour,
  month_start_hour,
};
use anydb_kv::KvClient;

use super::identity::admin_identity_of;
use crate::sql::exec_bridge::{BridgeCtx, build_usage_snapshot};

#[derive(Default)]
struct NeededViews {
  org: bool,
  user: bool,
  database: bool,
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
      BillingKind::UsageHourly | BillingKind::UsageDaily => {}
    }
  }
  needed
}

fn usage_diag(err: anydb_usage::Error) -> Box<PgDiag> {
  pg_error("58000", format!("usage summary read failed: {err}"))
}

/// Loads materialized usage summaries into `ctx.usage_snapshot` when a billing
/// view is present in the plan. Absent billing views leave the snapshot lazy.
pub(crate) async fn preload_usage_snapshot<B: KvClient + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
) -> PgResult<()> {
  let needed = needed_views(plan);
  if !needed.org && !needed.user && !needed.database {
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
  let now_hour = anydb_base::now_ms() / anydb_usage::HOUR_MS;
  let month = month_of_hour(now_hour);
  store
    .fold_sealed_hours([target], now_hour.saturating_add(1), ctx.budget, ctx.abort)
    .await
    .map_err(usage_diag)?;
  let identity = admin_identity_of(ctx.auth);
  let plane = ctx.engine.admin_plane();
  let mut snapshot =
    build_usage_snapshot(ctx.engine, ctx.auth.org_id, ctx.auth.db_id);

  let mut org_id_li = if identity.is_platform_admin() {
    load_org_id_li(&plane, &identity, ctx).await?
  } else {
    vec![ctx.auth.org_id]
  };
  if !org_id_li.contains(&ctx.auth.org_id) {
    org_id_li.push(ctx.auth.org_id);
  }
  if needed.org || needed.user {
    for org_id in &org_id_li {
      load_org_and_users(
        &store,
        target,
        *org_id,
        month,
        now_hour,
        ctx,
        &plane,
        &identity,
        needed.user,
        &mut snapshot,
      )
      .await?;
    }
  }
  if needed.database {
    load_db_summaries(&store, target, &plane, &identity, ctx, &mut snapshot).await?;
  }
  let _ = ctx.usage_snapshot.set(snapshot);
  Ok(())
}

async fn load_org_id_li<B: KvClient + Clone + 'static>(
  plane: &anydb_admin_core::TiKvAdminPlane<B>,
  identity: &anydb_admin_core::AdminIdentity,
  ctx: &BridgeCtx<'_, B>,
) -> PgResult<Vec<OrgId>> {
  let mut out = Vec::new();
  let mut after = None;
  loop {
    let page = plane
      .org_list_page(identity, after, 256, ctx.budget)
      .await
      .map_err(super::admin_err_diag)?;
    let last = page.item_li.last().map(|org| org.org_id);
    for org in page.item_li {
      out.push(OrgId::new(org.org_id));
    }
    if page.next.is_none() || last.is_none() {
      break;
    }
    after = last;
  }
  Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn load_org_and_users<B: KvClient + Clone + 'static>(
  store: &TiKvUsageStore<B>,
  target: UsageTarget,
  org_id: OrgId,
  month: u32,
  now_hour: u64,
  ctx: &BridgeCtx<'_, B>,
  plane: &anydb_admin_core::TiKvAdminPlane<B>,
  identity: &anydb_admin_core::AdminIdentity,
  need_users: bool,
  snapshot: &mut UsageSnapshot,
) -> PgResult<()> {
  let org_space = store
    .read_org_space(target, org_id, ctx.budget, ctx.abort)
    .await
    .map_err(usage_diag)?;
  let org_month = store
    .read_org_month(target, org_id, month, now_hour, ctx.budget, ctx.abort)
    .await
    .map_err(usage_diag)?;
  let org_summary = build_org_summary(org_id, org_space, org_month, now_hour, month);
  snapshot.org_summary_li.push(org_summary);
  if !need_users {
    return Ok(());
  }
  for (user_id, user_name) in user_target_li(plane, identity, org_id, ctx).await? {
    let space = store
      .read_user_space(target, org_id, user_id, ctx.budget, ctx.abort)
      .await
      .map_err(usage_diag)?;
    let user_month = store
      .read_user_month(target, org_id, user_id, month, now_hour, ctx.budget, ctx.abort)
      .await
      .map_err(usage_diag)?;
    snapshot.user_summary_li.push(build_user_summary(
      org_id, user_id, user_name, space, user_month, now_hour, month,
    ));
  }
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

#[allow(clippy::too_many_arguments)]
fn build_user_summary(
  org_id: OrgId,
  user_id: UserId,
  user_name: String,
  space: Option<UserSpaceSummary>,
  month_summary: Option<MonthSummary>,
  now_hour: u64,
  month: u32,
) -> UsageUserSummary {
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

async fn user_target_li<B: KvClient + Clone + 'static>(
  plane: &anydb_admin_core::TiKvAdminPlane<B>,
  identity: &anydb_admin_core::AdminIdentity,
  org_id: OrgId,
  ctx: &BridgeCtx<'_, B>,
) -> PgResult<Vec<(UserId, String)>> {
  if ctx.auth.scope == anydb_base::RoleScope::DatabaseScoped {
    let Some(user_id) = ctx.auth.user_id else {
      return Ok(Vec::new());
    };
    return Ok(vec![(user_id, ctx.auth.role_name.to_string())]);
  }
  let mut out = Vec::new();
  let mut after = None;
  let org_filter = (!identity.is_platform_admin()).then_some(org_id);
  loop {
    let page = plane
      .user_list_page(identity, org_filter, after, 256, ctx.budget)
      .await
      .map_err(super::admin_err_diag)?;
    let last = page.item_li.last().map(|user| user.user_id);
    for user in page.item_li {
      if user.org_id == org_id.get() {
        out.push((UserId::new(user.user_id), user.name));
      }
    }
    if page.next.is_none() || last.is_none() {
      break;
    }
    after = last;
  }
  Ok(out)
}

async fn load_db_summaries<B: KvClient + Clone + 'static>(
  store: &TiKvUsageStore<B>,
  target: UsageTarget,
  plane: &anydb_admin_core::TiKvAdminPlane<B>,
  identity: &anydb_admin_core::AdminIdentity,
  ctx: &BridgeCtx<'_, B>,
  snapshot: &mut UsageSnapshot,
) -> PgResult<()> {
  if ctx.auth.scope == anydb_base::RoleScope::DatabaseScoped {
    load_one_db_summary(store, target, ctx.auth.org_id, ctx.auth.db_id, ctx, snapshot).await?;
    return Ok(());
  }
  let mut after = None;
  let org_filter = (!identity.is_platform_admin()).then_some(ctx.auth.org_id);
  loop {
    let page = plane
      .db_list_page(identity, org_filter, after, 256, ctx.budget)
      .await
      .map_err(super::admin_err_diag)?;
    let last = page.item_li.last().map(|db| db.db_id);
    for db in page.item_li {
      load_one_db_summary(
        store,
        target,
        OrgId::new(db.org_id),
        anydb_base::DatabaseId::new(db.db_id),
        ctx,
        snapshot,
      )
      .await?;
    }
    if page.next.is_none() || last.is_none() {
      break;
    }
    after = last;
  }
  Ok(())
}

async fn load_one_db_summary<B: KvClient + Clone + 'static>(
  store: &TiKvUsageStore<B>,
  target: UsageTarget,
  org_id: OrgId,
  db_id: anydb_base::DatabaseId,
  ctx: &BridgeCtx<'_, B>,
  snapshot: &mut UsageSnapshot,
) -> PgResult<()> {
  let Some(summary) = store
    .read_db_summary(target, org_id, db_id, ctx.budget, ctx.abort)
    .await
    .map_err(usage_diag)?
  else {
    return Ok(());
  };
  snapshot.db_summary_li.push(UsageDbSummary {
    org_id,
    db_id,
    owner_user_id: summary.owner_user_id,
    as_of_hour: summary.as_of_hour,
    data_byte: summary.data_byte,
    meta_byte: summary.meta_byte,
    table_cnt: summary.table_cnt,
    obj_cnt: summary.obj_cnt,
  });
  Ok(())
}
