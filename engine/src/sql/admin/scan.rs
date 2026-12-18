//! Preloads `anydb.*` relation rows from [`TiKvAdminPlane`] with row-level org isolation.

use std::rc::Rc;

use anydb_admin_core::{
  AdminIdentity, BillAdminSpi, FrozenAdminSpi, GroupAdminSpi, OrgAdminSpi, OrgView, TiKvAdminPlane,
  UsageAdminSpi, UserAdminSpi,
};
use anydb_base::{OrgId, OwnedDatum, TimeoutBudget};
use anydb_exec::DataRow;
use anydb_kv::KvClient;
use anydb_pg_proto::PgResult;
use anydb_pg_sysview::{AdminKind, admin_kind_of, is_admin_view};
use anydb_plan::{PlanNode, PlanRef};
use ihash::{HashMap, HashMapExt};

use super::{AdminRowMap, admin_err_diag, admin_identity_of};
use crate::sql::exec_bridge::BridgeCtx;

const ADMIN_SCAN_PAGE_LIMIT: usize = 256;

/// Returns `true` when any scan node in `plan` reads an `anydb.*` relation.
#[must_use]
pub(crate) fn has_admin_view(plan: &PlanRef<'_>) -> bool {
  plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::SysViewScan(scan) if is_admin_view(scan.view_id)))
}

fn collect_admin_view_li(plan: &PlanRef<'_>) -> Vec<u32> {
  let mut view_li = Vec::new();
  for node in plan.node_li {
    if let PlanNode::SysViewScan(scan) = node
      && is_admin_view(scan.view_id)
      && !view_li.contains(&scan.view_id)
    {
      view_li.push(scan.view_id);
    }
  }
  view_li
}

async fn load_org_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  budget: TimeoutBudget,
) -> PgResult<Vec<OrgView>> {
  let mut out = Vec::new();
  let mut after = None;
  loop {
    let page = plane
      .org_list_page(identity, after, ADMIN_SCAN_PAGE_LIMIT, budget)
      .await
      .map_err(admin_err_diag)?;
    let more = page.next.is_some();
    let last_id = page.item_li.last().map(|item| item.org_id);
    out.extend(page.item_li);
    if !more {
      break;
    }
    after = last_id;
    if after.is_none() {
      break;
    }
  }
  Ok(out)
}

async fn load_org_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let org_li = load_org_li(plane, identity, budget).await?;
  Ok(
    org_li
      .into_iter()
      .map(|org| {
        let status = org.status_str();
        vec![
          OwnedDatum::Int8(org.org_id as i64),
          org
            .source
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          org
            .binding
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          OwnedDatum::Text(org.name.into()),
          OwnedDatum::Text(status.into()),
        ]
      })
      .collect(),
  )
}

async fn load_db_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let oid = Some(OrgId::new(org.org_id));
    let mut after = None;
    loop {
      let page = plane
        .db_list_page(identity, oid, after, ADMIN_SCAN_PAGE_LIMIT, budget)
        .await
        .map_err(admin_err_diag)?;
      let more = page.next.is_some();
      let last_id = page.item_li.last().map(|item| item.db_id);
      for db in page.item_li {
        let status = db.status_str();
        out.push(vec![
          OwnedDatum::Int8(db.db_id as i64),
          OwnedDatum::Int8(db.org_id as i64),
          OwnedDatum::Int8(db.namespace as i64),
          OwnedDatum::Text(db.engine.as_str().into()),
          OwnedDatum::Text(db.name.into()),
          OwnedDatum::Text(status.into()),
          db.default_user
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
        ]);
      }
      if !more {
        break;
      }
      after = last_id;
      if after.is_none() {
        break;
      }
    }
  }
  Ok(out)
}

async fn load_user_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let oid = Some(OrgId::new(org.org_id));
    let mut after = None;
    loop {
      let page = plane
        .user_list_page(identity, oid, after, ADMIN_SCAN_PAGE_LIMIT, budget)
        .await
        .map_err(admin_err_diag)?;
      let more = page.next.is_some();
      let last_id = page.item_li.last().map(|item| item.user_id);
      for user in page.item_li {
        out.push(vec![
          OwnedDatum::Int8(user.user_id as i64),
          OwnedDatum::Int8(user.org_id as i64),
          OwnedDatum::Text(user.name.into()),
          OwnedDatum::Bool(user.enabled),
          OwnedDatum::Bool(user.effective),
        ]);
      }
      if !more {
        break;
      }
      after = last_id;
      if after.is_none() {
        break;
      }
    }
  }
  Ok(out)
}

async fn load_grant_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let grant_li = plane
      .db_grant_list(identity, Some(OrgId::new(org.org_id)), budget)
      .await
      .map_err(admin_err_diag)?;
    for grant in grant_li {
      out.push(vec![
        OwnedDatum::Int8(grant.org_id as i64),
        OwnedDatum::Int8(grant.db_id as i64),
        OwnedDatum::Int8(grant.user_id as i64),
      ]);
    }
  }
  Ok(out)
}

async fn load_cpu_group_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  let mut after = None;
  loop {
    let page = plane
      .list_group_page(after, ADMIN_SCAN_PAGE_LIMIT, budget)
      .await
      .map_err(admin_err_diag)?;
    let more = page.next.is_some();
    let last_id = page.item_li.last().map(|item| item.group_id);
    for group in page.item_li {
      out.push(vec![
        OwnedDatum::Int4(group.group_id as i32),
        OwnedDatum::Int4(group.cpu_ms as i32),
      ]);
    }
    if !more {
      break;
    }
    after = last_id;
    if after.is_none() {
      break;
    }
  }
  Ok(out)
}

async fn load_org_cpu_group_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let item_li = plane
      .list_org_group(identity, Some(OrgId::new(org.org_id)), budget)
      .await
      .map_err(admin_err_diag)?;
    for item in item_li {
      out.push(vec![
        OwnedDatum::Int8(item.org_id as i64),
        OwnedDatum::Int4(item.group_id as i32),
      ]);
    }
  }
  Ok(out)
}

async fn load_user_cpu_group_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let item_li = plane
      .list_user_group(identity, Some(OrgId::new(org.org_id)), None, budget)
      .await
      .map_err(admin_err_diag)?;
    for item in item_li {
      out.push(vec![
        OwnedDatum::Int8(item.org_id as i64),
        OwnedDatum::Int8(item.user_id as i64),
        OwnedDatum::Int4(item.group_id as i32),
      ]);
    }
  }
  Ok(out)
}

async fn load_frozen_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  let mut after: Option<String> = None;
  loop {
    let page = plane
      .list_frozen_page(identity, after.as_deref(), ADMIN_SCAN_PAGE_LIMIT, budget)
      .await
      .map_err(admin_err_diag)?;
    let more = page.next.is_some();
    let last_login = page.item_li.last().map(|item| item.login.clone());
    for item in page.item_li {
      out.push(vec![
        OwnedDatum::Text(item.login.into()),
        OwnedDatum::Bool(true),
      ]);
    }
    if !more {
      break;
    }
    after = last_login;
    if after.is_none() {
      break;
    }
  }
  Ok(out)
}

async fn load_usage_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let oid = Some(OrgId::new(org.org_id));
    let mut after: Option<Vec<u8>> = None;
    loop {
      let page = plane
        .scan_usage_manifest(
          identity,
          oid,
          None,
          after.as_deref(),
          ADMIN_SCAN_PAGE_LIMIT,
          budget,
        )
        .await
        .map_err(admin_err_diag)?;
      for row in page.item_li {
        let encoded =
          sonic_rs::to_string(&row.manifest).map_err(|err| admin_err_diag(err.into()))?;
        out.push(vec![
          OwnedDatum::Int8(row.org_id as i64),
          OwnedDatum::Int4(row.month as i32),
          OwnedDatum::Null,
          OwnedDatum::Text(row.field.into()),
          OwnedDatum::Text(encoded.into()),
        ]);
      }
      if page.next.is_none() {
        break;
      }
      after = page.next;
    }

    let mut detail_after: Option<Vec<u8>> = None;
    loop {
      let page = plane
        .scan_usage_detail(
          identity,
          oid,
          None,
          None,
          detail_after.as_deref(),
          ADMIN_SCAN_PAGE_LIMIT,
          budget,
        )
        .await
        .map_err(admin_err_diag)?;
      for row in page.item_li {
        let encoded = sonic_rs::to_string(&row.detail).map_err(|err| admin_err_diag(err.into()))?;
        out.push(vec![
          OwnedDatum::Int8(row.org_id as i64),
          OwnedDatum::Int4(row.month as i32),
          OwnedDatum::Int8(row.user_id as i64),
          OwnedDatum::Text(row.field.into()),
          OwnedDatum::Text(encoded.into()),
        ]);
      }
      if page.next.is_none() {
        break;
      }
      detail_after = page.next;
    }
  }
  Ok(out)
}

async fn load_bill_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let oid = Some(OrgId::new(org.org_id));
    let mut after: Option<Vec<u8>> = None;
    loop {
      let page = plane
        .scan_bill_page(
          identity,
          oid,
          None,
          after.as_deref(),
          ADMIN_SCAN_PAGE_LIMIT,
          budget,
        )
        .await
        .map_err(admin_err_diag)?;
      for row in page.item_li {
        let encoded = sonic_rs::to_string(&row.bill).map_err(|err| admin_err_diag(err.into()))?;
        out.push(vec![
          OwnedDatum::Int8(row.org_id as i64),
          OwnedDatum::Int4(row.month as i32),
          OwnedDatum::Text(row.field.into()),
          OwnedDatum::Text(encoded.into()),
        ]);
      }
      if page.next.is_none() {
        break;
      }
      after = page.next;
    }
  }
  Ok(out)
}

async fn load_payment_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::new();
  for org in org_li {
    let oid = Some(OrgId::new(org.org_id));
    let mut after: Option<Vec<u8>> = None;
    loop {
      let page = plane
        .scan_payment_page(
          identity,
          oid,
          None,
          after.as_deref(),
          ADMIN_SCAN_PAGE_LIMIT,
          budget,
        )
        .await
        .map_err(admin_err_diag)?;
      for row in page.item_li {
        let encoded =
          sonic_rs::to_string(&row.payment).map_err(|err| admin_err_diag(err.into()))?;
        out.push(vec![
          OwnedDatum::Int8(row.org_id as i64),
          OwnedDatum::Int4(row.month as i32),
          OwnedDatum::Text(row.transaction.into()),
          OwnedDatum::Text(encoded.into()),
        ]);
      }
      if page.next.is_none() {
        break;
      }
      after = page.next;
    }
  }
  Ok(out)
}

/// Preloads any `anydb.*` relations referenced by `plan`, enforcing role permissions.
pub(crate) async fn preload_admin_rows<B: KvClient + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
) -> PgResult<Option<Rc<AdminRowMap>>> {
  let view_li = collect_admin_view_li(plan);
  if view_li.is_empty() {
    return Ok(None);
  }
  let identity = admin_identity_of(ctx.auth);
  identity.require_viewer().map_err(admin_err_diag)?;
  let plane = ctx.engine.admin_plane();
  let mut org_li_cache: Option<Vec<OrgView>> = None;
  let mut map = HashMap::with_capacity(view_li.len());
  for view_id in view_li {
    let Some(kind) = admin_kind_of(view_id) else {
      continue;
    };
    let rows = match kind {
      AdminKind::Org => load_org_rows(&plane, &identity, ctx.budget).await?,
      AdminKind::CpuGroup => load_cpu_group_rows(&plane, ctx.budget).await?,
      AdminKind::AccountFrozen => load_frozen_rows(&plane, &identity, ctx.budget).await?,
      AdminKind::Db
      | AdminKind::OrgUser
      | AdminKind::DbGrant
      | AdminKind::OrgCpuGroup
      | AdminKind::UserCpuGroup
      | AdminKind::Usage
      | AdminKind::Bill
      | AdminKind::Payment => {
        if org_li_cache.is_none() {
          org_li_cache = Some(load_org_li(&plane, &identity, ctx.budget).await?);
        }
        let org_li = org_li_cache.as_deref().unwrap_or(&[]);
        match kind {
          AdminKind::Db => load_db_rows(&plane, &identity, org_li, ctx.budget).await?,
          AdminKind::OrgUser => load_user_rows(&plane, &identity, org_li, ctx.budget).await?,
          AdminKind::DbGrant => load_grant_rows(&plane, &identity, org_li, ctx.budget).await?,
          AdminKind::OrgCpuGroup => {
            load_org_cpu_group_rows(&plane, &identity, org_li, ctx.budget).await?
          }
          AdminKind::UserCpuGroup => {
            load_user_cpu_group_rows(&plane, &identity, org_li, ctx.budget).await?
          }
          AdminKind::Usage => load_usage_rows(&plane, &identity, org_li, ctx.budget).await?,
          AdminKind::Bill => load_bill_rows(&plane, &identity, org_li, ctx.budget).await?,
          AdminKind::Payment => load_payment_rows(&plane, &identity, org_li, ctx.budget).await?,
          AdminKind::Org | AdminKind::CpuGroup | AdminKind::AccountFrozen => Vec::new(),
        }
      }
    };
    map.insert(view_id, rows);
  }
  Ok(Some(Rc::new(map)))
}
