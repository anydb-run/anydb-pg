//! Preloads `anydb.*` relation rows from [`TiKvAdminPlane`] with row-level org isolation.

use std::rc::Rc;

use anydb_admin_core::{
  AdminIdentity, BillAdminSpi, FrozenAdminSpi, GroupAdminSpi, OrgAdminSpi, OrgView, TiKvAdminPlane,
  UsageAdminSpi, UserAdminSpi,
};
use anydb_base::{OrgId, OwnedDatum, TimeoutBudget};
use anydb_exec::DataRow;
use anydb_kv::KvClient;
use anydb_pg_binder::bind_sql;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{AdminKind, admin_kind_of, is_admin_view};
use anydb_plan::{BindContext, PlanIr, PlanNode, PlanRef, RoleContext, TableFunc};
use ihash::{HashMap, HashMapExt, HashSet};

use super::{AdminRowMap, admin_err_diag, admin_identity_of};
use crate::{
  sql::{exec_bridge::BridgeCtx, util},
  tier2::SqlRoutine,
};

const ADMIN_SCAN_PAGE_LIMIT: usize = 256;

/// Returns `true` when any scan node in `plan` reads an `anydb.*` relation.
#[must_use]
pub(crate) fn has_admin_view(plan: &PlanRef<'_>) -> bool {
  plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::SysViewScan(scan) if is_admin_view(scan.view_id)))
}

/// Recursive collector of `anydb.*` relations reachable through views and SQL
/// routine bodies, so indirect queries preload every relation they read.
struct AdminViewCollector<'a, 'b, B: KvClient> {
  ctx: &'a BridgeCtx<'b, B>,
  routine_map: &'a HashMap<String, SqlRoutine>,
  search_li: Vec<String>,
  visited_view: HashSet<u32>,
  visited_routine: HashSet<String>,
  view_li: Vec<u32>,
}

impl<'a, 'b, B: KvClient> AdminViewCollector<'a, 'b, B> {
  fn new(ctx: &'a BridgeCtx<'b, B>, routine_map: &'a HashMap<String, SqlRoutine>) -> Self {
    Self {
      ctx,
      routine_map,
      search_li: util::effective_search_path(Some(ctx.guc)),
      visited_view: HashSet::default(),
      visited_routine: HashSet::default(),
      view_li: Vec::new(),
    }
  }

  fn bind_sub(&self, sql: &str) -> PgResult<Option<PlanIr>> {
    let Some(catalog) = self.ctx.catalog.as_ref() else {
      return Ok(None);
    };
    let path_ref_li: Vec<&str> = self.search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      self.ctx.auth.org_id,
      self.ctx.auth.db_id,
      self.ctx.auth.db_name.as_str(),
      self.ctx.auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: self.ctx.auth.role_id,
      is_superuser: self.ctx.auth.is_superuser,
      bypass_rls: self.ctx.bypass_rls,
      scope: self.ctx.auth.scope,
    };
    bind_sql(catalog.as_ref(), bind_ctx, role_ctx, sql)
      .map(Some)
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
  }

  fn push_admin(&mut self, view_id: u32) {
    if is_admin_view(view_id) && !self.view_li.contains(&view_id) {
      self.view_li.push(view_id);
    }
  }

  fn collect_plan(&mut self, plan: &PlanRef<'_>) -> PgResult<()> {
    for node in plan.node_li {
      match node {
        PlanNode::SysViewScan(scan) => self.push_admin(scan.view_id),
        PlanNode::ViewScan(view) => {
          if !self.visited_view.insert(view.view_id) {
            continue;
          }
          let entry = {
            let dir = self.ctx.engine.catalog.dir.borrow();
            dir
              .view_li(self.ctx.auth.org_id, self.ctx.auth.db_id)
              .find(|entry| entry.meta.view_id == view.view_id)
              .cloned()
          };
          if let Some(entry) = entry
            && !entry.materialized
            && !entry.query_sql.is_empty()
            && let Some(sub_plan) = self.bind_sub(&entry.query_sql)?
          {
            self.collect_plan(&sub_plan.as_ref())?;
          }
        }
        PlanNode::TableFunc(func) => {
          if func.func == TableFunc::ExtSrf
            && let Some(name) = func.ext_func_name.as_ref().map(|name| name.as_str())
          {
            self.collect_routine(name)?;
          }
        }
        _ => {}
      }
    }
    for name_idx in plan.func_name_index.iter() {
      let Some(name_idx) = name_idx else {
        continue;
      };
      let Some(name) = plan.func_name_li.get(*name_idx as usize) else {
        continue;
      };
      if name.as_str().starts_with("__sql_udf:") {
        self.collect_routine(name.as_str())?;
      }
    }
    Ok(())
  }

  fn collect_routine(&mut self, name: &str) -> PgResult<()> {
    if !self.visited_routine.insert(name.to_owned()) {
      return Ok(());
    }
    let Some(routine) = self.routine_map.get(name) else {
      return Ok(());
    };
    if let Some(sub_plan) = self.bind_sub(&routine.exec_body)? {
      self.collect_plan(&sub_plan.as_ref())?;
    }
    Ok(())
  }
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
        let suspended = org.suspended;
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
          OwnedDatum::Bool(suspended),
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
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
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
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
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
  let mut after: Option<Vec<u8>> = None;
  loop {
    let page = plane
      .list_frozen_page(identity, after.as_deref(), ADMIN_SCAN_PAGE_LIMIT, budget)
      .await
      .map_err(admin_err_diag)?;
    let next = page.next;
    for item in page.item_li {
      out.push(vec![
        OwnedDatum::Text(item.login.into()),
        OwnedDatum::Bool(true),
        OwnedDatum::Null,
      ]);
    }
    let Some(next) = next else {
      break;
    };
    after = Some(next);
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

async fn load_org_weight_rows<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  org_li: &[OrgView],
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut out = Vec::with_capacity(org_li.len());
  for org in org_li {
    let weight = plane
      .effective_org_weight(OrgId::new(org.org_id), budget)
      .await
      .map_err(admin_err_diag)?;
    out.push(vec![
      OwnedDatum::Int8(org.org_id as i64),
      OwnedDatum::Int4(i32::try_from(weight.get()).unwrap_or(i32::MAX)),
    ]);
  }
  Ok(out)
}

/// Preloads any `anydb.*` relations referenced by `plan`, enforcing role permissions.
pub(crate) async fn preload_admin_rows<B: KvClient + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
) -> PgResult<Option<Rc<AdminRowMap>>> {
  let routine_map: HashMap<String, SqlRoutine> = ctx
    .engine
    .tier2
    .sql_function_li(ctx.auth.org_id, ctx.auth.db_id)
    .into_iter()
    .map(|routine| (routine.runtime_key(), routine))
    .collect();
  let mut collector = AdminViewCollector::new(ctx, &routine_map);
  collector.collect_plan(plan)?;
  let view_li = collector.view_li;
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
      | AdminKind::OrgWeight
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
          AdminKind::OrgWeight => load_org_weight_rows(&plane, org_li, ctx.budget).await?,
          AdminKind::Org | AdminKind::CpuGroup | AdminKind::AccountFrozen => Vec::new(),
        }
      }
    };
    map.insert(view_id, rows);
  }
  Ok(Some(Rc::new(map)))
}
