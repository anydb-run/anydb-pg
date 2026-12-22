//! Preloads `anydb.*` relation rows from [`KvAdminPlane`] with row-level org isolation.

use core::slice::from_ref;
use std::rc::Rc;

use anydb_admin_core::{
  AdminIdentity, DbView, KvAdminPlane, OrgAdminSpi, OrgView, UsageAdminSpi, UsageDetailRow,
  UsageManifestRow, UserAdminSpi, UserView,
  spi::{AdminScanReq, UsageDetailScanReq},
};
use anydb_base::{DatabaseId, OrgId, OwnedDatum, PgDiag, TimeoutBudget, UserId};
use anydb_exec::DataRow;
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_spi_kv::KvStore;
use anydb_pg_binder::bind_sql;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{AdminKind, RelationSpec, admin_kind_of, is_admin_view, relation_by_oid};
use anydb_plan::{
  BindContext, BoundValue, PlanId, PlanIr, PlanNode, PlanRef, RoleContext, Slot, TableFunc,
  opt::keyrange::{literal_text, strip_lossless_cast},
};
use ihash::{HashMap, HashMapExt, HashSet};

use super::{AdminRowMap, admin_err_diag, admin_identity_of};
use crate::{
  sql::{
    cron::{load_job_row_li, load_run_row_li},
    exec_bridge::BridgeCtx,
    util,
  },
  tier2::SqlRoutine,
};

mod loader;

use loader::{
  load_db_row_li, load_frozen_row_li, load_grant_row_li, load_org_row_li, load_usage_row_li,
  load_user_row_li,
};

const ADMIN_SCAN_PAGE_LIMIT: usize = 256;
/// Hard row ceiling for one unbounded relation preload.
const ADMIN_PRELOAD_MAX_ROWS: usize = 100_000;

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
struct AdminViewCollector<'a, 'b, B: KvStore + Clone + 'static> {
  ctx: &'a BridgeCtx<'b, B>,
  routine_map: &'a HashMap<String, SqlRoutine>,
  search_li: Vec<String>,
  visited_view: HashSet<u32>,
  visited_routine: HashSet<String>,
  view_li: Vec<u32>,
}

impl<'a, 'b, B: KvStore + Clone + 'static> AdminViewCollector<'a, 'b, B> {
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

/// Equality filters and a safe LIMIT upper bound pushed into one admin scan.
#[derive(Clone, Debug, Default)]
pub(super) struct AdminScanFilter {
  pub(super) org_id: Option<u64>,
  pub(super) db_id: Option<u64>,
  pub(super) user_id: Option<u64>,
  pub(super) month: Option<u32>,
  pub(super) login: Option<String>,
  pub(super) limit: Option<usize>,
  pub(super) impossible: bool,
}

fn valid_month(month: u32) -> bool {
  (100001..=999912).contains(&month) && (1..=12).contains(&(month % 100))
}

fn preload_limit_err() -> Box<PgDiag> {
  pg_error(
    "54000",
    "anydb.* scan exceeds bounded preload limit; add a predicate or LIMIT",
  )
}

fn org_err_diag(err: anydb_org::Error) -> Box<PgDiag> {
  admin_err_diag(err.into())
}

struct RowSink {
  row_li: Vec<DataRow>,
  limit: Option<usize>,
}

impl RowSink {
  fn new(limit: Option<usize>) -> Self {
    Self {
      row_li: Vec::new(),
      limit,
    }
  }

  fn cap(&self) -> usize {
    self.limit.unwrap_or(ADMIN_PRELOAD_MAX_ROWS)
  }

  fn done(&self) -> bool {
    self.limit.is_some_and(|limit| self.row_li.len() >= limit)
  }

  fn request_limit(&self) -> usize {
    let cap = self.cap();
    cap
      .saturating_sub(self.row_li.len())
      .clamp(1, ADMIN_SCAN_PAGE_LIMIT)
  }

  fn push(&mut self, row: DataRow) -> PgResult<bool> {
    if let Some(limit) = self.limit {
      if self.row_li.len() >= limit {
        return Ok(true);
      }
    } else if self.row_li.len() >= ADMIN_PRELOAD_MAX_ROWS {
      return Err(preload_limit_err());
    }
    self.row_li.push(row);
    Ok(self.done())
  }

  fn more_pages(&self) -> PgResult<bool> {
    if self.done() {
      return Ok(true);
    }
    if self.limit.is_none() && self.row_li.len() >= ADMIN_PRELOAD_MAX_ROWS {
      return Err(preload_limit_err());
    }
    Ok(false)
  }

  fn into_vec(self) -> Vec<DataRow> {
    self.row_li
  }
}

fn const_u64(plan: &PlanRef<'_>, expr: ExprId) -> Option<u64> {
  let expr = strip_lossless_cast(plan, expr)?;
  match plan.expr.node(expr)? {
    ExprNode::Int1(value) => u64::try_from(*value).ok(),
    ExprNode::Uint1(value) => Some(u64::from(*value)),
    ExprNode::Int2(value) => u64::try_from(*value).ok(),
    ExprNode::Uint2(value) => Some(u64::from(*value)),
    ExprNode::Int4(value) => u64::try_from(*value).ok(),
    ExprNode::Uint4(value) => Some(u64::from(*value)),
    ExprNode::Int8(value) => u64::try_from(*value).ok(),
    ExprNode::Uint8(value) => Some(*value),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(text) | BoundValue::Numeric(text)) => text.parse().ok(),
      _ => None,
    },
    _ => None,
  }
}

fn const_text(plan: &PlanRef<'_>, expr: ExprId) -> Option<String> {
  literal_text(plan, expr).map(str::to_owned)
}

fn resolve_scan_slot(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot_map: &[Option<usize>],
) -> Option<usize> {
  let root = strip_lossless_cast(plan, expr)?;
  match plan.expr.node(root)? {
    ExprNode::Column(slot) => slot_map.get(*slot as usize).copied().flatten(),
    _ => None,
  }
}

fn merge_value<T: PartialEq + Copy>(slot: &mut Option<T>, value: T, impossible: &mut bool) -> bool {
  match slot {
    Some(previous) if *previous != value => {
      *impossible = true;
      true
    }
    Some(_) => true,
    None => {
      *slot = Some(value);
      true
    }
  }
}

fn apply_conjunct(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot_map: &[Option<usize>],
  spec: &RelationSpec,
  filter: &mut AdminScanFilter,
) -> bool {
  let Some(ExprNode::Binary {
    op: BinaryOp::Eq,
    left,
    right,
  }) = plan.expr.node(expr)
  else {
    return false;
  };
  let (col_slot, val_expr) = if let Some(slot) = resolve_scan_slot(plan, *left, slot_map) {
    if resolve_scan_slot(plan, *right, slot_map).is_some() {
      return false;
    }
    (slot, *right)
  } else if let Some(slot) = resolve_scan_slot(plan, *right, slot_map) {
    (slot, *left)
  } else {
    return false;
  };
  let Some(col_name) = spec.col_li.get(col_slot).map(|col| col.name) else {
    return false;
  };
  match col_name {
    "org_id" => {
      let Some(value) = const_u64(plan, val_expr) else {
        return false;
      };
      if value == 0 {
        filter.impossible = true;
      }
      merge_value(&mut filter.org_id, value, &mut filter.impossible)
    }
    "db_id" => {
      let Some(value) = const_u64(plan, val_expr) else {
        return false;
      };
      if value == 0 {
        filter.impossible = true;
      }
      merge_value(&mut filter.db_id, value, &mut filter.impossible)
    }
    "user_id" => {
      let Some(value) = const_u64(plan, val_expr) else {
        return false;
      };
      if value == 0 {
        filter.impossible = true;
      }
      merge_value(&mut filter.user_id, value, &mut filter.impossible)
    }
    "month" => {
      let Some(value) = const_u64(plan, val_expr) else {
        return false;
      };
      let Ok(month) = u32::try_from(value) else {
        filter.impossible = true;
        return true;
      };
      if !valid_month(month) {
        filter.impossible = true;
      }
      merge_value(&mut filter.month, month, &mut filter.impossible)
    }
    "login" => {
      let Some(value) = const_text(plan, val_expr) else {
        return false;
      };
      if value.is_empty() {
        filter.impossible = true;
      }
      match &filter.login {
        Some(previous) if previous != &value => {
          filter.impossible = true;
          true
        }
        Some(_) => true,
        None => {
          filter.login = Some(value);
          true
        }
      }
    }
    _ => false,
  }
}

fn apply_filter_conjunct_li(
  plan: &PlanRef<'_>,
  pred: ExprId,
  slot_map: &[Option<usize>],
  spec: &RelationSpec,
  filter: &mut AdminScanFilter,
) -> bool {
  let mut covered = true;
  let mut stack = vec![pred];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => {
        if !apply_conjunct(plan, id, slot_map, spec, filter) {
          covered = false;
        }
      }
      None => covered = false,
    }
  }
  covered
}

fn single_parent(plan: &PlanRef<'_>, child: PlanId) -> Option<PlanId> {
  let mut found = None;
  for (idx, node) in plan.node_li.iter().enumerate() {
    let uses_child = match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input == child,
      PlanNode::Aggregate(agg) => agg.input == child,
      PlanNode::Window(win) => win.input == child,
      PlanNode::Join(join) => join.left == child || join.right == child,
      PlanNode::SetOp { left, right, .. } => *left == child || *right == child,
      PlanNode::Insert(ins) => ins.source_plan == Some(child),
      PlanNode::Update(upd) => plan
        .plan_ref_li
        .get(upd.from_plan_li.start as usize..upd.from_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Delete(del) => plan
        .plan_ref_li
        .get(del.using_plan_li.start as usize..del.using_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Merge(merge) => merge.source == child,
      PlanNode::Copy(copy) => copy.query == Some(child),
      PlanNode::Explain(explain) => explain.input == child,
      PlanNode::SingleRow
      | PlanNode::Scan(_)
      | PlanNode::IndexScan(_)
      | PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Values(_)
      | PlanNode::TableFunc(_)
      | PlanNode::Ddl(_) => false,
    };
    if uses_child {
      if found.is_some() {
        return None;
      }
      found = u32::try_from(idx).ok().map(PlanId);
    }
  }
  found
}

fn extract_scan_filter(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan: &anydb_plan::SysViewScanNode,
) -> Option<AdminScanFilter> {
  let spec = relation_by_oid(scan.view_id)?;
  let mut filter = AdminScanFilter::default();
  let mut slot_map: Vec<Option<usize>> = (0..scan.col_len as usize).map(Some).collect();
  let mut cur = scan_id;
  let mut seen_limit = false;
  let mut residual_below_limit = false;
  let mut limit_candidate = None;
  if let Some(scan_filter) = scan.filter
    && !apply_filter_conjunct_li(plan, scan_filter, &slot_map, spec, &mut filter)
  {
    residual_below_limit = true;
  }
  while let Some(parent_id) = single_parent(plan, cur) {
    match plan.node(parent_id)? {
      PlanNode::Filter { pred, .. } => {
        if seen_limit || !apply_filter_conjunct_li(plan, *pred, &slot_map, spec, &mut filter) {
          residual_below_limit = true;
        }
      }
      PlanNode::Project { item_li, .. } => {
        let item_slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        let mut next_map = vec![None; item_slice.len()];
        for (out_slot, item) in item_slice.iter().enumerate() {
          next_map[out_slot] = resolve_scan_slot(plan, item.expr, &slot_map);
        }
        slot_map = next_map;
      }
      PlanNode::Limit {
        limit,
        offset,
        ties,
        ..
      } => {
        if seen_limit || offset.is_some() || ties.is_some() {
          break;
        }
        let Some(limit_expr) = limit else {
          break;
        };
        let Some(raw_limit) = const_u64(plan, *limit_expr) else {
          break;
        };
        let Ok(value) = usize::try_from(raw_limit) else {
          break;
        };
        limit_candidate =
          Some(limit_candidate.map_or(value, |previous: usize| previous.min(value)));
        seen_limit = true;
      }
      _ => break,
    }
    cur = parent_id;
  }
  if cur == plan.root && !residual_below_limit {
    filter.limit = limit_candidate;
  }
  Some(filter)
}

fn collect_scan_filters(plan: &PlanRef<'_>) -> HashMap<u32, AdminScanFilter> {
  let has_indirect = plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::ViewScan(_) | PlanNode::TableFunc(_)))
    || plan.func_name_index.iter().any(|idx| {
      idx
        .and_then(|idx| plan.func_name_li.get(idx as usize))
        .is_some_and(|name| name.as_str().starts_with("__sql_udf:"))
    });
  if has_indirect {
    return HashMap::default();
  }
  let mut count: HashMap<u32, usize> = HashMap::default();
  for node in plan.node_li {
    if let PlanNode::SysViewScan(scan) = node
      && is_admin_view(scan.view_id)
    {
      *count.entry(scan.view_id).or_default() += 1;
    }
  }
  let mut out = HashMap::default();
  for (idx, node) in plan.node_li.iter().enumerate() {
    let PlanNode::SysViewScan(scan) = node else {
      continue;
    };
    if count.get(&scan.view_id).copied().unwrap_or(0) != 1 {
      continue;
    }
    let Ok(idx) = u32::try_from(idx) else {
      continue;
    };
    if let Some(filter) = extract_scan_filter(plan, PlanId(idx), scan) {
      out.insert(scan.view_id, filter);
    }
  }
  out
}

/// Lazily yields organization ids one page at a time.
///
/// A filtered or non-platform request resolves at most one org id without
/// scanning. A platform request without an org filter advances through the
/// sorted org directory one bounded page at a time, so LIMIT can stop before
/// the remaining organizations are ever read.
struct OrgIdCursor<'a, B: KvStore + Clone + 'static> {
  plane: &'a KvAdminPlane<B>,
  identity: &'a AdminIdentity,
  org_filter: Option<u64>,
  fixed: Option<Vec<u64>>,
  fixed_idx: usize,
  after: Option<u64>,
  page_li: Vec<u64>,
  page_idx: usize,
  page_done: bool,
}

impl<'a, B: KvStore + Clone + 'static> OrgIdCursor<'a, B> {
  fn new(
    plane: &'a KvAdminPlane<B>,
    identity: &'a AdminIdentity,
    org_filter: Option<u64>,
  ) -> Self {
    Self {
      plane,
      identity,
      org_filter,
      fixed: None,
      fixed_idx: 0,
      after: None,
      page_li: Vec::new(),
      page_idx: 0,
      page_done: false,
    }
  }

  async fn next(&mut self, budget: TimeoutBudget) -> PgResult<Option<u64>> {
    if self.fixed.is_none() && (self.org_filter.is_some() || !self.identity.is_platform_admin()) {
      let raw = self
        .org_filter
        .unwrap_or_else(|| self.identity.org_id.get());
      if !self.identity.is_platform_admin() && raw != self.identity.org_id.get() {
        self.fixed = Some(Vec::new());
      } else {
        let exists = self
          .plane
          .org_store()
          .get_org(OrgId::new(raw), budget)
          .await
          .map_err(org_err_diag)?
          .is_some();
        self.fixed = Some(if exists { vec![raw] } else { Vec::new() });
      }
    }
    if let Some(li) = &self.fixed {
      let out = li.get(self.fixed_idx).copied();
      if out.is_some() {
        self.fixed_idx += 1;
      }
      return Ok(out);
    }
    loop {
      if let Some(raw) = self.page_li.get(self.page_idx).copied() {
        self.page_idx += 1;
        return Ok(Some(raw));
      }
      if self.page_done {
        return Ok(None);
      }
      let page = self
        .plane
        .org_list_page(self.identity, self.after, ADMIN_SCAN_PAGE_LIMIT, budget)
        .await
        .map_err(admin_err_diag)?;
      let more = page.next.is_some();
      self.page_li.clear();
      self
        .page_li
        .extend(page.item_li.into_iter().map(|org| org.org_id));
      self.page_idx = 0;
      self.after = self.page_li.last().copied();
      self.page_done = !more;
      if self.page_li.is_empty() {
        self.page_done = true;
        return Ok(None);
      }
    }
  }
}

fn org_view_row(org: OrgView) -> DataRow {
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
}

fn db_view_row(db: DbView) -> DataRow {
  let status = db.status_str();
  vec![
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
  ]
}

fn user_view_row(user: UserView) -> DataRow {
  vec![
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
  ]
}

/// Preloads any `anydb.*` relations referenced by `plan`, enforcing role permissions.
pub(crate) async fn preload_admin_row_map<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
) -> PgResult<Option<Rc<AdminRowMap>>> {
  super::usage_snapshot::preload_usage_snapshot(ctx, plan).await?;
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
  let self_scoped = view_li.iter().all(|view_id| {
    matches!(
      admin_kind_of(*view_id),
      Some(AdminKind::CronJob | AdminKind::CronJobRunDetails)
    ) || (ctx.auth.scope == anydb_base::RoleScope::DatabaseScoped
      && matches!(admin_kind_of(*view_id), Some(AdminKind::Usage)))
  });
  if let Err(err) = identity.require_viewer()
    && !self_scoped
  {
    return Err(admin_err_diag(err));
  }
  let plane = ctx.engine.admin_plane();
  let filter_map = collect_scan_filters(plan);
  let mut map = HashMap::with_capacity(view_li.len());
  for view_id in view_li {
    let Some(kind) = admin_kind_of(view_id) else {
      continue;
    };
    let filter = filter_map.get(&view_id).cloned().unwrap_or_default();
    if filter.impossible || filter.limit == Some(0) {
      map.insert(view_id, Vec::new());
      continue;
    }
    let row_li = match kind {
      AdminKind::Org => load_org_row_li(&plane, &identity, &filter, ctx.budget).await?,
      AdminKind::AccountFrozen => {
        load_frozen_row_li(&plane, &identity, &filter, ctx.budget).await?
      }
      AdminKind::Db => load_db_row_li(&plane, &identity, &filter, ctx.budget).await?,
      AdminKind::OrgUser => load_user_row_li(&plane, &identity, &filter, ctx.budget).await?,
      AdminKind::DbGrant => load_grant_row_li(&plane, &identity, &filter, ctx.budget).await?,
      AdminKind::Usage => {
        let mut usage_filter = filter.clone();
        if ctx.auth.scope == anydb_base::RoleScope::DatabaseScoped
          && let Some(user_id) = ctx.auth.user_id
        {
          usage_filter.org_id = Some(ctx.auth.org_id.get());
          usage_filter.user_id = Some(user_id.get());
        }
        let mut row_li = load_usage_row_li(&plane, &identity, &usage_filter, ctx.budget).await?;
        if ctx.auth.scope == anydb_base::RoleScope::DatabaseScoped
          && let Some(user_id) = ctx.auth.user_id
        {
          let own_user = user_id.get() as i64;
          row_li.retain(
            |row| matches!(row.get(2), Some(OwnedDatum::Int8(value)) if *value == own_user),
          );
        }
        row_li
      }
      AdminKind::CronJob => {
        load_job_row_li(ctx.engine.kv_backend(), ctx.auth.org_id.get(), ctx.budget).await?
      }
      AdminKind::CronJobRunDetails => {
        load_run_row_li(ctx.engine.kv_backend(), ctx.auth.org_id.get(), ctx.budget).await?
      }
      kind if super::sys_rows::kind_table_id(kind).is_some() => {
        let backend = ctx.engine.kv_backend();
        super::sys_rows::load_row_li(&backend, ctx.auth.org_id.get(), kind, &filter).await?
      }
      _ => Vec::new(),
    };
    map.insert(view_id, row_li);
  }
  Ok(Some(Rc::new(map)))
}
