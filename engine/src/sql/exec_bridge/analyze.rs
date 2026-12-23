//! `ANALYZE` execution over table stores.

use core::num::NonZeroU32;

use anydb_base::{DatabaseId, MetaUsageCtx, RoleId, SchemaId};
use anydb_catalog::try_handle_col;
use anydb_spi_kv::KvStore;
use anydb_spi_type::TableId as SpiTableId;
use hipstr::LocalHipStr;

use super::{prelude::*, *};
use crate::{
  engine, engine::OrgId, sql::dml_host::MIN_WORK_MEM, static_rel::check_static_table_access,
};

/// Rows sampled per range by one embedded `ANALYZE`.
pub(super) const ANALYZE_SAMPLE_ROW_CNT: NonZeroU32 = NonZeroU32::MIN.saturating_add(9_999);

/// One relation selected by `ANALYZE`, with its resolved column list.
pub(crate) struct AnalyzeTarget {
  /// Relation descriptor.
  pub meta: TableMeta,
  /// Analyzed columns in table order.
  pub column_id_li: Vec<ColId>,
}

/// Collects statistics for every `ANALYZE` target and publishes them to
/// `SYS_STATS`.
pub(crate) async fn execute_analyze<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  target_li: &[AnalyzeTarget],
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> PgResult<MetaUsageCtx> {
  // The caller merges this local context only after the auxiliary transaction
  // commits, so a failed statement never leaks metadata deltas into the engine.
  let meta_usage = MetaUsageCtx::new();
  for target in target_li {
    let handle =
      try_handle_col(&target.meta).map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let store = TableStore::new(target.meta.clone(), handle).map_err(store_diag)?;
    let plan = AnalyzePlan::column(
      target.meta.phys_table_id,
      target.column_id_li.clone(),
      ANALYZE_SAMPLE_ROW_CNT,
    );
    let mut exec = PhysExec::Analyze(Box::new(
      AnalyzeExec::new(store, Rc::clone(&txn), plan).with_meta_usage(meta_usage.clone()),
    ));
    let work_mem = engine.runtime.work_mem.max(MIN_WORK_MEM);
    let mut exec_ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(budget)
      .with_abort(abort.clone())
      .with_work_mem(work_mem)
      .with_spill_work_mem(work_mem)
      .with_spill_dir(super::ctx::exec_spill_dir())
      .with_query_tracker(super::ctx::exec_query_tracker(work_mem));
    while exec
      .next_chunk(&mut exec_ctx)
      .await
      .map_err(exec_diag)?
      .is_some()
    {}
  }
  Ok(meta_usage)
}

use anydb_plan::ConflictAction;

use crate::engine::{
  ObjAclKind, PRIV_DELETE, PRIV_INSERT, PRIV_SCHEMA_USAGE, PRIV_SELECT, PRIV_UPDATE, temp_schema_id,
};

/// Enforces AST/plan-based executor privilege guard for billing views.
pub(crate) fn check_billing_privilege(plan: &PlanIr, auth: &SessionIdentity) -> PgResult<()> {
  if auth.is_superuser || auth.is_system {
    return Ok(());
  }
  for node in PlanIr::as_ref(plan).node_li {
    if let PlanNode::SysViewScan(scan) = node
      && is_billing_view(scan.view_id)
      && !matches!(
        scan.view_id,
        anydb_pg_sysview::BILLING_USER_USAGE_OID | anydb_pg_sysview::BILLING_DATABASE_USAGE_OID
      )
    {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "billing views require the billing reader privilege",
      ));
    }
  }
  Ok(())
}

/// Checks table-level privileges for every relation touched by `plan` inside ACL-strict DBs.
pub(crate) fn check_plan_table_priv<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  plan: &PlanIr,
) -> PgResult<()> {
  check_plan_table_priv_with_transition_inner(engine, auth, catalog, plan, None, None)
}

/// Checks table privileges, exempting only the explicitly mounted transition
/// tables named by `transition`.
pub(crate) fn check_plan_table_priv_with_transition<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  plan: &PlanIr,
  transition: Option<&TransitionTableMap>,
) -> PgResult<()> {
  check_plan_table_priv_with_transition_inner(engine, auth, catalog, plan, transition, None)
}

/// Checks table privileges for one session `backend_pid`.
pub(super) fn check_plan_table_priv_with_transition_in<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  plan: &PlanIr,
  transition: Option<&TransitionTableMap>,
  backend_pid: i32,
) -> PgResult<()> {
  let pid = u32::try_from(backend_pid).ok().filter(|p| *p != 0);
  check_plan_table_priv_with_transition_inner(engine, auth, catalog, plan, transition, pid)
}

fn check_plan_table_priv_with_transition_inner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  plan: &PlanIr,
  transition: Option<&TransitionTableMap>,
  backend_pid: Option<u32>,
) -> PgResult<()> {
  if auth.is_superuser
    || !engine.catalog.acl.borrow().is_db_acl_strict(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
  {
    return Ok(());
  }
  let ctx = PrivLookupCtx {
    engine,
    auth,
    catalog,
    transition,
    backend_pid,
  };
  let plan_ref = PlanIr::as_ref(plan);
  for node in plan_ref.node_li {
    match node {
      PlanNode::Scan(scan) => {
        check_table_id_priv(&ctx, scan.table_id, PRIV_SELECT)?;
      }
      PlanNode::IndexScan(scan) => {
        check_table_id_priv(&ctx, scan.table_id, PRIV_SELECT)?;
      }
      PlanNode::ViewScan(view) => {
        check_view_select_priv_inner(engine, auth, catalog, view.view_id, backend_pid)?;
      }
      PlanNode::Insert(insert) => {
        let mut req = PRIV_INSERT;
        if let Some(oc) = insert.on_conflict.as_ref() {
          match oc.action {
            ConflictAction::Update { .. } => req |= PRIV_SELECT | PRIV_UPDATE,
            ConflictAction::Select { lock_mode, .. } => {
              req |= PRIV_SELECT;
              if lock_mode.is_some() {
                req |= PRIV_UPDATE;
              }
            }
            ConflictAction::Nothing => {}
          }
        }
        if !insert.returning_li.is_empty() {
          req |= PRIV_SELECT;
        }
        check_table_id_priv(&ctx, insert.table_id, req)?;
      }
      PlanNode::Update(update) => {
        let mut req = PRIV_UPDATE;
        if update_reads_table_col(engine, auth, &plan_ref, update) {
          req |= PRIV_SELECT;
        }
        check_table_id_priv(&ctx, update.table_id, req)?;
      }
      PlanNode::Delete(delete) => {
        let mut req = PRIV_DELETE;
        if delete.filter.is_some() || !delete.returning_li.is_empty() {
          req |= PRIV_SELECT;
        }
        check_table_id_priv(&ctx, delete.table_id, req)?;
      }
      PlanNode::Copy(copy) => {
        if let Some(table_id) = copy.table_id {
          let req = if copy.from_stdin {
            PRIV_INSERT
          } else {
            PRIV_SELECT
          };
          check_table_id_priv(&ctx, table_id, req)?;
        }
      }
      PlanNode::Merge(merge) => {
        check_table_id_priv(
          &ctx,
          merge.table_id,
          PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE,
        )?;
      }
      _ => {}
    }
  }
  Ok(())
}

/// Returns whether any expression read by `update` references a target column.
fn update_reads_table_col<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  plan: &PlanRef<'_>,
  update: &anydb_plan::UpdateNode,
) -> bool {
  let target_width = {
    let dir = engine.catalog.dir.borrow();
    dir
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        update.table_id,
      )
      .map_or(0, |entry| {
        u32::try_from(
          entry
            .meta
            .column_li
            .iter()
            .filter(|col| !col.dropped)
            .count(),
        )
        .unwrap_or(u32::MAX)
      })
  };
  if update
    .filter
    .is_some_and(|root| expr_reads_target_col(plan, root, target_width))
  {
    return true;
  }
  let start = update.assignment_li.start as usize;
  let end = update.assignment_li.end as usize;
  if let Some(assignment_li) = plan.assignment_li.get(start..end)
    && assignment_li
      .iter()
      .any(|assignment| expr_reads_target_col(plan, assignment.value, target_width))
  {
    return true;
  }
  let start = update.returning_li.start as usize;
  let end = update.returning_li.end as usize;
  plan
    .expr_ref_li
    .get(start..end)
    .is_some_and(|returning_li| {
      returning_li
        .iter()
        .any(|&expr| expr_reads_target_col(plan, expr, target_width))
    })
}

/// Returns whether `root` reads any target column slot below `target_width`.
fn expr_reads_target_col(plan: &PlanRef<'_>, root: ExprId, target_width: u32) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(slot) => {
        if *slot < target_width {
          return true;
        }
      }
      ExprNode::Param(slot) => {
        if let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize)
          && let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone())
        {
          stack.extend_from_slice(left_li);
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(arg_li) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(arg_li);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(arg_li);
        }
      }
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::SqlUdf(_) => {}
    }
  }
  false
}

struct PrivLookupCtx<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  catalog: Option<&'a EmbedCatalog>,
  transition: Option<&'a TransitionTableMap>,
  backend_pid: Option<u32>,
}

fn check_table_id_priv<B: KvStore + Clone + 'static>(
  ctx: &PrivLookupCtx<'_, B>,
  table_id: TableId,
  required: u16,
) -> PgResult<()> {
  let PrivLookupCtx {
    engine,
    auth,
    catalog,
    transition,
    backend_pid,
  } = *ctx;
  let meta = {
    let dir = engine.catalog.dir.borrow();
    dir
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        table_id,
      )
      .map(|entry| entry.meta.clone())
  };
  let Some(meta) = meta else {
    if table_id.get() <= SpiTableId::STATIC_MAX
      && let Some(schema) = engine.static_schema(table_id)
    {
      let is_write = (required & (PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE)) != 0;
      return check_static_table_access(schema, auth, is_write);
    }
    // Only a mounted trigger transition table is a legitimate scan target
    // without a catalog row; every other missing relation is a real error.
    if transition.is_some_and(|map| map.contains_key(&table_id)) {
      return Ok(());
    }
    return Err(pg_error(
      "42P01",
      format!("relation with id {} does not exist", table_id.get()),
    ));
  };
  check_one_table_priv_inner(engine, auth, catalog, &meta, required, backend_pid)
}

/// Checks whether `auth` (including inherited roles and `PUBLIC`) holds `required` on `table`.
pub(crate) fn check_one_table_priv<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  required: u16,
) -> PgResult<()> {
  check_one_table_priv_inner(engine, auth, catalog, table, required, None)
}

/// Checks table-level privileges for one session `backend_pid`.
pub(super) fn check_one_table_priv_in<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  required: u16,
  backend_pid: i32,
) -> PgResult<()> {
  let pid = u32::try_from(backend_pid).ok().filter(|p| *p != 0);
  check_one_table_priv_inner(engine, auth, catalog, table, required, pid)
}

fn check_one_table_priv_inner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  required: u16,
  backend_pid: Option<u32>,
) -> PgResult<()> {
  if auth.is_superuser
    || required == 0
    || !engine.catalog.acl.borrow().is_db_acl_strict(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
  {
    return Ok(());
  }
  let role_id_li = caller_role_li_with_public(engine, auth, catalog);
  if role_id_li.contains(&table.owner) {
    return Ok(());
  }
  check_schema_usage_priv(
    engine,
    auth,
    catalog,
    table.schema_id,
    &role_id_li,
    backend_pid,
  )?;
  let acl = engine.catalog.acl.borrow();
  let mut granted = 0_u16;
  for role_id in role_id_li {
    granted |= acl.table_priv_bits(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table.table_id,
      role_id,
    );
  }
  if (granted & required) == required {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for table {}", table.name.as_str()),
  ))
}

pub(crate) struct ObjPrivReq<'a> {
  pub(crate) kind: ObjAclKind,
  pub(crate) obj_id: u64,
  pub(crate) schema_id: SchemaId,
  pub(crate) required: u16,
  pub(crate) name: &'a str,
  pub(crate) kind_label: &'a str,
}

/// Checks `SELECT` privilege on a view or materialized view for one session `backend_pid`.
pub(super) fn check_view_select_priv_in<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  view_id: u32,
  backend_pid: i32,
) -> PgResult<()> {
  let pid = u32::try_from(backend_pid).ok().filter(|p| *p != 0);
  check_view_select_priv_inner(engine, auth, catalog, view_id, pid)
}

fn check_view_select_priv_inner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  view_id: u32,
  backend_pid: Option<u32>,
) -> PgResult<()> {
  let entry = {
    let dir = engine.catalog.dir.borrow();
    dir
      .view_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .find(|entry| entry.meta.view_id == view_id)
      .map(|entry| {
        (
          entry.meta.schema_id,
          entry.meta.name.to_string(),
          entry.materialized,
          entry.backing_table,
        )
      })
  };
  let Some((schema_id, view_name, is_mat, backing_table)) = entry else {
    return Ok(());
  };
  let kind_label = if is_mat { "materialized view" } else { "view" };
  let res = check_obj_priv(
    engine,
    auth,
    catalog,
    &ObjPrivReq {
      kind: ObjAclKind::View,
      obj_id: u64::from(view_id),
      schema_id,
      required: PRIV_SELECT,
      name: &view_name,
      kind_label,
    },
    backend_pid,
  );
  if res.is_err()
    && let Some(backing_id) = backing_table
  {
    let backing_meta = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        backing_id,
      )
      .map(|t| t.meta.clone());
    if let Some(meta) = backing_meta
      && check_one_table_priv_inner(engine, auth, catalog, &meta, PRIV_SELECT, backend_pid).is_ok()
    {
      return Ok(());
    }
  }
  res
}

pub(crate) fn check_obj_priv<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  req: &ObjPrivReq<'_>,
  backend_pid: Option<u32>,
) -> PgResult<()> {
  if auth.is_superuser
    || req.required == 0
    || !engine.catalog.acl.borrow().is_db_acl_strict(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
  {
    return Ok(());
  }
  let role_id_li = caller_role_li_with_public(engine, auth, catalog);
  let schema_owner = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      req.schema_id,
    )
    .map(|schema| schema.owner_role_id);
  let acl = engine.catalog.acl.borrow();
  let owner = acl
    .obj_owner(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      req.kind,
      req.obj_id,
    )
    .or(schema_owner);
  if owner.is_some_and(|id| role_id_li.contains(&id)) {
    return Ok(());
  }
  drop(acl);
  check_schema_usage_priv(
    engine,
    auth,
    catalog,
    req.schema_id,
    &role_id_li,
    backend_pid,
  )?;
  let acl = engine.catalog.acl.borrow();
  let mut granted = 0_u16;
  for role_id in role_id_li {
    granted |= acl.obj_priv_bits(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      req.kind,
      req.obj_id,
      role_id,
    );
  }
  if (granted & req.required) == req.required {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for {} {}", req.kind_label, req.name),
  ))
}

fn check_schema_usage_priv<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  schema_id: SchemaId,
  role_id_li: &[RoleId],
  backend_pid: Option<u32>,
) -> PgResult<()> {
  if schema_id.get() == 0 || schema_id.get() == u64::MAX {
    return Ok(());
  }
  let schema = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
    )
    .cloned();
  let Some(schema) = schema else {
    return Ok(());
  };
  if schema.name.as_str().starts_with("pg_temp_") {
    let own_temp = match backend_pid {
      Some(pid) => temp_schema_id(pid) == schema_id,
      None => catalog.is_some_and(|cat| {
        cat
          .table_li
          .iter()
          .any(|table| table.meta.schema_id == schema_id)
      }),
    };
    if own_temp {
      return Ok(());
    }
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for schema {}", schema.name),
    ));
  }
  if role_id_li.contains(&schema.owner_role_id) {
    return Ok(());
  }
  let acl = engine.catalog.acl.borrow();
  if schema.name.as_str() == "public"
    && !acl.has_obj_acl(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Schema,
      schema_id.get(),
    )
  {
    return Ok(());
  }
  let mut granted = 0_u16;
  for &role_id in role_id_li {
    granted |= acl.obj_priv_bits(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Schema,
      schema_id.get(),
      role_id,
    );
  }
  if granted & PRIV_SCHEMA_USAGE != 0 {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for schema {}", schema.name),
  ))
}

/// Test hook inserting one temporary schema owned by `owner_pid`.
#[doc(hidden)]
pub fn insert_temp_schema_for_test<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  owner_pid: u32,
) -> SchemaId {
  let schema_id = temp_schema_id(owner_pid);
  engine.catalog.dir.borrow_mut().insert_schema(
    OrgId::new(auth.tenant_id.get()),
    anydb_plan::SchemaMeta {
      schema_id,
      db_id: DatabaseId::new(auth.db_id.get()),
      name: LocalHipStr::from(format!("pg_temp_{owner_pid}")),
      owner_role_id: engine::RoleId::new(auth.principal_id.get()),
    },
  );
  schema_id
}

/// Test hook for temp-schema USAGE authorization with an explicit backend pid.
#[doc(hidden)]
pub fn check_temp_schema_usage<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  role_id_li: &[RoleId],
  backend_pid: Option<u32>,
) -> PgResult<()> {
  check_schema_usage_priv(engine, auth, None, schema_id, role_id_li, backend_pid)
}

fn caller_role_li_with_public<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
) -> Vec<RoleId> {
  engine.catalog.acl.borrow_mut().effective_role_li(
    OrgId::new(auth.tenant_id.get()),
    engine::RoleId::new(auth.principal_id.get()),
    auth.principal_name.as_ref(),
    catalog,
  )
}
