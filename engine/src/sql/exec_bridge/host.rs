//! System-view and plugin hosts built from session state.

use core::{cell::RefCell, time::Duration};

use anydb_base::DatabaseId;
use anydb_pg_plpgsql::ParamMode;
use anydb_pg_sysview::{
  ActivityMeta, AdvisoryRemote, BackendSignal, ClusterRuntime, ClusterSource, DefaultAclMeta,
  ReplicationMeta,
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::TenantId;

use super::{prelude::*, *};
use crate::{
  engine::{EngineCtx, ObjAclKind, PgRoleRecord, SysViewSnapKey},
  pl_host::{UdfHook, build_udf_def},
  tier2::{execute_grantee_li, pl_ret_oid_cached},
};

impl<B: KvStore + Clone + 'static> BridgeCtx<'_, B> {
  pub fn sys_context(&self, now_ts: i64) -> SysContext {
    let org_id = OrgId::new(self.auth.tenant_id.get());
    let role_id = RoleId::new(self.auth.principal_id.get());
    let cap_mask = if self.auth.is_superuser || self.auth.is_system {
      CapMask::from_raw(CAP_TENANT_ADMIN)
    } else {
      CapMask::from_raw(0)
    };
    let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
      org_id,
      DatabaseId::new(self.auth.db_id.get()),
      role_id,
      self.auth.db_name.as_ref(),
      self.auth.tenant_name.as_ref(),
      self.auth.principal_name.as_ref(),
    )
    .with_cap_mask(cap_mask)
    .with_superuser(self.auth.is_superuser)
    .with_login_user(self.login_role_name);
    let mut base = SysContext::new(sys_auth, now_ts, self.backend_pid);
    for (key, value) in self.guc {
      if let Some(entry) = base
        .setting_li
        .iter_mut()
        .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
      {
        entry.1 = value.clone();
      } else {
        base.setting_li.push((key.clone(), value.clone()));
      }
    }
    let role_member_li = self.catalog.as_deref().map_or_else(Vec::new, |catalog| {
      catalog
        .role_member_li
        .iter()
        .map(|(grant, member)| (grant.to_string(), member.to_string()))
        .collect()
    });
    let usage = self
      .usage_snapshot
      .get_or_init(|| {
        build_usage_snapshot(self.engine, org_id, DatabaseId::new(self.auth.db_id.get()))
      })
      .clone();
    base
      .with_listening_channel_li(self.listening_channel_li.clone())
      .with_guc_sink(Rc::clone(&self.guc_update_li))
      .with_role_member_li(role_member_li)
      .with_usage(usage)
      .with_advisory_remote(Rc::new(AdvisoryRemote::new()))
      .with_sequence(Rc::clone(&self.sequence))
  }

  /// Budget applied to one blocking advisory wait.
  pub(crate) fn advisory_budget(&self) -> TimeoutBudget {
    if self.lock_timeout_ms == 0 {
      self.budget
    } else {
      let deadline = Instant::now().checked_add(Duration::from_millis(self.lock_timeout_ms));
      self.budget.with_lock_deadline(deadline)
    }
  }

  /// Builds the lease-store callback of the current statement.
  pub(crate) fn advisory_call(&self) -> <EngineCtx<B> as EngineHooks>::Advisory {
    self.engine.advisory_call(
      OrgId::new(self.auth.tenant_id.get()),
      DatabaseId::new(self.auth.db_id.get()),
      advisory_session_of(self.backend_pid),
      self.advisory_budget(),
    )
  }

  /// Builds the sequence reservation callback of the current statement.
  pub(crate) fn sequence_refill(&self) -> <EngineCtx<B> as EngineHooks>::Refill {
    self.engine.sequence_refill(&self.sequence, self.budget)
  }
}

pub(crate) fn plan_uses_ext(plan: &PlanRef<'_>) -> bool {
  plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::TableFunc(tf) if tf.func == TableFunc::ExtSrf))
    || plan
      .expr
      .node_li()
      .iter()
      .any(|node| matches!(node, ExprNode::FuncCall { id, .. } if *id == FuncId::ExtFunc))
}

pub(crate) fn plan_needs_sys_host(plan: &PlanRef<'_>) -> bool {
  plan.node_li.iter().any(|node| {
    matches!(node, PlanNode::SysViewScan(_))
      || matches!(node, PlanNode::ViewScan(_))
      || matches!(node, PlanNode::TableFunc(tf) if matches!(tf.func, TableFunc::ExtSrf))
  }) || plan.expr.node_li().iter().any(|node| match node {
    ExprNode::FuncCall { id, .. } if id.is_sys_func() => true,
    ExprNode::Cast { arg, to, .. } => cast_needs_sys_host(plan.expr_ty(*arg).sql_type, *to),
    _ => false,
  })
}

/// Whether a cast resolves or renders a catalog name at runtime.
fn cast_needs_sys_host(source: SqlType, to: SqlType) -> bool {
  if matches!(
    source,
    SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::RegclassArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegnamespaceArray
      | SqlType::RegroleArray
  ) && matches!(
    to,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Name
      | SqlType::TextArray
      | SqlType::VarcharArray
      | SqlType::NameArray
  ) {
    return true;
  }
  matches!(
    to,
    SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::RegclassArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegnamespaceArray
      | SqlType::RegroleArray
  )
}

/// Maps a PL/pgSQL parameter mode onto its `pg_proc.proargmodes` character.
fn param_mode_char(mode: ParamMode, table_output: bool) -> char {
  match mode {
    ParamMode::In => 'i',
    ParamMode::Out if table_output => 't',
    ParamMode::Out => 'o',
    ParamMode::InOut => 'b',
    ParamMode::Variadic => 'v',
  }
}

/// Schema OID lookup of one snapshot build, resolved once per `pg_catalog` walk.
///
/// Every routine, extension and inheritance row resolves its namespace through
/// this map instead of rescanning `schema_li` per row.
pub(super) struct SchemaOidMap {
  oid_by_name: HashMap<String, u32>,
}

impl SchemaOidMap {
  /// Indexes the fixed system schemas plus the resident schema list.
  fn build(catalog: &EmbedCatalog) -> Self {
    let mut oid_by_name: HashMap<String, u32> = HashMap::with_capacity(
      catalog
        .schema_li
        .len()
        .saturating_add(SYSTEM_SCHEMA_OID_LI.len()),
    );
    for (name, oid) in SYSTEM_SCHEMA_OID_LI {
      oid_by_name.insert(String::from(name), oid);
    }
    for schema in &catalog.schema_li {
      oid_by_name
        .entry(schema.name.as_str().to_ascii_lowercase())
        .or_insert_with(|| schema_pg_oid(schema.schema_id));
    }
    Self { oid_by_name }
  }

  /// Resolves one schema name, falling back to the `public` OID.
  fn oid_of(&self, name: &str) -> u32 {
    if name.eq_ignore_ascii_case("pg_catalog") {
      return PG_CATALOG_OID;
    }
    if name.eq_ignore_ascii_case("information_schema") {
      return INFORMATION_SCHEMA_OID;
    }
    if name.eq_ignore_ascii_case("anydb") {
      return ANYDB_SCHEMA_OID;
    }
    if name.eq_ignore_ascii_case("cron") {
      return CRON_SCHEMA_OID;
    }
    self
      .oid_by_name
      .get(&name.to_ascii_lowercase())
      .copied()
      .unwrap_or(PUBLIC_FALLBACK_OID)
  }
}

/// `pg_catalog` schema OID.
const PG_CATALOG_OID: u32 = 11;
/// `information_schema` schema OID.
const INFORMATION_SCHEMA_OID: u32 = 13_207;
/// `anydb` schema OID.
const ANYDB_SCHEMA_OID: u32 = 13_208;
/// `cron` schema OID.
const CRON_SCHEMA_OID: u32 = 13_209;
/// Fallback OID reported for an unresolved schema name.
const PUBLIC_FALLBACK_OID: u32 = 2_200;
/// Fixed `(name, oid)` pairs of the system schemas.
const SYSTEM_SCHEMA_OID_LI: [(&str, u32); 4] = [
  ("pg_catalog", PG_CATALOG_OID),
  ("information_schema", INFORMATION_SCHEMA_OID),
  ("anydb", ANYDB_SCHEMA_OID),
  ("cron", CRON_SCHEMA_OID),
];

pub(super) fn build_snapshot_source<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> SnapshotSource {
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let dir = engine.catalog.dir.borrow();
  let schema_oids = SchemaOidMap::build(catalog);
  let schema_oid = |name: &str| schema_oids.oid_of(name);
  let table_oid_by_id: HashMap<u64, u32> = catalog
    .table_li
    .iter()
    .map(|table| (table.meta.table_id.get(), table.meta.pg_oid))
    .collect();
  let source = SnapshotSource::new(
    org_id,
    catalog.db_li.clone(),
    catalog.schema_li.clone(),
    catalog.table_li.clone(),
    catalog.view_li.clone(),
    catalog.sequence_li.clone(),
  )
  .with_catalog_epoch(engine.db_epoch(org_id, DatabaseId::new(auth.db_id.get())));
  let role_member_li: Vec<(String, String)> = catalog
    .role_member_li
    .iter()
    .map(|(grant, member)| (grant.to_string(), member.to_string()))
    .collect();
  let mut source = source.with_role_member_li(role_member_li);
  for view in dir.view_li(org_id, DatabaseId::new(auth.db_id.get())) {
    source = source.with_view_definition(view.meta.view_id, view.query_sql.clone());
  }
  let (ext_meta_li, avail_meta_li, ext_func_li, ext_installed_li) = {
    let reg = engine.plugin.reg.borrow();
    let installed_li =
      engine
        .plugin
        .host
        .installed_extension_li(&reg, org_id, DatabaseId::new(auth.db_id.get()));
    let owner_oid = u32::try_from(role_id.get()).unwrap_or(10);
    let ext_meta_li: Vec<ExtensionMeta> = installed_li
      .iter()
      .map(|ext| {
        let schema_oid = schema_oid(&ext.schema);
        ExtensionMeta {
          oid: ext.oid,
          name: ext.name.clone(),
          owner: owner_oid,
          schema_oid,
          relocatable: ext.relocatable,
          version: ext.version.clone(),
        }
      })
      .collect();
    let avail_meta_li: Vec<AvailableExtensionMeta> = engine
      .plugin
      .host
      .available_extension_li(&reg)
      .into_iter()
      .map(|ext| AvailableExtensionMeta {
        name: ext.name,
        default_version: ext.default_version,
        installed_version: ext.installed_version,
        comment: ext.comment,
      })
      .collect();
    let ext_func_li = reg.all_func_li();
    (ext_meta_li, avail_meta_li, ext_func_li, installed_li)
  };
  // `pg_proc` rows come from the stored routine models. The SQL and extension
  // models retain neither per-argument default expressions nor `proconfig`
  // settings, so those columns stay empty; PL/pgSQL parameters keep
  // `has_default`, which is enough for the `pronargdefaults` count.
  let mut routine_li: Vec<RoutineMeta> = Vec::new();
  for routine in engine
    .tier2
    .sql_function_li(org_id, DatabaseId::new(auth.db_id.get()))
  {
    let sig_text = routine.sig_text();
    let namespace_oid = schema_oid(&routine.schema);
    let arg_ty_li = routine.pg_arg_oid_li();
    let rettype = routine.pg_ret_oid();
    let mut all_arg_ty_li = arg_ty_li.clone();
    let mut all_arg_name_li = routine.arg_name_li.clone();
    let mut arg_mode_li = vec!['i'; arg_ty_li.len()];
    for (name, out_ty) in &routine.out_col_li {
      all_arg_ty_li.push(OidMap::oid(*out_ty).0);
      all_arg_name_li.push(name.clone());
      arg_mode_li.push('t');
    }
    if routine.out_col_li.is_empty() {
      all_arg_ty_li.clear();
      arg_mode_li.clear();
    }
    let mut execute_li =
      execute_grantee_li(engine, org_id, DatabaseId::new(auth.db_id.get()), &sig_text);
    if let Some(owner) =
      engine
        .tier2
        .routine_owner_of(org_id, DatabaseId::new(auth.db_id.get()), &sig_text)
      && !execute_li.contains(&owner)
    {
      execute_li.push(owner);
    }
    routine_li.push(RoutineMeta {
      oid: seed_oid(&format!("routine.sql.{sig_text}")),
      name: routine.name,
      namespace_oid,
      arg_ty_li,
      all_arg_ty_li,
      arg_mode_li,
      arg_name_li: all_arg_name_li,
      arg_default_li: Vec::new(),
      narg_defaults: 0,
      config_li: Vec::new(),
      rettype,
      kind: 'f',
      retset: routine.returns_set,
      volatile: routine.volatile,
      strict: routine.strict,
      secdef: routine.security_definer,
      lang: 14,
      src: routine.body,
      execute_grantee_li: execute_li,
    });
  }
  for (sig, func) in engine
    .tier2
    .pl_function_entry_li(org_id, DatabaseId::new(auth.db_id.get()))
  {
    let namespace_oid = schema_oid(&sig.schema);
    let arg_ty_li = sig
      .arg_ty_li
      .iter()
      .map(|(ty, elem)| type_pg_oid(*ty, *elem))
      .collect();
    let all_arg_name_li: Vec<String> = func
      .param_li
      .iter()
      .map(|p| p.name.clone().unwrap_or_default())
      .collect();
    let volatile = match func.volatility {
      Volatility::Immutable => 'i',
      Volatility::Stable => 's',
      Volatility::Volatile => 'v',
    };
    let kind = if matches!(func.kind, FunctionKind::Procedure) {
      'p'
    } else {
      'f'
    };
    let retset = matches!(func.ret, RetKind::SetOfScalar | RetKind::Table);
    let rettype = pl_ret_oid_cached(&engine.tier2, &func.source, func.ret);
    let sig_text = sig.sig_text();
    let mut execute_li =
      execute_grantee_li(engine, org_id, DatabaseId::new(auth.db_id.get()), &sig_text);
    if let Some(owner) =
      engine
        .tier2
        .routine_owner_of(org_id, DatabaseId::new(auth.db_id.get()), &sig_text)
      && !execute_li.contains(&owner)
    {
      execute_li.push(owner);
    }
    let mut all_arg_ty_li = Vec::with_capacity(func.param_li.len());
    let mut arg_mode_li = Vec::with_capacity(func.param_li.len());
    for param in &func.param_li {
      let (ty, elem) =
        resolve_exact_type_and_elem(&param.type_name).unwrap_or((SqlType::Text, None));
      all_arg_ty_li.push(type_pg_oid(ty, elem));
      arg_mode_li.push(param_mode_char(param.mode, func.ret == RetKind::Table));
    }
    // PostgreSQL leaves `proallargtypes` NULL when every parameter is `IN`.
    if arg_mode_li.iter().all(|mode| *mode == 'i') {
      all_arg_ty_li.clear();
      arg_mode_li.clear();
    }
    routine_li.push(RoutineMeta {
      oid: seed_oid(&format!("routine.pl.{}", sig.sig_text())),
      name: sig.name,
      namespace_oid,
      arg_ty_li,
      all_arg_ty_li,
      arg_mode_li,
      arg_name_li: all_arg_name_li,
      // PL/pgSQL drops the default expression text at compile time but keeps
      // one `has_default` flag per parameter, so the count is exact while
      // `proargdefaults` stays NULL.
      arg_default_li: Vec::new(),
      narg_defaults: i16::try_from(
        func
          .param_li
          .iter()
          .filter(|param| param.has_default)
          .count(),
      )
      .unwrap_or(i16::MAX),
      config_li: Vec::new(),
      rettype,
      kind,
      retset,
      volatile,
      strict: func.strict,
      secdef: func.security_definer,
      lang: 9_020,
      src: func.body_src,
      execute_grantee_li: execute_li,
    });
  }
  let mut ext_schema_by_func: HashMap<&str, &str> = HashMap::default();
  for ext in &ext_installed_li {
    for func_name in &ext.func_name_li {
      ext_schema_by_func
        .entry(func_name.as_str())
        .or_insert(ext.schema.as_str());
    }
  }
  for func in ext_func_li {
    let schema_name = ext_schema_by_func
      .get(func.name.as_ref())
      .copied()
      .unwrap_or("public");
    let namespace_oid = schema_oid(schema_name);
    let arg_ty_li: Vec<u32> = func.arg_ty_li.iter().map(|t| OidMap::oid(*t).0).collect();
    let volatile = match func.volatility {
      PluginVolatility::Immutable => 'i',
      PluginVolatility::Stable => 's',
      PluginVolatility::Volatile => 'v',
    };
    let mut sig_tag = format!("routine.ext.{}.{}(", schema_name, func.name);
    for (idx, oid) in arg_ty_li.iter().enumerate() {
      if idx != 0 {
        sig_tag.push(',');
      }
      sig_tag.push_str(&oid.to_string());
    }
    sig_tag.push(')');
    routine_li.push(RoutineMeta {
      oid: seed_oid(&sig_tag),
      name: func.name.to_string(),
      namespace_oid,
      arg_ty_li,
      all_arg_ty_li: Vec::new(),
      arg_mode_li: Vec::new(),
      arg_name_li: Vec::new(),
      arg_default_li: Vec::new(),
      narg_defaults: 0,
      config_li: Vec::new(),
      rettype: OidMap::oid(func.ret_ty).0,
      kind: 'f',
      retset: func.returns_set(),
      volatile,
      strict: func.strict,
      secdef: false,
      lang: 13,
      src: func.name.to_string(),
      // Extension functions keep PostgreSQL's implicit `PUBLIC` grant.
      execute_grantee_li: Vec::new(),
    });
  }
  // `pg_inherits` rows are the partition-tree edges the directory knows about;
  // child OIDs resolve through the id index instead of a per-edge table scan.
  let mut inherit_li: Vec<(u32, u32, i32, bool)> = Vec::new();
  for table in &catalog.table_li {
    for (slot, route) in engine
      .tier2
      .partition_child_li(
        org_id,
        DatabaseId::new(auth.db_id.get()),
        table.meta.table_id,
      )
      .iter()
      .enumerate()
    {
      if let Some(child_oid) = table_oid_by_id.get(&route.table_id) {
        inherit_li.push((
          *child_oid,
          table.meta.pg_oid,
          i32::try_from(slot + 1).unwrap_or(i32::MAX),
          false,
        ));
      }
    }
  }
  {
    let acl = engine.catalog.acl.borrow();
    for table in &catalog.table_li {
      for grant in acl.table_acl_grant_li(
        org_id,
        DatabaseId::new(auth.db_id.get()),
        table.meta.table_id,
      ) {
        source.push_table_acl_grant(
          DatabaseId::new(auth.db_id.get()),
          table.meta.table_id,
          (
            grant.role_id,
            grant.bits,
            grant.grant_option_bits,
            grant.grantor,
          ),
        );
      }
    }
    for db in &catalog.db_li {
      for grant in acl.obj_acl_grant_li(org_id, db.db_id, ObjAclKind::Database, db.db_id.get()) {
        source.push_obj_acl_grant(
          db.db_id,
          ObjAclKind::Database.tag(),
          db.db_id.get(),
          (
            grant.role_id,
            grant.bits,
            grant.grant_option_bits,
            grant.grantor,
          ),
        );
      }
    }
    for item in acl.db_obj_acl_li(org_id, DatabaseId::new(auth.db_id.get())) {
      source.mark_obj_acl_explicit(
        DatabaseId::new(auth.db_id.get()),
        item.kind.tag(),
        item.obj_id,
      );
      for grant in item.grant_li {
        source.push_obj_acl_grant(
          DatabaseId::new(auth.db_id.get()),
          item.kind.tag(),
          item.obj_id,
          (
            grant.role_id,
            grant.bits,
            grant.grant_option_bits,
            grant.grantor,
          ),
        );
      }
    }
    for item in acl.db_obj_owner_li(org_id, DatabaseId::new(auth.db_id.get())) {
      source.set_obj_owner(
        DatabaseId::new(auth.db_id.get()),
        item.kind.tag(),
        item.obj_id,
        item.owner_role_id,
      );
    }
    for item in acl.default_acl_entry_li(org_id, DatabaseId::new(auth.db_id.get())) {
      source.push_default_acl(
        DatabaseId::new(auth.db_id.get()),
        DefaultAclMeta {
          owner_id: item.owner_id,
          schema_id: item.schema_id,
          obj_kind: item.obj_kind,
          grantee_id: item.grantee_id,
          bits: item.bits,
        },
      );
    }
  }
  source
    .with_enum_li(catalog.enum_li.clone())
    .with_inherit_li_for(DatabaseId::new(auth.db_id.get()), inherit_li)
    .with_role_li(
      catalog
        .role_li
        .iter()
        .map(PgRoleRecord::to_pg_role_meta)
        .collect(),
    )
    .with_trigger_li(catalog.trigger_li.clone())
    .with_publication_li(catalog.publication_li.clone())
    .with_subscription_li(catalog.subscription_li.clone())
    .with_replication_slot_li(catalog.replication_slot_li.clone())
    .with_extension_li(ext_meta_li)
    .with_available_extension_li(avail_meta_li)
    .with_routine_li(routine_li)
}

/// Live cluster runtime hook supplying volatile activity, replication, signals and org names
/// without folding them into the epoch-cached catalog snapshot.
pub(super) struct EngineClusterRuntime<B: KvStore + Clone + 'static>(pub(super) Rc<EngineCtx<B>>);

impl<B: KvStore + Clone + 'static> ClusterSource for EngineClusterRuntime<B> {
  fn activity_li(&self) -> Vec<ActivityMeta> {
    self.0.cluster_activity_all_li()
  }

  fn replication_li(&self) -> Vec<ReplicationMeta> {
    self.0.cluster_replication_li()
  }

  fn signal_backend(&self, request: BackendSignal) -> bool {
    self.0.cluster.signal_li.borrow_mut().push(request);
    true
  }
}

impl<B: KvStore + Clone + 'static> ClusterRuntime for EngineClusterRuntime<B> {
  fn org_name(&self, org: OrgId) -> Option<String> {
    self.0.catalog.dir.borrow().org_name(org).map(str::to_owned)
  }
}

/// Returns an epoch-cached shared [`SnapshotSource`] for `catalog`, rebuilding
/// only when one of the governing catalog, ACL, routine, partition, or plugin epochs changed.
pub(super) fn cached_snapshot_source<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> Rc<SnapshotSource> {
  if !catalog.is_shared {
    return Rc::new(build_snapshot_source(engine, auth, catalog));
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let (routine_epoch, part_epoch) = engine.tier2.sysview_epoch();
  let key = SysViewSnapKey {
    org_id,
    db_id,
    role_id,
    catalog_epoch: engine.db_epoch(org_id, db_id),
    acl_epoch: engine.catalog.acl.borrow().epoch(),
    routine_epoch,
    part_epoch,
    plugin_epoch: engine.plugin.host.epoch(),
  };
  if let Some(cached) = engine.catalog.sysview_snap_cache.get(&key) {
    return cached;
  }
  let built = Rc::new(build_snapshot_source(engine, auth, catalog));
  if let Err(err) =
    engine
      .catalog
      .sysview_snap_cache
      .insert(key, Rc::clone(&built), catalog.approx_bytes())
  {
    log::debug!("sysview snapshot cache insert skipped: {err:?}");
  }
  built
}

/// Advisory session identity matching the synchronous builtin facade.
pub(super) fn advisory_session_of(backend_pid: i32) -> u64 {
  u64::try_from(backend_pid.max(1)).unwrap_or(0)
}

pub(super) fn build_plugin_reg_for_query<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  udf_eval: UdfHook<'_, B>,
  guc: &HashMap<String, String>,
) -> Rc<RefCell<PluginRegistry>> {
  let org_id = OrgId::new(tenant_id.get());
  let scope: PluginScope = engine.plugin_scope_for_tenant(tenant_id, db_id);
  let sql_li = engine.tier2.sql_function_li(org_id, db_id);
  // Always hand the query an isolated view: `set_limit` and `SetConfigOption`
  // mutate the registry of the call context, and a clone of the shared core
  // registry would let one session's GUC escape into sibling sessions.
  let mut merged = engine.plugin.reg.borrow().scoped_view(scope);
  for routine in sql_li {
    merged.register_func(build_sql_udf_plugin_def(&routine, &udf_eval));
  }
  // Overlay this session's GUC values on the per-query copy. Plugins resolve
  // GUCs through the registry, so a per-query copy keeps one org's values
  // from escaping into the core-shared registry.
  for (key, value) in guc {
    merged.set_guc(key, value.clone());
  }
  Rc::new(RefCell::new(merged))
}

pub(super) fn build_sql_udf_plugin_def<B: KvStore + Clone + 'static>(
  routine: &SqlRoutine,
  udf_eval: &UdfHook<'_, B>,
) -> PluginFuncDef {
  build_udf_def(
    routine,
    match udf_eval {
      UdfHook::Strong(eval) => UdfHook::Strong(eval),
      UdfHook::Weak(slot) => UdfHook::Weak(Rc::clone(slot)),
    },
  )
}

pub(super) use super::sys_host::build_sys_host_if_needed_with_pl;
pub(crate) use super::sys_host::{PartSysHostReq, build_sys_host_for_part};
