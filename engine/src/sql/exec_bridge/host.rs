//! System-view and plugin hosts built from session state.

use core::{cell::RefCell, time::Duration};

use anydb_spi_kv::KvStore;
use anydb_pg_plpgsql::ParamMode;
use anydb_pg_sysview::{AdvisoryRemote, DefaultAclMeta, PgSysViewProvider, SequenceState};
use hio_sync::AbortToken;

use super::{prelude::*, *};
use crate::{
  engine::{EngineCtx, ObjAclKind, PendingKvStore},
  pl_host::{SpiCache, SqlUdfEval, SqlUdfReq, UdfHook, build_udf_def},
  sql::admin::AdminRowMap,
  tier2::{execute_grantee_li, pl_ret_oid_cached},
};

impl<B: KvStore + Clone + 'static> BridgeCtx<'_, B> {
  pub fn sys_context(&self, now_ts: i64) -> SysContext {
    let mut sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
      self.auth.org_id,
      self.auth.db_id,
      self.auth.role_id,
      self.auth.db_name.as_str(),
      self.auth.org_name.as_str(),
      self.auth.role_name.as_str(),
    )
    .with_scope(self.auth.scope)
    .with_superuser(self.auth.is_superuser)
    .with_login_user(self.login_role_name);
    if let Some(user_id) = self.auth.user_id {
      sys_auth = sys_auth.with_user_id(user_id.get());
    }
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
      .get_or_init(|| build_usage_snapshot(self.engine, self.auth.org_id, self.auth.db_id))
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
      self.auth.org_id,
      self.auth.db_id,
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
  let dir = engine.catalog.dir.borrow();
  let schema_oids = SchemaOidMap::build(catalog);
  let schema_oid = |name: &str| schema_oids.oid_of(name);
  let table_oid_by_id: HashMap<u64, u32> = catalog
    .table_li
    .iter()
    .map(|table| (table.meta.table_id.get(), table.meta.pg_oid))
    .collect();
  let source = SnapshotSource::new(
    auth.org_id,
    catalog.db_li.clone(),
    catalog.schema_li.clone(),
    catalog.table_li.clone(),
    catalog.view_li.clone(),
    catalog.sequence_li.clone(),
  )
  .with_catalog_epoch(engine.db_epoch(auth.org_id, auth.db_id));
  let role_member_li: Vec<(String, String)> = catalog
    .role_member_li
    .iter()
    .map(|(grant, member)| (grant.to_string(), member.to_string()))
    .collect();
  let mut source = source.with_role_member_li(role_member_li);
  for view in dir.view_li(auth.org_id, auth.db_id) {
    source = source.with_view_definition(view.meta.view_id, view.query_sql.clone());
  }
  let (ext_meta_li, avail_meta_li, ext_func_li, ext_installed_li) = {
    let reg = engine.plugin.reg.borrow();
    let installed_li = engine
      .plugin
      .host
      .installed_extension_li(&reg, auth.org_id, auth.db_id);
    let owner_oid = u32::try_from(auth.role_id.get()).unwrap_or(10);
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
  for routine in engine.tier2.sql_function_li(auth.org_id, auth.db_id) {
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
    let mut execute_li = execute_grantee_li(engine, auth.org_id, auth.db_id, &sig_text);
    if let Some(owner) = engine
      .tier2
      .routine_owner_of(auth.org_id, auth.db_id, &sig_text)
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
  for (sig, func) in engine.tier2.pl_function_entry_li(auth.org_id, auth.db_id) {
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
    let mut execute_li = execute_grantee_li(engine, auth.org_id, auth.db_id, &sig_text);
    if let Some(owner) = engine
      .tier2
      .routine_owner_of(auth.org_id, auth.db_id, &sig_text)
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
  for func in ext_func_li {
    let schema_name = ext_installed_li
      .iter()
      .find(|ext| ext.func_name_li.iter().any(|f| f == &func.name))
      .map_or("public", |ext| ext.schema.as_str());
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
      .partition_child_li(auth.org_id, auth.db_id, table.meta.table_id)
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
  let activity_li = engine.cluster_activity_all_li();
  let replication_li = engine.cluster_replication_li();
  let mut org_name_map: HashMap<u64, String> = HashMap::new();
  org_name_map.insert(auth.org_id.get(), auth.org_name.to_string());
  for org_id in activity_li
    .iter()
    .map(|row| row.org_id)
    .chain(replication_li.iter().map(|row| row.org_id))
  {
    if let Some(name) = dir.org_name(org_id) {
      org_name_map
        .entry(org_id.get())
        .or_insert_with(|| name.to_string());
    }
  }
  // `has_*_privilege` reads explicit grants and object owners from the source,
  // so every resident ACL and owner entry of the session database must be
  // mirrored into it.
  {
    let acl = engine.catalog.acl.borrow();
    for table in &catalog.table_li {
      for grant in acl.table_acl_grant_li(auth.org_id, auth.db_id, table.meta.table_id) {
        source.push_table_acl_grant(
          auth.db_id,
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
      for grant in acl.obj_acl_grant_li(auth.org_id, db.db_id, ObjAclKind::Database, db.db_id.get())
      {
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
    for item in acl.db_obj_acl_li(auth.org_id, auth.db_id) {
      source.mark_obj_acl_explicit(auth.db_id, item.kind.tag(), item.obj_id);
      for grant in item.grant_li {
        source.push_obj_acl_grant(
          auth.db_id,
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
    for item in acl.db_obj_owner_li(auth.org_id, auth.db_id) {
      source.set_obj_owner(auth.db_id, item.kind.tag(), item.obj_id, item.owner_role_id);
    }
    for item in acl.default_acl_entry_li(auth.org_id, auth.db_id) {
      source.push_default_acl(
        auth.db_id,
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
    .with_inherit_li_for(auth.db_id, inherit_li)
    .with_role_li(catalog.role_li.clone())
    .with_trigger_li(catalog.trigger_li.clone())
    .with_publication_li(catalog.publication_li.clone())
    .with_subscription_li(catalog.subscription_li.clone())
    .with_replication_slot_li(catalog.replication_slot_li.clone())
    .with_extension_li(ext_meta_li)
    .with_available_extension_li(avail_meta_li)
    .with_routine_li(routine_li)
    .with_activity_li(activity_li)
    .with_replication_li(replication_li)
    .with_org_name_map(org_name_map)
    .with_signal_li(Rc::clone(&engine.cluster.signal_li))
}

/// Advisory session identity matching the synchronous builtin facade.
pub(super) fn advisory_session_of(backend_pid: i32) -> u64 {
  u64::try_from(backend_pid.max(1)).unwrap_or(0)
}

pub(super) fn build_plugin_reg_for_query<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  udf_eval: UdfHook<'_, B>,
  guc: &HashMap<String, String>,
) -> Rc<RefCell<PluginRegistry>> {
  let scope: PluginScope = engine.plugin_scope(org_id, db_id);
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

/// Inputs to construct a standalone system-function host without a bridge.
pub(crate) struct PartSysHostReq<'a, B: KvStore + Clone + 'static> {
  pub(crate) engine: &'a EngineCtx<B>,
  pub(crate) auth: &'a SessionIdentity,
  pub(crate) catalog: &'a EmbedCatalog,
  pub(crate) sequence: &'a Rc<RefCell<SequenceState>>,
  pub(crate) guc: &'a HashMap<String, String>,
  /// Session sink of staged GUC writes, when a live statement owns the host.
  pub(crate) guc_update_li: Option<GucUpdateLi>,
  pub(crate) backend_pid: i32,
  pub(crate) listening_channel_li: &'a [String],
  /// Strength of the `LANGUAGE sql` routine registration, if any.
  pub(crate) udf_eval: UdfHook<'a, B>,
  /// Cancellation token of the statement owning this host, if any.
  pub(crate) abort: Option<AbortToken>,
  /// Preloaded control-plane rows inherited from an enclosing statement host.
  pub(crate) admin_rows: Option<Rc<AdminRowMap>>,
}

/// Builds a system function host from explicit session inputs, without a `BridgeCtx`.
///
/// PL/pgSQL, trigger and check evaluation call this so `current_database()`,
/// `pg_backend_pid()` and other session functions work without a live
/// transaction bridge.
pub(crate) fn build_sys_host_for_part<B: KvStore + Clone + 'static>(req: PartSysHostReq<'_, B>) -> Rc<PgHost> {
  let PartSysHostReq {
    engine,
    auth,
    catalog,
    sequence,
    guc,
    guc_update_li,
    backend_pid,
    listening_channel_li,
    udf_eval,
    abort,
    admin_rows,
  } = req;
  let source = build_snapshot_source(engine, auth, catalog);
  let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
    auth.org_id,
    auth.db_id,
    auth.role_id,
    auth.db_name.as_str(),
    auth.org_name.as_str(),
    auth.role_name.as_str(),
  )
  .with_scope(auth.scope)
  .with_superuser(auth.is_superuser);
  let mut sys_ctx = SysContext::new(sys_auth, now_sec(), backend_pid);
  for (key, value) in guc {
    if let Some(entry) = sys_ctx
      .setting_li
      .iter_mut()
      .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
    {
      entry.1 = value.clone();
    } else {
      sys_ctx.setting_li.push((key.clone(), value.clone()));
    }
  }
  // The synchronous routine host has no executor to drive a parked advisory
  // request, so it deliberately leaves the distributed facade unattached.
  let mut sys_ctx = sys_ctx
    .with_listening_channel_li(listening_channel_li.to_vec())
    .with_usage(UsageSnapshot::default())
    .with_sequence(Rc::clone(sequence));
  if let Some(admin_rows) = admin_rows {
    sys_ctx = sys_ctx.with_admin_row_map(admin_rows);
  }
  let sys_ctx = match &guc_update_li {
    // `set_config` inside a synchronous routine body stages through the
    // owning session exactly like executor-hosted calls.
    Some(sink) => sys_ctx.with_guc_sink(Rc::clone(sink)),
    None => sys_ctx,
  };
  let plugin_reg = build_plugin_reg_for_query(engine, auth.org_id, auth.db_id, udf_eval, guc);
  let mut provider =
    PgExecProvider::<PendingKvStore, UnavailableAdvisory, UnavailableRefill>::base(
    PgSysViewProvider::new(sys_ctx, source),
    UnavailableAdvisory,
    UnavailableRefill,
  )
  .with_acl_strict(engine.db_acl_strict(auth.org_id, auth.db_id));
  // Plugin `set_config` calls inside a synchronous routine body stage through
  // the owning session exactly like executor-hosted calls.
  provider.guc_update_li = guc_update_li.clone();
  let mut host = SysEvalHost::new(provider).with_plugin_reg(plugin_reg);
  if let Some(abort) = abort {
    host = host.with_abort(abort);
  }
  Rc::new(host)
}

pub(super) fn build_sys_host_with_pl<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
  admin_rows: Option<Rc<AdminRowMap>>,
) -> Option<Rc<PgQueryHost<B>>> {
  let catalog = ctx.catalog.clone()?;
  let source = build_snapshot_source(ctx.engine, ctx.auth, catalog.as_ref());
  let udf_eval = SqlUdfEval::new(SqlUdfReq {
    engine: Rc::clone(&ctx.engine_rc),
    auth: ctx.auth,
    bypass_rls: ctx.bypass_rls,
    catalog: Rc::clone(&catalog),
    sequence: &ctx.sequence,
    guc: ctx.guc,
    guc_update_li: Some(Rc::clone(&ctx.guc_update_li)),
    listening_channel_li: &ctx.listening_channel_li,
    backend_pid: ctx.backend_pid,
    now_micro: ctx.stmt_now_micro,
    abort: Some(ctx.abort.clone()),
    admin_rows: admin_rows.clone(),
  });
  let plugin_reg = build_plugin_reg_for_query(
    ctx.engine,
    ctx.auth.org_id,
    ctx.auth.db_id,
    UdfHook::Strong(&udf_eval),
    ctx.guc,
  );
  let mut sys_ctx = ctx.sys_context(now_sec());
  if let Some(admin_rows) = admin_rows {
    sys_ctx = sys_ctx.with_admin_row_map(admin_rows);
  }
  let advisory_call = ctx.advisory_call();
  let sequence_refill = ctx.sequence_refill();
  let provider = PgQueryProvider::<B>::new(
    PgSysViewProvider::new(sys_ctx, source),
    Some(Rc::clone(&ctx.guc_update_li)),
    spi_cache,
    advisory_call,
    sequence_refill,
  )
  .with_acl_strict(ctx.engine.db_acl_strict(ctx.auth.org_id, ctx.auth.db_id));
  let host = SysEvalHost::new(provider)
    .with_plugin_reg(plugin_reg)
    .with_abort(ctx.abort.clone())
    .with_effect(Rc::clone(&ctx.effect));
  Some(Rc::new(host))
}

pub(super) fn build_sys_host_if_needed_with_pl<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
  spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
  admin_rows: Option<Rc<AdminRowMap>>,
) -> Option<Rc<PgQueryHost<B>>> {
  plan_needs_sys_host(plan)
    .then(|| build_sys_host_with_pl(ctx, spi_cache, admin_rows))
    .flatten()
}
