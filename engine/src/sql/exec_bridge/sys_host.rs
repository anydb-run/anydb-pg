//! System-view host builders for query execution and PL partition/UDF contexts.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::DatabaseId;
use anydb_exec::SysEvalHost;
#[cfg(feature = "pg_trgm")]
use anydb_exec::SysViewHostSpi;
#[cfg(feature = "pg_trgm")]
use anydb_pg_sysview::SnapshotSource;
use anydb_pg_sysview::{PgSysViewProvider, SequenceState, SysContext, UsageSnapshot};
use anydb_plugin_core::PluginAbort;
#[cfg(feature = "pg_trgm")]
use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_tenant::CAP_TENANT_ADMIN;
use hio_sync::AbortToken;

use super::{
  host::{
    EngineClusterRuntime, build_plugin_reg_for_query, cached_snapshot_source, plan_needs_sys_host,
  },
  prelude::*,
  *,
};
use crate::{
  engine::EmbedCatalog,
  pl_host::{SpiCache, SqlUdfEval, SqlUdfReq, UdfHook},
};

/// Inputs to construct a standalone system-function host without a bridge.
pub(crate) struct PartSysHostReq<'a, B: KvStore + Clone + 'static> {
  pub(crate) engine: &'a Rc<EngineCtx<B>>,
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
}

pub(crate) fn build_sys_host_for_part<B: KvStore + Clone + 'static>(
  req: PartSysHostReq<'_, B>,
) -> Rc<PgHost<B>> {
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
  } = req;
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let cap_mask = if auth.is_superuser || auth.is_system {
    CapMask::from_raw(CAP_TENANT_ADMIN)
  } else {
    CapMask::from_raw(0)
  };
  let source = cached_snapshot_source(engine.as_ref(), auth, catalog);
  let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    role_id,
    auth.db_name.as_ref(),
    auth.tenant_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_cap_mask(cap_mask)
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
  let sys_ctx = sys_ctx
    .with_listening_channel_li(listening_channel_li.to_vec())
    .with_usage(UsageSnapshot::default())
    .with_sequence(Rc::clone(sequence));
  let sys_ctx = match &guc_update_li {
    Some(sink) => sys_ctx.with_guc_sink(Rc::clone(sink)),
    None => sys_ctx,
  };
  let plugin_reg = build_plugin_reg_for_query(
    engine,
    org_id,
    DatabaseId::new(auth.db_id.get()),
    udf_eval,
    guc,
  );
  let mut provider = PgExecProvider::<B, UnavailableAdvisory, UnavailableRefill>::base(
    PgSysViewProvider::new(sys_ctx, source)
      .with_cluster(Rc::new(EngineClusterRuntime(Rc::clone(engine)))),
    UnavailableAdvisory,
    UnavailableRefill,
  )
  .with_acl_strict(engine.db_acl_strict(org_id, DatabaseId::new(auth.db_id.get())))
  .with_plugin_reg(Rc::clone(&plugin_reg));
  provider.guc_update_li = guc_update_li.clone();
  if let Some(ref token) = abort {
    provider = provider.with_abort(PluginAbort::from_token(token.clone()));
  }
  let mut host = SysEvalHost::new(provider).with_plugin_reg(plugin_reg);
  if let Some(abort) = abort {
    host = host.with_abort(abort);
  }
  Rc::new(host)
}

pub(super) fn build_sys_host_with_pl<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
) -> Option<Rc<PgQueryHost<B>>> {
  let org_id = OrgId::new(ctx.auth.tenant_id.get());
  let catalog = ctx.catalog.clone()?;
  let source = cached_snapshot_source(ctx.engine, ctx.auth, catalog.as_ref());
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
  });
  let plugin_reg = build_plugin_reg_for_query(
    ctx.engine,
    org_id,
    DatabaseId::new(ctx.auth.db_id.get()),
    UdfHook::Strong(&udf_eval),
    ctx.guc,
  );
  let sys_ctx = ctx.sys_context(now_sec());
  let advisory_call = ctx.advisory_call();
  let sequence_refill = ctx.sequence_refill();
  let provider = PgQueryProvider::<B>::new(
    PgSysViewProvider::new(sys_ctx, source)
      .with_cluster(Rc::new(EngineClusterRuntime(Rc::clone(&ctx.engine_rc)))),
    Some(Rc::clone(&ctx.guc_update_li)),
    spi_cache,
    advisory_call,
    sequence_refill,
  )
  .with_acl_strict(
    ctx
      .engine
      .db_acl_strict(org_id, DatabaseId::new(ctx.auth.db_id.get())),
  )
  .with_abort(PluginAbort::from_token(ctx.abort.clone()))
  .with_plugin_reg(Rc::clone(&plugin_reg));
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
) -> Option<Rc<PgQueryHost<B>>> {
  let host = plan_needs_sys_host(plan)
    .then(|| build_sys_host_with_pl(ctx, spi_cache))
    .flatten()?;
  #[cfg(feature = "pg_trgm")]
  prewarm_trgm_thresh(&host, plan);
  Some(host)
}

#[cfg(feature = "pg_trgm")]
fn prewarm_trgm_thresh<B: KvStore + Clone + 'static>(host: &PgQueryHost<B>, plan: &PlanRef<'_>) {
  if plan.func_name_li.is_empty() {
    return;
  }
  let mut seen_mask = 0_u8;
  for (idx, node) in plan.expr.node_li().iter().enumerate() {
    let ExprNode::FuncCall { id, arg_li } = node else {
      continue;
    };
    if *id != FuncId::ExtFunc {
      continue;
    }
    let Ok(expr_idx) = u32::try_from(idx) else {
      continue;
    };
    let Some(name) = plan.func_name(ExprId(expr_idx)) else {
      continue;
    };
    let arg_cnt = plan
      .expr
      .arg_slice(arg_li.clone())
      .map_or(0, <[ExprId]>::len);
    let Some((_, scope)) = host.resolve_func_cached(name, arg_cnt) else {
      continue;
    };
    host
      .provider
      .prewarm_trgm_scalar(name, arg_cnt, scope, &mut seen_mask);
  }
}

/// Builds a `SysEvalHost` backed by `PgExecProvider` for IF80/IF188 `pg_trgm` threshold probing.
#[cfg(feature = "pg_trgm")]
#[doc(hidden)]
pub fn build_trgm_probe_host_for_test<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  guc: &HashMap<String, String>,
) -> (
  Rc<SysEvalHost<impl SysViewHostSpi>>,
  Rc<RefCell<PluginRegistry>>,
) {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
    org_id,
    db_id,
    RoleId::new(auth.principal_id.get()),
    auth.db_name.as_ref(),
    auth.tenant_name.as_ref(),
    auth.principal_name.as_ref(),
  );
  let mut sys_ctx = SysContext::new(sys_auth, now_sec(), 1);
  for (key, value) in guc {
    sys_ctx.setting_li.push((key.clone(), value.clone()));
  }
  let guc_sink = Rc::new(RefCell::new(Vec::new()));
  let sys_ctx = sys_ctx.with_guc_sink(Rc::clone(&guc_sink));
  let mut merged = engine
    .plugin
    .reg
    .borrow()
    .scoped_view(engine.plugin_scope(org_id, db_id));
  for (key, value) in guc {
    merged.set_guc(key, value.clone());
  }
  let plugin_reg = Rc::new(RefCell::new(merged));
  let source = SnapshotSource::new(
    org_id,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
  );
  let mut provider = PgExecProvider::<B, UnavailableAdvisory, UnavailableRefill>::base(
    PgSysViewProvider::new(sys_ctx, source),
    UnavailableAdvisory,
    UnavailableRefill,
  )
  .with_plugin_reg(Rc::clone(&plugin_reg));
  provider.guc_update_li = Some(guc_sink);
  let host = Rc::new(SysEvalHost::new(provider).with_plugin_reg(Rc::clone(&plugin_reg)));
  (host, plugin_reg)
}
