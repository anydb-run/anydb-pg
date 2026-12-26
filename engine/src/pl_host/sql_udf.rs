//! Synchronous pure-expression `LANGUAGE sql` routine evaluation.
//!
//! SQL UDF callbacks run inside synchronous scalar kernels, so they evaluate a
//! pre-bound plan through the shared `anydb_exec` expression evaluator instead
//! of opening a transaction. Bodies that read tables are rejected: those
//! belong to the asynchronous host path.

use core::cell::{Cell, RefCell};
use std::{
  borrow::Cow,
  rc::{Rc, Weak},
};

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SqlType, TimeoutBudget};
use anydb_exec::{
  EvalEnv, SlotValue, SyncCheckpoint, datum_element_li_tick, dialect_policy, eval_expr_env,
  generate_series_tick, generate_subscripts_tick, jsonb_array_element_li_tick,
  jsonb_each_col_li_tick, jsonb_object_key_li_tick,
};
use anydb_pg_binder::bind_sql;
use anydb_pg_sysview::SequenceState;
use anydb_plan::{AggFunc, PlanId, PlanIr, PlanNode, PlanRef, RoleContext, TableFunc};
use anydb_plugin_core::{PluginFuncDef, plugin_err};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{PluginResult, PluginSetBuf, PluginVolatility};
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_sql_dialect::PgDialect;
use anydb_tenant::CAP_TENANT_ADMIN;
use hio_sync::AbortToken;
use ihash::HashMap;

use super::{
  plan_eval::{self, exec_plugin_err},
  util::{bind_context, tick},
};
use crate::{
  engine::{EmbedCatalog, EngineCtx, PgRoleRecord},
  sql::exec_bridge::{
    GucUpdateLi, PartSysHostReq, PgHost, PgHostProvider, build_sys_host_for_part,
    check_billing_privilege,
  },
  static_rel::{base_to_spi_datum, spi_datum_to_base},
  tier2::{SqlRoutine, check_execute, definer_identity_in},
};

/// Depth limit shared by nested `LANGUAGE sql` calls.
const SQL_UDF_DEPTH: u8 = 32;

/// Late-bound handle from the registered routine closures back to `Self`.
///
/// The internal hosts register the routine closures over this slot instead of
/// an owning `Rc`, so the `host -> registry -> callback -> evaluator` chain
/// never closes a reference cycle: the slot is filled once after `Self` is
/// built and the closures only upgrade it while a caller is dispatching.
pub(crate) type UdfEvalSlot<B> = Rc<RefCell<Option<Weak<SqlUdfEval<B>>>>>;

/// Registration strength of one routine closure set in a plugin registry.
pub(crate) enum UdfHook<'a, B: KvStore + Clone + 'static> {
  /// Closures own the evaluator, which lives as long as the host.
  Strong(&'a Rc<SqlUdfEval<B>>),
  /// Closures hold the evaluator weakly and upgrade it per call.
  Weak(UdfEvalSlot<B>),
}

/// Inputs to construct one synchronous `LANGUAGE sql` routine evaluator.
pub(crate) struct SqlUdfReq<'a, B: KvStore + Clone + 'static> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: &'a SessionIdentity,
  /// Row-security bypass of the calling session, honored at bind time.
  pub(crate) bypass_rls: bool,
  pub(crate) catalog: Rc<EmbedCatalog>,
  pub(crate) sequence: &'a Rc<RefCell<SequenceState>>,
  pub(crate) guc: &'a HashMap<String, String>,
  /// Session sink of staged GUC writes, when a live statement owns the call.
  pub(crate) guc_update_li: Option<GucUpdateLi>,
  pub(crate) listening_channel_li: &'a [String],
  pub(crate) backend_pid: i32,
  pub(crate) now_micro: i64,
  /// Cancellation token of the statement owning this evaluator.
  pub(crate) abort: Option<AbortToken>,
}

/// One pre-bound `LANGUAGE sql` routine.
struct SqlUdfDef {
  plan: PlanIr,
  returns_set: bool,
  out_col_li: Vec<(String, SqlType)>,
  /// Canonical signature used by the `EXECUTE` privilege check.
  sig_text: String,
  /// Owner identity of a `SECURITY DEFINER` routine, resolved at bind time.
  owner: Option<SessionIdentity>,
  /// Resolved definer failure, reported instead of evaluating the body.
  definer_error: Option<(&'static str, String)>,
}

/// Inputs required to build one definer identity's system host lazily.
struct UdfHostSrc<B: KvStore + Clone + 'static> {
  engine: Rc<EngineCtx<B>>,
  catalog: Rc<EmbedCatalog>,
  sequence: Rc<RefCell<SequenceState>>,
  guc: HashMap<String, String>,
  guc_update_li: Option<GucUpdateLi>,
  listening_channel_li: Vec<String>,
  backend_pid: i32,
  abort: Option<AbortToken>,
}

/// System hosts of definer owners keyed by role id.
type DefinerHostMap<B> = RefCell<HashMap<RoleId, Rc<PgHost<B>>>>;

/// Registry and evaluator of every `LANGUAGE sql` routine in one database.
pub(crate) struct SqlUdfEval<B: KvStore + Clone + 'static> {
  sys_host: Rc<PgHost<B>>,
  def_map: HashMap<String, SqlUdfDef>,
  depth: Cell<u8>,
  pub(super) now_micro: i64,
  caller: SessionIdentity,
  host_src: UdfHostSrc<B>,
  /// Explicit statement deadline of a row-expression caller, when known.
  budget: Cell<Option<TimeoutBudget>>,
  /// Weak self handle shared with the registered routine closures.
  self_weak: RefCell<UdfEvalSlot<B>>,
  /// System hosts of definer owners, built on first use.
  definer_host_map: DefinerHostMap<B>,
}

impl<B: KvStore + Clone + 'static> SqlUdfEval<B> {
  /// Binds every registered SQL routine and builds its base system host.
  pub(crate) fn new(req: SqlUdfReq<'_, B>) -> Rc<Self> {
    let SqlUdfReq {
      engine,
      auth,
      bypass_rls,
      catalog,
      sequence,
      guc,
      guc_update_li,
      listening_channel_li,
      backend_pid,
      now_micro,
      abort,
    } = req;
    let org_id = OrgId::new(auth.tenant_id.get());
    let caller = auth.clone();
    let bind_ctx = bind_context(auth, guc);
    let cap_mask = if auth.is_superuser || auth.is_system {
      CapMask::from_raw(CAP_TENANT_ADMIN)
    } else {
      CapMask::from_raw(0)
    };
    let role_ctx = RoleContext {
      role_id: RoleId::new(auth.principal_id.get()),
      is_superuser: auth.is_superuser,
      bypass_rls,
      cap_mask,
    };
    let udf_slot: UdfEvalSlot<B> = Rc::new(RefCell::new(None));
    let sys_host = build_sys_host_for_part(PartSysHostReq {
      engine: &engine,
      auth,
      catalog: catalog.as_ref(),
      sequence,
      guc,
      guc_update_li: guc_update_li.clone(),
      backend_pid,
      listening_channel_li,
      udf_eval: UdfHook::Weak(Rc::clone(&udf_slot)),
      abort: abort.clone(),
    });
    let host_src = UdfHostSrc {
      engine: Rc::clone(&engine),
      catalog: Rc::clone(&catalog),
      sequence: Rc::clone(sequence),
      guc: guc.clone(),
      guc_update_li,
      listening_channel_li: listening_channel_li.to_vec(),
      backend_pid,
      abort: abort.clone(),
    };
    let snapshot = engine.cached_org_snapshot(org_id);
    let role_li: &[PgRoleRecord] = snapshot
      .as_deref()
      .map_or(catalog.role_li.as_slice(), |snapshot| {
        snapshot.role_li.as_slice()
      });
    let mut def_map = HashMap::default();
    let tier2_li = engine
      .tier2
      .sql_function_li(org_id, DatabaseId::new(auth.db_id.get()));
    for routine in &tier2_li {
      let sig_text = routine.sig_text();
      let key = routine.runtime_key();
      if def_map.contains_key(&key) {
        continue;
      }
      let (owner, definer_error) = if routine.security_definer {
        let owner_id =
          engine
            .tier2
            .routine_owner_of(org_id, DatabaseId::new(auth.db_id.get()), &sig_text);
        let role =
          owner_id.and_then(|owner_id| role_li.iter().find(|role| role.role_id == owner_id));
        match definer_identity_in(auth, &sig_text, owner_id, role, now_micro) {
          Ok((identity, bypass)) => (Some((identity, bypass)), None),
          Err(diag) => (None, Some((diag.sqlstate, diag.message.to_string()))),
        }
      } else {
        (None, None)
      };
      let (def_bind_ctx, def_role_ctx) = match &owner {
        Some((identity, bypass)) => (
          bind_context(identity, guc),
          RoleContext {
            role_id: RoleId::new(identity.principal_id.get()),
            is_superuser: identity.is_superuser,
            bypass_rls: *bypass,
            cap_mask: if identity.is_superuser || identity.is_system {
              CapMask::from_raw(CAP_TENANT_ADMIN)
            } else {
              CapMask::from_raw(0)
            },
          },
        ),
        None => (bind_ctx.clone(), role_ctx),
      };
      if let Ok(plan) = bind_sql(
        catalog.as_ref(),
        def_bind_ctx,
        def_role_ctx,
        &routine.exec_body,
      ) {
        def_map.insert(
          key,
          SqlUdfDef {
            plan,
            returns_set: routine.returns_set,
            out_col_li: routine.out_col_li.clone(),
            sig_text,
            owner: owner.map(|(identity, _)| identity),
            definer_error,
          },
        );
      }
    }
    let eval = Rc::new(Self {
      sys_host,
      def_map,
      depth: Cell::new(0),
      now_micro,
      caller,
      host_src,
      budget: Cell::new(None),
      self_weak: RefCell::new(Rc::clone(&udf_slot)),
      definer_host_map: RefCell::new(HashMap::default()),
    });
    *udf_slot.borrow_mut() = Some(Rc::downgrade(&eval));
    eval
  }

  /// Publishes the explicit statement deadline to every hosted callback.
  pub(crate) fn set_budget(&self, budget: TimeoutBudget) {
    self.budget.set(Some(budget));
    self.sys_host.set_budget(budget);
    for host in self.definer_host_map.borrow().values() {
      host.set_budget(budget);
    }
  }

  /// System host of one routine's execution identity.
  fn def_host(&self, def: &SqlUdfDef) -> PluginResult<Rc<PgHost<B>>> {
    let Some(owner) = &def.owner else {
      return Ok(Rc::clone(&self.sys_host));
    };
    let owner_role_id = RoleId::new(owner.principal_id.get());
    if let Some(host) = self.definer_host_map.borrow().get(&owner_role_id).cloned() {
      return Ok(host);
    }
    let self_weak = Rc::clone(&*self.self_weak.borrow());
    let host = build_sys_host_for_part(PartSysHostReq {
      engine: &self.host_src.engine,
      auth: owner,
      catalog: self.host_src.catalog.as_ref(),
      sequence: &self.host_src.sequence,
      guc: &self.host_src.guc,
      guc_update_li: self.host_src.guc_update_li.clone(),
      backend_pid: self.host_src.backend_pid,
      listening_channel_li: &self.host_src.listening_channel_li,
      udf_eval: UdfHook::Weak(self_weak),
      abort: self.host_src.abort.clone(),
    });
    if let Some(budget) = self.budget.get() {
      host.set_budget(budget);
    }
    self
      .definer_host_map
      .borrow_mut()
      .insert(owner_role_id, Rc::clone(&host));
    Ok(host)
  }

  /// Evaluates one routine body for a scalar callback.
  pub(crate) fn eval_scalar(&self, key: &str, arg_li: &[OwnedDatum]) -> PluginResult<OwnedDatum> {
    let row_li = self.eval_def(key, arg_li)?;
    Ok(
      row_li
        .into_iter()
        .next()
        .and_then(|mut row| row.drain(..).next())
        .unwrap_or(OwnedDatum::Null),
    )
  }

  /// Evaluates one routine body for a set-returning callback.
  pub(crate) fn eval_set(
    &self,
    key: &str,
    arg_li: &[OwnedDatum],
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    self.eval_def(key, arg_li)
  }

  fn eval_def(&self, key: &str, arg_li: &[OwnedDatum]) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let depth = self.depth.get();
    if depth >= SQL_UDF_DEPTH {
      return Err(plugin_err(
        "54001",
        "LANGUAGE sql recursion exceeds the maximum depth".to_owned(),
      ));
    }
    let Some(def) = self.def_map.get(key) else {
      return Err(plugin_err(
        "42883",
        format!("function \"{key}\" does not exist"),
      ));
    };
    if let Some((sqlstate, message)) = &def.definer_error {
      return Err(plugin_err(sqlstate, message.clone()));
    }
    let check_auth = def.owner.as_ref().unwrap_or(&self.caller);
    check_billing_privilege(&def.plan, check_auth)
      .map_err(|diag| plugin_err(diag.sqlstate, diag.message.to_string()))?;
    // `EXECUTE` is checked against the caller before any definer identity is
    // assumed, so the owner's privileges never authorize the call itself.
    check_execute(&self.host_src.engine, &self.caller, &def.sig_text)
      .map_err(|diag| plugin_err(diag.sqlstate, diag.message.to_string()))?;
    let host = self.def_host(def)?;
    self.depth.set(depth.saturating_add(1));
    let env = self.eval_env(host.as_ref());
    let checkpoint = self.sync_checkpoint();
    let res = self.eval_plan(def, arg_li, &env, &checkpoint);
    self.depth.set(depth);
    res
  }

  /// Combines the routine's explicit statement state with any active scope.
  fn sync_checkpoint(&self) -> SyncCheckpoint {
    let active = SyncCheckpoint::current();
    let budget = match (self.budget.get(), active.as_ref()) {
      (Some(budget), _) => budget,
      (None, Some(checkpoint)) => checkpoint.budget(),
      (None, None) => TimeoutBudget::empty(),
    };
    let abort = self
      .host_src
      .abort
      .clone()
      .or_else(|| active.as_ref().and_then(|checkpoint| checkpoint.abort()));
    SyncCheckpoint::new(budget, abort)
  }

  /// Shared evaluation environment of one routine host.
  ///
  /// The host is the common executor dispatch: nested `__sql_udf:` calls
  /// resolve through its plugin registry, builtin and plugin GUC writes go
  /// through the real session staging, and diagnostics keep their SQLSTATE.
  fn eval_env<'a>(&self, host: &'a PgHost<B>) -> EvalEnv<'a, PgHostProvider<B>> {
    EvalEnv {
      host: Some(host),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(self.now_micro),
      effect: host.effect(),
    }
  }

  fn eval_plan(
    &self,
    def: &SqlUdfDef,
    arg_li: &[OwnedDatum],
    env: &EvalEnv<'_, PgHostProvider<B>>,
    checkpoint: &SyncCheckpoint,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let plan_ref = PlanIr::as_ref(&def.plan);
    let slot = SlotValue {
      param_li: arg_li.to_vec(),
      ..SlotValue::default()
    };
    let mut row_li = self.eval_node(&plan_ref, def.plan.root(), &slot, env, checkpoint)?;
    if !def.returns_set {
      row_li.truncate(1);
    } else if def.out_col_li.is_empty() && row_li.first().is_some_and(|row| row.len() > 1) {
      let mut narrowed = Vec::with_capacity(row_li.len());
      for (row_idx, mut row) in row_li.into_iter().enumerate() {
        tick(checkpoint, row_idx)?;
        let first = match row.drain(..).next() {
          Some(value) => value,
          None => OwnedDatum::Null,
        };
        narrowed.push(vec![first]);
      }
      row_li = narrowed;
    }
    Ok(row_li)
  }

  fn eval_node(
    &self,
    plan: &PlanRef<'_>,
    id: PlanId,
    slot: &SlotValue,
    env: &EvalEnv<'_, PgHostProvider<B>>,
    checkpoint: &SyncCheckpoint,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let Some(node) = plan.node(id) else {
      return Err(plugin_err(
        "XX000",
        "SQL UDF plan node is missing".to_owned(),
      ));
    };
    let eval = plan_eval::PlanEval {
      slot,
      env: *env,
      checkpoint,
    };
    match node {
      PlanNode::SingleRow => Ok(vec![Vec::new()]),
      PlanNode::Values(values) => {
        let start = values.item_li.start as usize;
        let end = values.item_li.end as usize;
        let width = values.col_len.max(1) as usize;
        let expr_li = plan.expr_ref_li.get(start..end).unwrap_or_default();
        plan_eval::values_rows(plan, expr_li, width, &eval)
      }
      PlanNode::Project { input, item_li } => {
        let row_li = self.eval_node(plan, *input, slot, env, checkpoint)?;
        let item_li = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .unwrap_or_default();
        plan_eval::project_rows(plan, row_li, item_li, None, &eval)
      }
      PlanNode::Filter { input, pred } => {
        let row_li = self.eval_node(plan, *input, slot, env, checkpoint)?;
        plan_eval::filter_rows(plan, row_li, *pred, &eval)
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        if ties.is_some() {
          return Err(plugin_err(
            "0A000",
            "FETCH FIRST ... WITH TIES is not supported in SQL function plan evaluation".to_owned(),
          ));
        }
        let row_li = self.eval_node(plan, *input, slot, env, checkpoint)?;
        plan_eval::limit_rows(plan, row_li, *limit, *offset, &eval)
      }
      PlanNode::TableFunc(func) => self.eval_table_func(plan, func, slot, env, checkpoint),
      PlanNode::Aggregate(agg) => {
        let row_li = self.eval_node(plan, agg.input, slot, env, checkpoint)?;
        let ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
          .unwrap_or_default();
        let mut out_row = Vec::with_capacity(ref_slice.len());
        for &agg_idx in ref_slice {
          let item = plan
            .agg_item_li
            .get(agg_idx as usize)
            .ok_or_else(|| plugin_err("XX000", "aggregate item is invalid".to_owned()))?;
          let value = match item.func {
            AggFunc::Count => {
              let cnt = plan_eval::count_non_null(plan, &row_li, item.arg, &eval)?;
              OwnedDatum::Int8(cnt)
            }
            _ => {
              return Err(plugin_err(
                "0A000",
                "SQL UDF aggregate is not supported".to_owned(),
              ));
            }
          };
          out_row.push(value);
        }
        Ok(vec![out_row])
      }
      _ => Err(plugin_err(
        "0A000",
        "SQL UDF body must be a pure expression, SRF or aggregate".to_owned(),
      )),
    }
  }

  fn eval_table_func(
    &self,
    plan: &PlanRef<'_>,
    func: &anydb_plan::TableFuncNode,
    slot: &SlotValue,
    env: &EvalEnv<'_, PgHostProvider<B>>,
    checkpoint: &SyncCheckpoint,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let expr_li = plan
      .expr_ref_li
      .get(func.arg_li.start as usize..func.arg_li.end as usize)
      .unwrap_or_default();
    let mut arg_val_li = Vec::with_capacity(expr_li.len());
    let mut arg_step = 0usize;
    for &expr in expr_li {
      tick(checkpoint, arg_step)?;
      arg_step = arg_step.saturating_add(1);
      arg_val_li.push(eval_expr_env(plan, expr, &[], slot, *env).map_err(exec_plugin_err)?);
    }
    let mut table_step = 0usize;
    let mut table_tick = |_step: usize| {
      let step = table_step;
      table_step = table_step.saturating_add(1);
      checkpoint.tick(step)
    };
    let col_li: Vec<Vec<OwnedDatum>> = match func.func {
      TableFunc::GenerateSeries => {
        vec![generate_series_tick(&arg_val_li, &mut table_tick).map_err(exec_plugin_err)?]
      }
      TableFunc::GenerateSubscripts => {
        vec![generate_subscripts_tick(&arg_val_li, &mut table_tick).map_err(exec_plugin_err)?]
      }
      TableFunc::Unnest | TableFunc::RowsFrom => {
        let mut out = Vec::with_capacity(arg_val_li.len());
        for arg in &arg_val_li {
          out.push(datum_element_li_tick(arg, &mut table_tick).map_err(exec_plugin_err)?);
        }
        out
      }
      TableFunc::JsonbEach | TableFunc::JsonbEachText => {
        jsonb_each_col_li_tick(func.func, arg_val_li.first().cloned(), &mut table_tick)
          .map_err(exec_plugin_err)?
      }
      TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText => {
        vec![
          jsonb_array_element_li_tick(func.func, arg_val_li.first().cloned(), &mut table_tick)
            .map_err(exec_plugin_err)?,
        ]
      }
      TableFunc::JsonbObjectKeys => {
        vec![
          jsonb_object_key_li_tick(arg_val_li.first().cloned(), &mut table_tick)
            .map_err(exec_plugin_err)?,
        ]
      }
      TableFunc::JsonEach
      | TableFunc::JsonToRecord
      | TableFunc::JsonToRecordset
      | TableFunc::JsonbToRecord
      | TableFunc::JsonbToRecordset => {
        return Err(plugin_err(
          "0A000",
          "record-producing table function inside a LANGUAGE sql body".to_owned(),
        ));
      }
      TableFunc::ExtSrf => {
        return Err(plugin_err(
          "0A000",
          "external SRF inside a LANGUAGE sql body".to_owned(),
        ));
      }
    };
    let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
    let col_cnt = (col_li.len() + usize::from(func.ordinality)).max(func.col_len as usize);
    let mut out = Vec::with_capacity(row_cnt);
    let mut step = 0usize;
    for row_idx in 0..row_cnt {
      tick(checkpoint, step)?;
      step = step.saturating_add(1);
      let mut row = Vec::with_capacity(col_cnt);
      for col in &col_li {
        tick(checkpoint, step)?;
        step = step.saturating_add(1);
        row.push(col.get(row_idx).cloned().unwrap_or(OwnedDatum::Null));
      }
      if func.ordinality {
        row.push(OwnedDatum::Int8(
          i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
        ));
      }
      while row.len() < col_cnt {
        row.push(OwnedDatum::Null);
      }
      out.push(row);
    }
    Ok(out)
  }
}

/// Builds one `LANGUAGE sql` plugin definition over the given registration.
pub(crate) fn build_udf_def<B: KvStore + Clone + 'static>(
  routine: &SqlRoutine,
  hook: UdfHook<'_, B>,
) -> PluginFuncDef {
  let vol = match routine.volatile {
    'i' => PluginVolatility::Immutable,
    's' => PluginVolatility::Stable,
    _ => PluginVolatility::Volatile,
  };
  let key = routine.runtime_key();
  let arg_ty_li = routine.arg_ty_li.clone();
  let ret_ty = routine.ret_ty;
  if routine.returns_set {
    let out_col_li: Vec<_> = routine
      .out_col_li
      .iter()
      .map(|(name, ty)| anydb_spi_plugin::PluginOutCol {
        name: Cow::Owned(name.clone()),
        ty: *ty,
      })
      .collect();
    match hook {
      UdfHook::Strong(eval) => {
        let cell = Rc::clone(eval);
        let runtime_key = key.clone();
        PluginFuncDef::set(
          key,
          arg_ty_li,
          ret_ty,
          out_col_li,
          Rc::new(move |arg_li, _ctx, out: &mut PluginSetBuf| {
            let base_args: Vec<_> = arg_li.iter().copied().map(spi_datum_to_base).collect();
            let rows = cell.eval_set(&runtime_key, &base_args)?;
            out.clear();
            out.reserve_rows(rows.len(), rows.first().map_or(0, Vec::len));
            for row in rows {
              out.push_row_iter(row.into_iter().map(base_to_spi_datum))?;
            }
            Ok(())
          }),
        )
        .with_strict(routine.strict)
        .with_volatility(vol)
      }
      UdfHook::Weak(slot) => {
        let runtime_key = key.clone();
        PluginFuncDef::set(
          key,
          arg_ty_li,
          ret_ty,
          out_col_li,
          Rc::new(move |arg_li, _ctx, out: &mut PluginSetBuf| {
            let cell = upgrade_udf(&slot)?;
            let base_args: Vec<_> = arg_li.iter().copied().map(spi_datum_to_base).collect();
            let rows = cell.eval_set(&runtime_key, &base_args)?;
            out.clear();
            out.reserve_rows(rows.len(), rows.first().map_or(0, Vec::len));
            for row in rows {
              out.push_row_iter(row.into_iter().map(base_to_spi_datum))?;
            }
            Ok(())
          }),
        )
        .with_strict(routine.strict)
        .with_volatility(vol)
      }
    }
  } else {
    match hook {
      UdfHook::Strong(eval) => {
        let cell = Rc::clone(eval);
        let runtime_key = key.clone();
        PluginFuncDef::scalar(
          key,
          arg_ty_li,
          ret_ty,
          Rc::new(move |arg_li, _ctx| {
            let base_args: Vec<_> = arg_li.iter().copied().map(spi_datum_to_base).collect();
            let out = cell.eval_scalar(&runtime_key, &base_args)?;
            Ok(base_to_spi_datum(out))
          }),
        )
        .with_strict(routine.strict)
        .with_volatility(vol)
      }
      UdfHook::Weak(slot) => {
        let runtime_key = key.clone();
        PluginFuncDef::scalar(
          key,
          arg_ty_li,
          ret_ty,
          Rc::new(move |arg_li, _ctx| {
            let cell = upgrade_udf(&slot)?;
            let base_args: Vec<_> = arg_li.iter().copied().map(spi_datum_to_base).collect();
            let out = cell.eval_scalar(&runtime_key, &base_args)?;
            Ok(base_to_spi_datum(out))
          }),
        )
        .with_strict(routine.strict)
        .with_volatility(vol)
      }
    }
  }
}

/// Upgrades the late-bound evaluator of one weak registration.
fn upgrade_udf<B: KvStore + Clone + 'static>(
  slot: &UdfEvalSlot<B>,
) -> PluginResult<Rc<SqlUdfEval<B>>> {
  slot
    .borrow()
    .as_ref()
    .and_then(Weak::upgrade)
    .ok_or_else(|| {
      plugin_err(
        "XX000",
        "LANGUAGE sql routine evaluator is no longer alive".to_owned(),
      )
    })
}
