//! Static system-view provider carrying the plugin SPI sink of one statement.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem::take,
  str,
};
use std::{borrow::Cow, rc::Rc};

use anydb_base::{DatabaseId, Oid, OidMap, OrgId, OwnedDatum, SqlArray, SqlType, TimeoutBudget};
use anydb_exec::{DataRow, Error as ExecError, SysViewError, SysViewHostSpi};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, ProtoError, RecordField, RecordFieldValue, decode_record_binary,
  encode_datum_text, encode_datum_typed, encode_record_binary,
};
use anydb_pg_sysview::{
  AdvisoryCall, AdvisoryOp, AdvisoryReply, Error as SysviewError, GucWrite, PgSysViewProvider,
  SequenceRefill, SequenceState, eval_aclexplode,
};
#[cfg(feature = "pg_trgm")]
use anydb_plugin::PgTrgmPlugin;
use anydb_plugin_core::{PluginAbort, PluginRegistry};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginResult, PluginScope,
  PluginSqlResult,
};
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, Datum as SpiDatum, OwnedDatum as SpiOwnedDatum, TenantId,
};
use anydb_sql_dialect::SysViewProviderSpi;
use hio_sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;

#[cfg(feature = "pg_trgm")]
use super::scalar_cache::{TrgmCacheCtx, prewarm_trgm_thresh_slot, resolve_trgm_thresh_cached};
use super::{
  GucUpdateLi,
  scalar_cache::{
    CachedScalarDispatch, INLINE_SCALAR_ARG_CAP, NumericSpan, ScalarTargetCache, note_trgm_dyn_guc,
    note_trgm_guc_read, note_trgm_str_clone, resolve_or_cache_scalar,
  },
};
use crate::{
  engine::EngineCtx,
  pl_host::SpiCache,
  static_rel::{
    base_to_spi_datum, encode_base_numerics, fill_borrowed_spi_args, spi_to_base_datum,
  },
};

/// Engine handles a query-scoped provider needs for distributed waits.
///
/// The associated types keep the lease-store and sequence runtimes static:
/// they are named through the projection, so no callback is boxed or erased.
pub(crate) trait EngineHooks {
  /// Lease-store callback of one session.
  type Advisory: AdvisoryCall + 'static;
  /// Sequence reservation callback of one session.
  type Refill: SequenceRefill + 'static;

  /// Builds the lease-store callback of one session.
  fn advisory_call(
    &self,
    org: OrgId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
  ) -> Self::Advisory;

  /// Builds the sequence reservation callback of one session.
  fn sequence_refill(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    budget: TimeoutBudget,
  ) -> Self::Refill;
}

/// Unavailable lease-store hook used by standalone routine hosts.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct UnavailableAdvisory;

impl AdvisoryCall for UnavailableAdvisory {
  async fn call(&self, _op: AdvisoryOp) -> anydb_pg_sysview::Result<AdvisoryReply> {
    Err(SysviewError::InvalidArgument {
      function: String::from("pg_advisory_lock"),
      reason: "distributed advisory host is not attached",
    })
  }
}

/// Unavailable sequence reservation hook used by standalone routine hosts.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct UnavailableRefill;

impl SequenceRefill for UnavailableRefill {
  async fn refill(&self) -> anydb_pg_sysview::Result<()> {
    Err(SysviewError::NotFound(String::from("sequence refill host")))
  }
}

/// Static system-view provider that also carries the plugin SPI sink of one
/// statement.
///
/// The wrapper keeps [`PgSysViewProvider`] free of engine and plugin types
/// while giving the executor a concrete, non-dynamic implementation of both
/// the compile-time and the session-bound system-view contracts.
#[derive(Clone)]
pub(crate) struct PgExecProvider<B: KvStore + Clone + 'static, A, Q> {
  inner: PgSysViewProvider,
  /// Session sink of staged plugin GUC writes; `None` when no live statement
  /// owns this provider, which drops the assignment at statement end.
  pub(super) guc_update_li: Option<GucUpdateLi>,
  spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
  advisory_call: A,
  sequence_refill: Q,
  acl_strict: bool,
  abort: PluginAbort,
  plugin_reg: Option<Rc<RefCell<PluginRegistry>>>,
  scalar_cache: RefCell<ScalarTargetCache>,
  guc_epoch: Cell<u64>,
  spi_args_buf: RefCell<Vec<SpiOwnedDatum>>,
  numeric_scratch: RefCell<Vec<u8>>,
  numeric_span_scratch: RefCell<Vec<NumericSpan>>,
}

/// Query-scoped provider with the engine's real distributed hooks.
pub(crate) type PgQueryProvider<B> =
  PgExecProvider<B, <EngineCtx<B> as EngineHooks>::Advisory, <EngineCtx<B> as EngineHooks>::Refill>;

/// Standalone routine provider; distributed waits are not driven there.
pub(crate) type PgHostProvider<B> = PgExecProvider<B, UnavailableAdvisory, UnavailableRefill>;

impl<B: KvStore + Clone + 'static, A, Q> PgExecProvider<B, A, Q> {
  /// Builds a query-scoped provider.
  pub(crate) fn new(
    inner: PgSysViewProvider,
    guc_update_li: Option<GucUpdateLi>,
    spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
    advisory_call: A,
    sequence_refill: Q,
  ) -> Self {
    Self {
      inner,
      guc_update_li,
      spi_cache,
      advisory_call,
      sequence_refill,
      acl_strict: false,
      abort: PluginAbort::none(),
      plugin_reg: None,
      scalar_cache: RefCell::new(ScalarTargetCache::default()),
      guc_epoch: Cell::new(0),
      spi_args_buf: RefCell::new(Vec::new()),
      numeric_scratch: RefCell::new(Vec::new()),
      numeric_span_scratch: RefCell::new(Vec::new()),
    }
  }

  /// Builds a provider for standalone routine hosts without an SPI cache.
  pub(crate) fn base(inner: PgSysViewProvider, advisory_call: A, sequence_refill: Q) -> Self {
    Self::new(inner, None, None, advisory_call, sequence_refill)
  }

  fn resolve_cached_scalar(
    &self,
    name: &str,
    arg_cnt: usize,
    scope: PluginScope,
  ) -> Option<CachedScalarDispatch> {
    resolve_or_cache_scalar(
      &self.scalar_cache,
      self.plugin_reg.as_ref(),
      scope,
      name,
      arg_cnt,
    )
  }

  #[cfg(feature = "pg_trgm")]
  fn trgm_cache_ctx(&self, scope: PluginScope) -> TrgmCacheCtx<'_> {
    TrgmCacheCtx {
      cache: &self.scalar_cache,
      guc_update_li: self.guc_update_li.as_ref(),
      plugin_reg: self.plugin_reg.as_ref(),
      guc_epoch: self.guc_epoch.get(),
      scope,
    }
  }

  #[cfg(feature = "pg_trgm")]
  pub(super) fn prewarm_trgm_scalar(
    &self,
    name: &str,
    arg_cnt: usize,
    scope: PluginScope,
    seen_mask: &mut u8,
  ) {
    prewarm_trgm_thresh_slot(
      self.trgm_cache_ctx(scope),
      name,
      arg_cnt,
      seen_mask,
      |key| self.inner.setting(key),
    );
  }

  fn invoke_cached_target(
    &self,
    target: &CachedScalarDispatch,
    args: &[SpiDatum<'_>],
    scope: PluginScope,
  ) -> PluginResult<SpiOwnedDatum>
  where
    A: AdvisoryCall + 'static,
    Q: SequenceRefill + 'static,
  {
    #[cfg(feature = "pg_trgm")]
    if let CachedScalarDispatch::TrgmThresh { op_kind, slot } = target {
      let thresh = resolve_trgm_thresh_cached(self.trgm_cache_ctx(scope), *slot, |key| {
        self.inner.setting(key)
      })?;
      return PgTrgmPlugin::eval_thresh_op(*op_kind, args, thresh);
    }
    let mut host = ExecPluginHost {
      provider: self,
      scope,
    };
    match target {
      #[cfg(feature = "pg_trgm")]
      CachedScalarDispatch::TrgmThresh { .. } => Ok(SpiOwnedDatum::Null),
      CachedScalarDispatch::Ptr(ptr) => ptr(args, &mut host),
      CachedScalarDispatch::Tagged(ptr, tag) => ptr(*tag, args, &mut host),
      CachedScalarDispatch::Dynamic(func) => func(args, &mut host),
    }
  }

  /// Marks whether database strict ACL checks apply to builtin sequence calls.
  pub(crate) fn with_acl_strict(mut self, acl_strict: bool) -> Self {
    self.acl_strict = acl_strict;
    self
  }

  /// Attaches a cooperative abort handle observed by plugin host calls.
  pub(crate) fn with_abort(mut self, abort: PluginAbort) -> Self {
    self.abort = abort;
    self
  }

  /// Attaches the query plugin registry carrying live Rust/SQL/C function handlers.
  pub(crate) fn with_plugin_reg(mut self, reg: Rc<RefCell<PluginRegistry>>) -> Self {
    self.plugin_reg = Some(reg);
    self
  }
}

impl<B: KvStore + Clone + 'static, A: 'static, Q: 'static> SysViewProviderSpi
  for PgExecProvider<B, A, Q>
{
  fn is_system_schema(schema: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_system_schema(schema)
  }
  fn implicit_system_schema() -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::implicit_system_schema()
  }
  fn system_schema_id() -> anydb_base::SchemaId {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_id()
  }
  fn system_schema_name() -> &'static str {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name()
  }
  fn system_schema_of(schema: &str) -> Option<anydb_base::SchemaId> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_of(schema)
  }
  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name_of(schema)
  }
  fn system_schema_name_of_id(schema_id: anydb_base::SchemaId) -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name_of_id(schema_id)
  }
  fn is_system_relation(schema: &str, name: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_system_relation(schema, name)
  }
  fn is_billing_view(view_id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_billing_view(view_id)
  }
  fn is_org_scope_view(view_id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_org_scope_view(view_id)
  }
  fn is_readonly_system_id(id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_readonly_system_id(id)
  }
  fn is_typeof_fn(name: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_typeof_fn(name)
  }
}

impl<B: KvStore + Clone + 'static, A: AdvisoryCall + 'static, Q: SequenceRefill + 'static>
  SysViewHostSpi for PgExecProvider<B, A, Q>
{
  type ScanCursor = <PgSysViewProvider as SysViewHostSpi>::ScanCursor;

  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> anydb_exec::Result<OwnedDatum> {
    if name.eq_ignore_ascii_case("anydb_cron_cmd") || name.eq_ignore_ascii_case("anydb_cron_db") {
      #[derive(icode::Decode)]
      enum CronWireAction {
        DbCmd { db_name: String, cmd: String },
        WorkerFn { target: String, payload: Vec<u8> },
      }
      let raw = match arg_li.first() {
        Some(OwnedDatum::Bytea(b)) => b.as_slice(),
        Some(OwnedDatum::Null) | None => return Ok(OwnedDatum::Null),
        _ => return Err(ExecError::Invalid("invalid cron action argument")),
      };
      let decoded: CronWireAction =
        icode::decode(raw).map_err(|_| ExecError::Invalid("corrupt cron action payload"))?;
      let text = if name.eq_ignore_ascii_case("anydb_cron_cmd") {
        match decoded {
          CronWireAction::DbCmd { cmd, .. } => cmd,
          CronWireAction::WorkerFn { target, payload } => {
            let _ = payload;
            format!("worker:///{target}")
          }
        }
      } else {
        match decoded {
          CronWireAction::DbCmd { db_name, .. } => db_name,
          CronWireAction::WorkerFn { .. } => String::new(),
        }
      };
      return Ok(OwnedDatum::Text(text.into()));
    }
    if name.eq_ignore_ascii_case("aclexplode") {
      let row_li =
        eval_aclexplode(&self.inner.ctx, &self.inner.source, arg_li).map_err(to_exec_error)?;
      let mut record_li = Vec::with_capacity(row_li.len());
      for row in row_li {
        let encoded = self.encode_record(&[
          (SqlType::Oid, OwnedDatum::Oid(row.grantor)),
          (SqlType::Oid, OwnedDatum::Oid(row.grantee)),
          (SqlType::Text, OwnedDatum::Text(row.privilege_type.into())),
          (SqlType::Bool, OwnedDatum::Bool(row.is_grantable)),
        ])?;
        record_li.push(encoded);
      }
      return SqlArray::from_owned_slice(SqlType::Bytea, &record_li)
        .map(OwnedDatum::Array)
        .map_err(|_| ExecError::Invalid("aclexplode record array"));
    }
    if self.acl_strict && matches!(name, "nextval" | "currval" | "setval") {
      let req_priv = match name {
        "currval" => "USAGE,SELECT",
        "setval" => "UPDATE",
        _ => "USAGE,UPDATE",
      };
      if let Some(arg) = arg_li.first().filter(|d| !matches!(d, OwnedDatum::Null)) {
        let priv_arg = OwnedDatum::Text(LocalHipStr::from(req_priv));
        if let Ok(OwnedDatum::Bool(false)) = self
          .inner
          .eval_builtin("has_sequence_privilege", &[arg.clone(), priv_arg])
        {
          let exists = match arg {
            OwnedDatum::Text(s) => self.inner.resolve_relation_id(s.as_str()).is_ok(),
            OwnedDatum::Oid(v) | OwnedDatum::Uint4(v) => {
              self.inner.resolve_relation_id(&v.to_string()).is_ok()
            }
            OwnedDatum::Uint8(v) => self.inner.resolve_relation_id(&v.to_string()).is_ok(),
            OwnedDatum::Int4(v) => *v > 0 && self.inner.resolve_relation_id(&v.to_string()).is_ok(),
            OwnedDatum::Int8(v) => *v > 0 && self.inner.resolve_relation_id(&v.to_string()).is_ok(),
            _ => false,
          };
          if exists {
            return Err(ExecError::SysView(Box::new(SysViewError {
              sqlstate: "42501",
              message: "permission denied for sequence".into(),
            })));
          }
        }
      }
    }
    if name.eq_ignore_ascii_case("set_config") {
      self.guc_epoch.set(self.guc_epoch.get().wrapping_add(1));
    }
    self.inner.eval_builtin(name, arg_li)
  }

  fn resolve_relation_id(&self, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_relation_id(text)
  }

  fn resolve_namespace_id(&self, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_namespace_id(text)
  }

  fn resolve_reg_id(&self, target: SqlType, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_reg_id(target, text)
  }

  fn render_reg_name(&self, target: SqlType, oid: u32) -> anydb_exec::Result<String> {
    self.inner.render_reg_name(target, oid)
  }

  fn encode_record(&self, field_li: &[(SqlType, OwnedDatum)]) -> anydb_exec::Result<OwnedDatum> {
    let mut value_li = Vec::with_capacity(field_li.len());
    for (ty, value) in field_li {
      let payload = if value.is_null() {
        None
      } else {
        let mut buf = Vec::new();
        encode_datum_typed(*ty, value.as_datum(), FormatCode::Binary, &mut buf)
          .map_err(record_error)?;
        Some(buf)
      };
      value_li.push(RecordFieldValue::new(OidMap::oid(*ty), payload));
    }
    let field_li: Vec<RecordField<'_>> = value_li
      .iter()
      .map(|field| RecordField::new(field.oid, field.payload.as_deref()))
      .collect();
    let mut out = Vec::new();
    encode_record_binary(&field_li, &mut out).map_err(record_error)?;
    Ok(OwnedDatum::Bytea(out.into()))
  }

  fn render_record_text(&self, payload: &[u8]) -> anydb_exec::Result<String> {
    let field_li = decode_record_binary(payload).map_err(record_error)?;
    let mut decode_buf = DecodeBuf::new();
    let mut out = String::from("(");
    let mut cell = Vec::new();
    for (index, field) in field_li.iter().enumerate() {
      if index != 0 {
        out.push(',');
      }
      let Some(raw) = field.payload.as_deref() else {
        continue;
      };
      cell.clear();
      match OidMap::from_oid(field.oid) {
        Some(ty) => {
          let datum = decode_buf.decode_binary(ty, raw).map_err(record_error)?;
          encode_datum_text(datum, &mut cell).map_err(record_error)?;
        }
        None => cell.extend_from_slice(raw),
      }
      let text = str::from_utf8(&cell).map_err(|_| ExecError::Invalid("record text"))?;
      push_composite_field(&mut out, text);
    }
    out.push(')');
    Ok(out)
  }

  fn decode_record_field(
    &self,
    payload: &[u8],
    index: usize,
    target_ty: SqlType,
  ) -> anydb_exec::Result<OwnedDatum> {
    let field_li = decode_record_binary(payload).map_err(record_error)?;
    let Some(field) = field_li.get(index) else {
      return Err(ExecError::Invalid("record field index out of bounds"));
    };
    if field.oid != Oid(0) && field.oid != OidMap::oid(target_ty) {
      return Err(ExecError::Invalid("record field type mismatch"));
    }
    let Some(raw) = field.payload.as_deref() else {
      return Ok(OwnedDatum::Null);
    };
    let mut decode_buf = DecodeBuf::new();
    let datum = decode_buf
      .decode_binary(target_ty, raw)
      .map_err(record_error)?;
    Ok(OwnedDatum::from(datum))
  }

  fn setting(&self, name: &str) -> Option<String> {
    self.inner.setting(name)
  }

  fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> anydb_exec::Result<Self::ScanCursor> {
    self.inner.open_scan(view_id, key_opt)
  }

  fn next_scan_chunk(
    &self,
    scan: &mut Self::ScanCursor,
    limit: usize,
  ) -> anydb_exec::Result<Option<Vec<DataRow>>> {
    self.inner.next_scan_chunk(scan, limit)
  }

  fn exec_spi(
    &self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> anydb_spi_plugin::PluginResult<anydb_spi_plugin::PluginSqlResult> {
    if !read_only {
      self.scalar_cache.borrow_mut().clear();
      self.guc_epoch.set(self.guc_epoch.get().wrapping_add(1));
    }
    let Some(cache) = &self.spi_cache else {
      return self.inner.exec_spi(sql, read_only, max_row);
    };
    cache.borrow_mut().exec(sql, read_only, max_row)
  }

  fn eval_plugin_scalar(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    _func_def: &SpiPluginFuncDef,
    scope: PluginScope,
  ) -> anydb_exec::Result<OwnedDatum> {
    let Some(target) = self.resolve_cached_scalar(name, arg_li.len(), scope) else {
      return self.inner.eval_builtin(name, arg_li);
    };
    let has_numeric = arg_li
      .iter()
      .any(|datum| matches!(datum, OwnedDatum::Numeric(_)));
    let mut num_buf = if has_numeric {
      let mut buf = take(&mut *self.numeric_scratch.borrow_mut());
      let mut spans = take(&mut *self.numeric_span_scratch.borrow_mut());
      encode_base_numerics(arg_li, &mut buf, &mut spans);
      Some((buf, spans))
    } else {
      None
    };
    let (numeric_slice, span_slice): (&[u8], &[NumericSpan]) = match num_buf.as_ref() {
      Some((buf, spans)) => (buf.as_slice(), spans.as_slice()),
      None => (&[], &[]),
    };

    let outcome = if arg_li.len() <= INLINE_SCALAR_ARG_CAP {
      let mut stack_args = [SpiDatum::Null; INLINE_SCALAR_ARG_CAP];
      let borrowed = &mut stack_args[..arg_li.len()];
      fill_borrowed_spi_args(arg_li, borrowed, numeric_slice, span_slice);
      self.invoke_cached_target(&target, borrowed, scope)
    } else {
      let mut heap_args = vec![SpiDatum::Null; arg_li.len()];
      fill_borrowed_spi_args(arg_li, &mut heap_args, numeric_slice, span_slice);
      self.invoke_cached_target(&target, &heap_args, scope)
    };

    if let Some((mut buf, mut spans)) = num_buf.take() {
      buf.clear();
      spans.clear();
      let mut buf_slot = self.numeric_scratch.borrow_mut();
      if buf.capacity() > buf_slot.capacity() {
        *buf_slot = buf;
      }
      let mut span_slot = self.numeric_span_scratch.borrow_mut();
      if spans.capacity() > span_slot.capacity() {
        *span_slot = spans;
      }
    }

    outcome.map(spi_to_base_datum).map_err(plugin_err_to_exec)
  }

  fn eval_plugin_set(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    _func_def: &SpiPluginFuncDef,
    scope: PluginScope,
  ) -> anydb_exec::Result<Vec<Vec<OwnedDatum>>> {
    let core_def = self.plugin_reg.as_ref().and_then(|reg| {
      reg
        .borrow()
        .resolve_func_in(scope, name, arg_li.len())
        .cloned()
    });
    let Some(core_def) = core_def else {
      return Err(ExecError::Unsupported(
        "extension set-returning functions require a plugin host",
      ));
    };
    let mut spi_args = take(&mut *self.spi_args_buf.borrow_mut());
    spi_args.clear();
    spi_args.extend(arg_li.iter().cloned().map(base_to_spi_datum));
    let mut host = ExecPluginHost {
      provider: self,
      scope,
    };
    let res = core_def
      .handler
      .call_set(name, &spi_args, &mut host)
      .map_err(plugin_err_to_exec);
    spi_args.clear();
    let mut slot = self.spi_args_buf.borrow_mut();
    if spi_args.capacity() > slot.capacity() {
      *slot = spi_args;
    }
    let rows = res?;
    Ok(
      rows
        .into_iter()
        .map(|row| row.into_iter().map(spi_to_base_datum).collect())
        .collect(),
    )
  }

  fn sync_plugin_guc(&self, name: &str, value: &str) {
    self.guc_epoch.set(self.guc_epoch.get().wrapping_add(1));
    if let Some(staged) = &self.guc_update_li {
      // Never write the core-shared registry: stage the assignment so the
      // owning session can apply it to its private GUC map after the statement.
      staged.borrow_mut().push(GucWrite {
        key: name.to_ascii_lowercase(),
        value: Some(value.to_owned()),
        is_local: false,
      });
    }
  }

  fn eval_typeof(
    &self,
    value: &OwnedDatum,
    fallback_ty: SqlType,
  ) -> anydb_exec::Result<OwnedDatum> {
    self.inner.eval_typeof(value, fallback_ty)
  }

  fn wait_advisory(&self) -> impl Future<Output = anydb_exec::Result<()>> {
    let remote = self.inner.advisory_remote().cloned();
    let notify = self.inner.take_advisory_notify();
    let call = &self.advisory_call;
    async move {
      if let Some(remote) = remote {
        return remote.resolve_pending(call).await.map_err(to_exec_error);
      }
      if let Some(notify) = notify {
        notify.notified().await;
      }
      Ok(())
    }
  }

  fn refill_sequence(&self) -> impl Future<Output = anydb_exec::Result<()>> {
    let refill = &self.sequence_refill;
    async move {
      anydb_base::cold_pin(|| refill.refill())
        .await
        .map_err(to_exec_error)
    }
  }

  fn begin_eval(&self) {
    self.inner.begin_eval();
  }

  fn reset_eval_cursor(&self) {
    self.inner.reset_eval_cursor();
  }

  fn finish_eval(&self) {
    self.inner.finish_eval();
  }
}

struct ExecPluginHost<'a, B: KvStore + Clone + 'static, A, Q> {
  provider: &'a PgExecProvider<B, A, Q>,
  scope: PluginScope,
}

impl<B: KvStore + Clone + 'static, A: AdvisoryCall + 'static, Q: SequenceRefill + 'static>
  PluginHost for ExecPluginHost<'_, B, A, Q>
{
  fn tenant_id(&self) -> TenantId {
    self.scope.tenant_id
  }

  fn db_id(&self) -> SpiDatabaseId {
    self.scope.db_id
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    note_trgm_dyn_guc();
    note_trgm_guc_read();
    if let Some(staged) = &self.provider.guc_update_li {
      for write in staged.borrow().iter().rev() {
        if write.key.eq_ignore_ascii_case(name) {
          if write.value.is_some() {
            note_trgm_str_clone();
          }
          return write.value.clone().map(Cow::Owned);
        }
      }
    }
    if let Some(val) = self.provider.setting(name) {
      note_trgm_str_clone();
      return Some(Cow::Owned(val));
    }
    self.provider.plugin_reg.as_ref().and_then(|reg| {
      reg.borrow().get_guc_in(self.scope, name).map(|v| {
        note_trgm_str_clone();
        Cow::Owned(v.to_owned())
      })
    })
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    self.provider.sync_plugin_guc(name, value);
  }

  fn exec_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    self.provider.exec_spi(sql, read_only, max_row)
  }

  fn abort_token(&self) -> AbortToken {
    self
      .provider
      .abort
      .token()
      .cloned()
      .unwrap_or_else(|| AbortSource::new().token())
  }

  fn is_aborted(&self) -> bool {
    self.provider.abort.is_aborted()
  }
}

fn plugin_err_to_exec(err: PluginErr) -> ExecError {
  match err {
    PluginErr::Diag(diag) => match diag.sqlstate {
      "XXS01" => ExecError::SequenceRefill,
      "XXA01" => ExecError::AdvisoryLockWait,
      _ => ExecError::SysView(Box::new(SysViewError {
        sqlstate: diag.sqlstate,
        message: diag.msg,
      })),
    },
    PluginErr::Aborted => ExecError::Canceled,
    PluginErr::UnsupportedType(_) => ExecError::Unsupported("unsupported plugin type"),
    PluginErr::NotFound(_) | PluginErr::ArityMismatch { .. } => {
      ExecError::SysView(Box::new(SysViewError {
        sqlstate: "42883",
        message: err.to_string().into(),
      }))
    }
    other => ExecError::SysView(Box::new(SysViewError {
      sqlstate: "XX000",
      message: other.to_string().into(),
    })),
  }
}

/// Appends one composite text field, quoting when PostgreSQL would.
fn push_composite_field(out: &mut String, text: &str) {
  let needs_quote = text.is_empty()
    || text
      .chars()
      .any(|ch| matches!(ch, ',' | '(' | ')' | '"' | '\\') || ch.is_whitespace());
  if !needs_quote {
    out.push_str(text);
    return;
  }
  out.push('"');
  for ch in text.chars() {
    if matches!(ch, '"' | '\\') {
      out.push(ch);
    }
    out.push(ch);
  }
  out.push('"');
}

/// Maps one wire codec failure of a composite row into an executor error.
fn record_error(err: ProtoError) -> ExecError {
  ExecError::SysView(Box::new(SysViewError {
    sqlstate: "XX000",
    message: err.to_string().into(),
  }))
}

/// Maps one system-view failure into the executor diagnostic carrier.
fn to_exec_error(err: SysviewError) -> ExecError {
  match err {
    SysviewError::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    SysviewError::SequenceRefill => ExecError::SequenceRefill,
    _ => ExecError::SysView(Box::new(SysViewError {
      sqlstate: err.sqlstate(),
      message: err.to_string().into(),
    })),
  }
}
