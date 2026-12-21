//! Static system-view provider carrying the plugin SPI sink of one statement.

use core::{cell::RefCell, future::Future, str};
use std::rc::Rc;

use anydb_base::{DatabaseId, Oid, OrgId, OwnedDatum, SqlArray, SqlType, TimeoutBudget};
use anydb_exec::{DataRow, Error as ExecError, SysViewError, SysViewHostSpi};
use anydb_kv::{KvClient, TiKvClient};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, ProtoError, RecordField, RecordFieldValue, decode_record_binary,
  encode_datum_text, encode_datum_typed, encode_record_binary, type_from_oid, type_oid,
};
use anydb_pg_sysview::{
  AdvisoryCall, AdvisoryOp, AdvisoryReply, Error as SysviewError, GucWrite, PgSysViewProvider,
  SequenceRefill, SequenceState, eval_aclexplode,
};
use anydb_sql_dialect::SysViewProviderSpi;
use hipstr::LocalHipStr;

use super::GucUpdateLi;
use crate::{engine::EngineCtx, pl_host::SpiCache};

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
pub(crate) struct PgExecProvider<B: KvClient, A, Q> {
  inner: PgSysViewProvider,
  /// Session sink of staged plugin GUC writes; `None` when no live statement
  /// owns this provider, which drops the assignment at statement end.
  pub(super) guc_update_li: Option<GucUpdateLi>,
  spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
  advisory_call: A,
  sequence_refill: Q,
  acl_strict: bool,
}

/// Query-scoped provider with the engine's real distributed hooks.
pub(crate) type PgQueryProvider<B> =
  PgExecProvider<B, <EngineCtx<B> as EngineHooks>::Advisory, <EngineCtx<B> as EngineHooks>::Refill>;

/// Standalone routine provider; distributed waits are not driven there.
pub(crate) type PgHostProvider = PgExecProvider<TiKvClient, UnavailableAdvisory, UnavailableRefill>;

impl<B: KvClient, A, Q> PgExecProvider<B, A, Q> {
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
    }
  }

  /// Builds a provider for standalone routine hosts without an SPI cache.
  pub(crate) fn base(inner: PgSysViewProvider, advisory_call: A, sequence_refill: Q) -> Self {
    Self {
      inner,
      guc_update_li: None,
      spi_cache: None,
      advisory_call,
      sequence_refill,
      acl_strict: false,
    }
  }

  /// Marks whether database strict ACL checks apply to builtin sequence calls.
  pub(crate) fn with_acl_strict(mut self, acl_strict: bool) -> Self {
    self.acl_strict = acl_strict;
    self
  }
}

impl<B: KvClient, A: 'static, Q: 'static> SysViewProviderSpi for PgExecProvider<B, A, Q> {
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

impl<B: KvClient, A: AdvisoryCall + 'static, Q: SequenceRefill + 'static> SysViewHostSpi
  for PgExecProvider<B, A, Q>
{
  type ScanCursor = <PgSysViewProvider as SysViewHostSpi>::ScanCursor;

  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> anydb_exec::Result<OwnedDatum> {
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
      value_li.push(RecordFieldValue::new(type_oid(*ty), payload));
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
      match type_from_oid(field.oid) {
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
    if field.oid != Oid(0) && field.oid != type_oid(target_ty) {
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

  fn open_scan(
    &self,
    view_id: u32,
    key_opt: Option<u32>,
  ) -> anydb_exec::Result<Self::ScanCursor> {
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
  ) -> anydb_exec::PluginResult<anydb_exec::PluginSqlResult> {
    let Some(cache) = &self.spi_cache else {
      return Err(anydb_exec::plugin_feature_not_supported(
        "SPI SQL execution requires an active SQL session host",
      ));
    };
    cache.borrow_mut().exec(sql, read_only, max_row)
  }

  fn sync_plugin_guc(&self, name: &str, value: &str) {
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
