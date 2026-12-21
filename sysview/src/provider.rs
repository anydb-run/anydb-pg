//! PostgreSQL implementation of the compile-time system-view provider.
//!
//! [`SysViewProviderSpi`] is a zero-sized metadata marker answering the
//! context-free questions the planner asks. Session-dependent work such as
//! builtin evaluation and relation materialization lives on [`PgSysViewProvider`]
//! through [`SysViewHostSpi`], so the executor never names a PostgreSQL type.

use std::{collections::VecDeque, rc::Rc};

use anydb_base::{OwnedDatum, SchemaId, SqlType};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error as ExecError, PluginResult, PluginSqlResult,
  Result as ExecResult, RowChunkSource, SysViewHostSpi, plugin_feature_not_supported,
};
use anydb_sql_dialect::SysViewProviderSpi;
use hio::sync::Notify;

use crate::{
  ANYDB_SCHEMA, ANYDB_SCHEMA_ID, CRON_SCHEMA, CRON_SCHEMA_ID, Error, INFORMATION_SCHEMA,
  INFORMATION_SCHEMA_ID, Lookup,
  PG_CATALOG, PG_CATALOG_SCHEMA_ID, SnapshotSource, SysContext, SysFuncEval, VirtualSysTableScan,
  is_admin_view, is_billing_view, is_org_scope_view, is_readonly_system_id, is_system_schema,
  relation_by_oid, relation_in, system_schema_of,
};

/// System-view provider carrying one session's catalog snapshot.
#[derive(Debug, Clone)]
pub struct PgSysViewProvider {
  /// Session identity, settings and metering snapshot.
  pub ctx: SysContext,
  /// Catalog snapshot of visible objects.
  pub source: SnapshotSource,
}

impl PgSysViewProvider {
  /// Builds a provider over one session and catalog snapshot.
  pub fn new(ctx: SysContext, source: SnapshotSource) -> Self {
    Self { ctx, source }
  }

  /// Ends the transaction-local GUC overlay on commit.
  ///
  /// PostgreSQL drops every `SET LOCAL` value at `COMMIT`; only an explicit
  /// session-level `SET` survives, so the overlay is discarded rather than
  /// merged into the session map.
  pub fn commit_guc(&self) {
    self.ctx.guc.borrow_mut().commit_local();
  }

  /// Rolls back transaction-local GUC overrides.
  pub fn rollback_guc(&self) {
    self.ctx.guc.borrow_mut().rollback_local();
  }

  /// Borrows the attached cluster advisory replay state, if any.
  pub fn advisory_remote(&self) -> Option<&Rc<crate::AdvisoryRemote>> {
    self.ctx.advisory_remote.as_ref()
  }

  /// Takes the pending local contention notifier.
  pub fn take_advisory_notify(&self) -> Option<Rc<Notify>> {
    self.ctx.advisory_wait.borrow_mut().take()
  }

  /// Replaces the attached cluster advisory handle so nested hosts share one session log.
  pub fn set_advisory_remote(&mut self, remote: Option<Rc<crate::AdvisoryRemote>>) {
    self.ctx.advisory_remote = remote;
  }

}

/// Streaming cursor over one PostgreSQL virtual relation.
pub struct PgSysViewScan {
  inner: Box<dyn RowChunkSource>,
  pending: VecDeque<DataRow>,
}

impl PgSysViewScan {
  fn next_chunk_limit(&mut self, limit: usize) -> ExecResult<Option<Vec<DataRow>>> {
    let cap = limit.max(1);
    let mut out = Vec::with_capacity(cap);
    while out.len() < cap {
      if self.pending.is_empty() {
        match self.inner.next_chunk()? {
          Some(row_li) => self.pending.extend(row_li),
          None => break,
        }
      }
      let take = (cap - out.len()).min(self.pending.len());
      out.extend(self.pending.drain(..take));
    }
    if out.is_empty() {
      Ok(None)
    } else {
      Ok(Some(out))
    }
  }
}

impl RowChunkSource for PgSysViewScan {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    self.next_chunk_limit(DEFAULT_CHUNK_ROW_CNT)
  }
}

impl SysViewProviderSpi for PgSysViewProvider {
  fn is_system_schema(schema: &str) -> bool {
    is_system_schema(schema)
  }

  fn implicit_system_schema() -> Option<&'static str> {
    Some(PG_CATALOG)
  }

  fn system_schema_id() -> SchemaId {
    PG_CATALOG_SCHEMA_ID
  }

  fn system_schema_name() -> &'static str {
    PG_CATALOG
  }

  fn system_schema_of(schema: &str) -> Option<SchemaId> {
    system_schema_of(schema)
  }

  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    if schema.eq_ignore_ascii_case(PG_CATALOG) {
      Some(PG_CATALOG)
    } else if schema.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      Some(INFORMATION_SCHEMA)
    } else if schema.eq_ignore_ascii_case(ANYDB_SCHEMA) {
      Some(ANYDB_SCHEMA)
    } else if schema.eq_ignore_ascii_case(CRON_SCHEMA) {
      Some(CRON_SCHEMA)
    } else {
      None
    }
  }

  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    if schema_id == PG_CATALOG_SCHEMA_ID {
      Some(PG_CATALOG)
    } else if schema_id == INFORMATION_SCHEMA_ID {
      Some(INFORMATION_SCHEMA)
    } else if schema_id == ANYDB_SCHEMA_ID {
      Some(ANYDB_SCHEMA)
    } else if schema_id == CRON_SCHEMA_ID {
      Some(CRON_SCHEMA)
    } else {
      None
    }
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    relation_in(schema, name).is_some()
  }

  fn is_billing_view(view_id: u32) -> bool {
    is_billing_view(view_id)
  }

  fn is_org_scope_view(view_id: u32) -> bool {
    is_org_scope_view(view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    is_readonly_system_id(id) || is_billing_view(id) || is_admin_view(id)
  }

  fn is_typeof_fn(name: &str) -> bool {
    name.eq_ignore_ascii_case("pg_typeof") || name.eq_ignore_ascii_case("typeof")
  }
}

impl SysViewHostSpi for PgSysViewProvider {
  type ScanCursor = PgSysViewScan;

  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    let mut eval = SysFuncEval::new(&self.ctx, &self.source);
    eval.eval(name, arg_li).map_err(to_exec_error)
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval
      .regclass_oid(text)
      .ok_or_else(|| ExecError::UnknownRelation(text.into()))
  }

  fn resolve_reg_id(&self, target: SqlType, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval.resolve_reg_id(target, text).map_err(to_exec_error)
  }

  fn render_reg_name(&self, target: SqlType, oid: u32) -> ExecResult<String> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval.render_reg_name(target, oid).map_err(to_exec_error)
  }

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid(
      "composite rows require a PostgreSQL session host",
    ))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(ExecError::Invalid(
      "composite rows require a PostgreSQL session host",
    ))
  }

  fn resolve_namespace_id(&self, text: &str) -> ExecResult<u32> {
    // Share the `regnamespace` resolver so numeric OIDs are validated and
    // quoted identifiers keep their case exactly like every other `reg*` cast.
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval
      .resolve_reg_id(SqlType::Regnamespace, text)
      .map_err(to_exec_error)
  }

  fn setting(&self, name: &str) -> Option<String> {
    let mut guc = self.ctx.guc.borrow_mut();
    guc.seed(&self.ctx.setting_li);
    guc.get(name).map(str::to_owned)
  }

  fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    let spec = relation_by_oid(view_id)
      .ok_or_else(|| ExecError::UnknownRelation(view_id.to_string().into()))?;
    let lookup = key_opt.map_or_else(Lookup::none, Lookup::by_attrelid);
    let inner = VirtualSysTableScan::open_owned(
      spec,
      self.source.clone(),
      self.ctx.clone(),
      lookup,
    );
    Ok(PgSysViewScan {
      inner: Box::new(inner),
      pending: VecDeque::new(),
    })
  }

  fn next_scan_chunk(
    &self,
    scan: &mut Self::ScanCursor,
    limit: usize,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    scan.next_chunk_limit(limit)
  }

  fn exec_spi(&self, _sql: &str, _read_only: bool, _max_row: u64) -> PluginResult<PluginSqlResult> {
    Err(plugin_feature_not_supported(
      "SPI SQL execution requires an active SQL session host",
    ))
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    let name = match value {
      OwnedDatum::Array(array) => {
        format!("{}[]", array.as_ref().elem_type().name())
      }
      _ => String::from(value.as_datum().sql_type().unwrap_or(fallback_ty).name()),
    };
    Ok(OwnedDatum::Text(name.into()))
  }

  fn wait_advisory(&self) -> impl Future<Output = ExecResult<()>> {
    let remote_attached = self.ctx.advisory_remote.is_some();
    let notify = self.ctx.advisory_wait.borrow_mut().take();
    async move {
      if remote_attached {
        return Err(ExecError::SysView(Box::new(anydb_exec::SysViewError {
          sqlstate: "0A000",
          message: "advisory lock host is not attached".into(),
        })));
      }
      if let Some(notify) = notify {
        notify.notified().await;
      }
      Ok(())
    }
  }

  async fn refill_sequence(&self) -> ExecResult<()> {
    Err(ExecError::SysView(Box::new(anydb_exec::SysViewError {
      sqlstate: "0A000",
      message: "sequence refill host is not attached".into(),
    })))
  }

  fn begin_eval(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().begin_eval();
    }
    if let Some(remote) = &self.ctx.advisory_remote {
      remote.reset_eval();
    }
  }

  fn reset_eval_cursor(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().reset_eval_cursor();
    }
    if let Some(remote) = &self.ctx.advisory_remote {
      remote.reset_cursor();
    }
  }

  fn finish_eval(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().finish_eval();
    }
    if let Some(remote) = &self.ctx.advisory_remote {
      remote.reset_eval();
    }
  }
}

/// Maps a system-view failure into the executor diagnostic carrier.
fn to_exec_error(err: Error) -> ExecError {
  match err {
    Error::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    Error::SequenceRefill => ExecError::SequenceRefill,
    _ => ExecError::SysView(Box::new(anydb_exec::SysViewError {
      sqlstate: err.sqlstate(),
      message: err.to_string().into(),
    })),
  }
}
