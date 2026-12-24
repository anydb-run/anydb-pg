//! PostgreSQL implementation of the compile-time system-view provider.
//!
//! [`SysViewProviderSpi`] is a zero-sized metadata marker answering the
//! context-free questions the planner asks. Session-dependent work such as
//! builtin evaluation and relation materialization lives on [`PgSysViewProvider`]
//! through [`SysViewHostSpi`], so the executor never names a PostgreSQL type.

use core::fmt;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error as ExecError, Result as ExecResult, RowChunkSource,
  SysViewHostSpi,
};
use anydb_plan::{SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use anydb_sql_dialect::SysViewProviderSpi;
use hio_sync::Notify;

use crate::{
  ActivityMeta, AvailableExtensionMeta, BackendSignal, ClusterRuntime, DefaultAclMeta, Error,
  ExtensionMeta, INFORMATION_SCHEMA, INFORMATION_SCHEMA_ID, Lookup, MetaSource, PG_CATALOG,
  PG_CATALOG_SCHEMA_ID, PgRoleMeta, PublicationMeta, ReplicationMeta, ReplicationSlotMeta,
  RoutineMeta, SnapshotSource, SubscriptionMeta, SysContext, SysFuncEval, TableAclEntry,
  TriggerMeta, VirtualSysTableScan,
  deparse::{PartitionBound, PartitionStrategy, RuleMeta, TriggerMeta as DeparseTriggerMeta},
  is_billing_view, is_org_scope_view, is_readonly_system_id, is_system_schema, relation_by_oid,
  relation_in,
  scan::{OwnedVirtualSysTableScan, owned_exec_error},
  source::TableAclGrantEntry,
  system_schema_of,
};

/// Composite source combining an epoch-cached catalog snapshot with an optional
/// live cluster runtime hook (`pg_stat_activity`, `pg_stat_replication`, signals).
#[derive(Clone)]
pub struct LiveMetaSource {
  catalog: Rc<SnapshotSource>,
  cluster: Option<Rc<dyn ClusterRuntime>>,
}

impl MetaSource for LiveMetaSource {
  fn org_at(&self, index: usize) -> Option<OrgId> {
    self.catalog.org_at(index)
  }
  fn org_name(&self, org: OrgId) -> Option<String> {
    self
      .cluster
      .as_ref()
      .and_then(|cluster| cluster.org_name(org))
      .or_else(|| self.catalog.org_name(org))
  }
  fn database_at(&self, org: OrgId, index: usize) -> Option<DatabaseMeta> {
    self.catalog.database_at(org, index)
  }
  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<DatabaseMeta> {
    self.catalog.database_by_id(org, db)
  }
  fn schema_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SchemaMeta> {
    self.catalog.schema_at(org, db, index)
  }
  fn schema_by_id(&self, org: OrgId, db: DatabaseId, schema_id: SchemaId) -> Option<SchemaMeta> {
    self.catalog.schema_by_id(org, db, schema_id)
  }
  fn table_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<TableSnapshot> {
    self.catalog.table_at(org, db, index)
  }
  fn table_count(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.catalog.table_count(org, db)
  }
  fn table_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<TableSnapshot> {
    self.catalog.table_by_oid(org, db, oid)
  }
  fn table_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot> {
    self.catalog.table_by_name(org, db, schema_id, name)
  }
  fn table_acl_li(&self, org: OrgId, db: DatabaseId, table_id: TableId) -> &[TableAclEntry] {
    self.catalog.table_acl_li(org, db, table_id)
  }
  fn table_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[TableAclGrantEntry] {
    self.catalog.table_acl_grant_li(org, db, table_id)
  }
  fn obj_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[TableAclGrantEntry] {
    self.catalog.obj_acl_grant_li(org, db, kind, obj_id)
  }
  fn has_obj_acl_record(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> bool {
    self.catalog.has_obj_acl_record(org, db, kind, obj_id)
  }
  fn obj_owner_id(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> Option<RoleId> {
    self.catalog.obj_owner_id(org, db, kind, obj_id)
  }
  fn default_acl_li(&self, org: OrgId, db: DatabaseId) -> &[DefaultAclMeta] {
    self.catalog.default_acl_li(org, db)
  }
  fn catalog_epoch(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.catalog.catalog_epoch(org, db)
  }
  fn view_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<ViewMeta> {
    self.catalog.view_at(org, db, index)
  }
  fn view_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<ViewMeta> {
    self.catalog.view_by_oid(org, db, oid)
  }
  fn sequence_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SequenceMeta> {
    self.catalog.sequence_at(org, db, index)
  }
  fn enum_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta> {
    self.catalog.enum_at(org, db, index)
  }
  fn enum_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta> {
    self.catalog.enum_by_oid(org, db, oid)
  }
  fn enum_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    self.catalog.enum_by_name(org, db, schema_id, name)
  }
  fn role_member_li(&self, org: OrgId) -> &[(String, String)] {
    self.catalog.role_member_li(org)
  }
  fn role_li(&self, org: OrgId) -> &[PgRoleMeta] {
    self.catalog.role_li(org)
  }
  fn role_by_oid(&self, org: OrgId, oid: u32) -> Option<PgRoleMeta> {
    self.catalog.role_by_oid(org, oid)
  }
  fn role_by_id(&self, org: OrgId, role_id: RoleId) -> Option<PgRoleMeta> {
    self.catalog.role_by_id(org, role_id)
  }
  fn view_definition(&self, org: OrgId, db: DatabaseId, view_id: u32) -> Option<String> {
    self.catalog.view_definition(org, db, view_id)
  }
  fn trigger_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<DeparseTriggerMeta> {
    self.catalog.trigger_by_oid(org, db, oid)
  }
  fn rule_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<RuleMeta> {
    self.catalog.rule_by_oid(org, db, oid)
  }
  fn partition_key(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)> {
    self.catalog.partition_key(org, db, table_oid)
  }
  fn partition_bound(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<PartitionBound> {
    self.catalog.partition_bound(org, db, table_oid)
  }
  fn inherits_li(&self, org: OrgId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    self.catalog.inherits_li(org, db)
  }
  fn trigger_li(&self, org: OrgId, db: DatabaseId) -> Vec<TriggerMeta> {
    self.catalog.trigger_li(org, db)
  }
  fn trigger_li_for_table(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Vec<TriggerMeta> {
    self.catalog.trigger_li_for_table(org, db, table_oid)
  }
  fn publication_li(&self, org: OrgId, db: DatabaseId) -> Vec<PublicationMeta> {
    self.catalog.publication_li(org, db)
  }
  fn subscription_li(&self, org: OrgId, db: DatabaseId) -> Vec<SubscriptionMeta> {
    self.catalog.subscription_li(org, db)
  }
  fn replication_slot_li(&self, org: OrgId, db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    self.catalog.replication_slot_li(org, db)
  }
  fn routine_li(&self, org: OrgId, db: DatabaseId) -> Vec<RoutineMeta> {
    self.catalog.routine_li(org, db)
  }
  fn extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<ExtensionMeta> {
    self.catalog.extension_li(org, db)
  }
  fn available_extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<AvailableExtensionMeta> {
    self.catalog.available_extension_li(org, db)
  }
  fn activity_li(&self) -> Vec<ActivityMeta> {
    match &self.cluster {
      Some(cluster) => cluster.activity_li(),
      None => self.catalog.activity_li(),
    }
  }
  fn replication_li(&self) -> Vec<ReplicationMeta> {
    match &self.cluster {
      Some(cluster) => cluster.replication_li(),
      None => self.catalog.replication_li(),
    }
  }
  fn signal_backend(&self, request: BackendSignal) -> bool {
    match &self.cluster {
      Some(cluster) => cluster.signal_backend(request),
      None => self.catalog.signal_backend(request),
    }
  }
}

/// System-view provider carrying one session's shared catalog snapshot.
#[derive(Clone)]
pub struct PgSysViewProvider {
  /// Session identity, settings and metering snapshot.
  pub ctx: SysContext,
  /// Shared catalog snapshot of visible objects.
  pub source: Rc<SnapshotSource>,
  /// Optional live cluster view for volatile runtime views and signals.
  cluster: Option<Rc<dyn ClusterRuntime>>,
}

impl fmt::Debug for PgSysViewProvider {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PgSysViewProvider")
      .field("ctx", &self.ctx)
      .field("source", &self.source)
      .field("has_cluster", &self.cluster.is_some())
      .finish()
  }
}

impl PgSysViewProvider {
  /// Builds a provider over one session and catalog snapshot.
  pub fn new(ctx: SysContext, source: impl Into<Rc<SnapshotSource>>) -> Self {
    Self {
      ctx,
      source: source.into(),
      cluster: None,
    }
  }

  /// Attaches a live cluster runtime hook for activity, replication and signals.
  #[must_use]
  pub fn with_cluster(mut self, cluster: Rc<dyn ClusterRuntime>) -> Self {
    self.cluster = Some(cluster);
    self
  }

  fn live_source(&self) -> LiveMetaSource {
    LiveMetaSource {
      catalog: Rc::clone(&self.source),
      cluster: self.cluster.clone(),
    }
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
  inner: OwnedVirtualSysTableScan<LiveMetaSource>,
}

impl PgSysViewScan {
  fn next_chunk_limit(&mut self, limit: usize) -> ExecResult<Option<Vec<DataRow>>> {
    self
      .inner
      .next_chunk(limit.max(1))
      .map_err(owned_exec_error)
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
    } else {
      None
    }
  }

  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    if schema_id == PG_CATALOG_SCHEMA_ID {
      Some(PG_CATALOG)
    } else if schema_id == INFORMATION_SCHEMA_ID {
      Some(INFORMATION_SCHEMA)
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
    is_readonly_system_id(id) || is_billing_view(id)
  }

  fn is_typeof_fn(name: &str) -> bool {
    name.eq_ignore_ascii_case("pg_typeof") || name.eq_ignore_ascii_case("typeof")
  }
}

impl SysViewHostSpi for PgSysViewProvider {
  type ScanCursor = PgSysViewScan;

  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    let live = self.live_source();
    let mut eval = SysFuncEval::new(&self.ctx, &live);
    eval.eval(name, arg_li).map_err(to_exec_error)
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, self.source.as_ref());
    eval
      .regclass_oid(text)
      .ok_or_else(|| ExecError::UnknownRelation(text.into()))
  }

  fn resolve_reg_id(&self, target: SqlType, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, self.source.as_ref());
    eval.resolve_reg_id(target, text).map_err(to_exec_error)
  }

  fn render_reg_name(&self, target: SqlType, oid: u32) -> ExecResult<String> {
    let eval = SysFuncEval::new(&self.ctx, self.source.as_ref());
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
    let eval = SysFuncEval::new(&self.ctx, self.source.as_ref());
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
    let inner = VirtualSysTableScan::open_owned(spec, self.live_source(), self.ctx.clone(), lookup);
    Ok(PgSysViewScan { inner })
  }

  fn next_scan_chunk(
    &self,
    scan: &mut Self::ScanCursor,
    limit: usize,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    scan.next_chunk_limit(limit)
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
