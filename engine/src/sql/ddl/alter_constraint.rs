//! `ALTER TABLE ... ADD CONSTRAINT` validation, backfill, partition fan-out, and rollback.

use core::{mem::take, slice};

use anydb_base::DatabaseId;
use anydb_catalog::ForeignKeyMeta;
use anydb_ddl::{DdlCall, load_table};
use anydb_exec::encode_pk_handle_for_col_li;
use anydb_index::IndexSpec;
use anydb_pg_err::{
  SQLSTATE_CHECK_VIOLATION, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_NOT_NULL_VIOLATION,
};
use anydb_pg_parser::{AlterAction, Constraint, TableConstraint};
use anydb_spi_kv::KvStore;
use anydb_trigger::RowImage;
use ihash::HashSet;

use super::{
  alter_col::flush_alter_table_ext,
  alter_object::{
    alloc_child_index_id, map_parent_col_id, remap_constraint_for_child, remap_index_for_child,
  },
  alter_table::{ChildRowPair, validate_unique_index_row_li},
  context::{DdlCtx, resolve_object_schema},
  index_build::{compile_index_spec, index_row_from_val_li},
  index_exec::{IndexExecReq, run_index_exec},
  parse_table::{
    checked_fk_match, fk_action, index_key_supported, parse_ref_target, unsupported_unique_key,
  },
  parse_util::{collect_ident_list, node_list_name, node_name},
  prelude::*,
};
use crate::{
  engine::OrgId,
  sql::{
    dml_host::{
      constraint::{FkExistingRowReq, validate_fk_existing_row_li},
      pl_diag_err,
      scan::scan_table_all,
    },
    exec_bridge::target_pk_col_li,
  },
};

mod add;
mod foreign_key;
mod not_null;
mod parse;
mod rekey;
mod resolve;
mod validate;

pub(super) use add::exec_add_constraint;
pub(super) use foreign_key::{
  fk_types_compatible, ref_has_matching_unique, resolve_ref_col_li_for_ddl,
  resolve_ref_meta_for_ddl,
};
pub(super) use rekey::{
  AttachRekeyReq, apply_rekey_in_txn, collect_btree_sec_specs, rekey_attached_rows_with_ctx,
  rekey_back_to_implicit,
};
pub(super) use resolve::{
  alloc_parent_index_id, resolve_constraint_name, scan_rows_with_ctx, validate_index_cols_supported,
};
pub(super) use validate::exec_validate_constraint;

/// Tracks flushed descriptor/index writes across `ALTER TABLE` actions so a
/// failing later action restores prior storage and directory state atomically.
pub(super) struct AlterRollbackState {
  pub(super) saved_parent: EmbedTable,
  pub(super) saved_child_li: Vec<EmbedTable>,
  pub(super) created_index_li: Vec<(TableId, IndexId)>,
  pub(super) rekeyed_li: Vec<(TableMeta, TableMeta)>,
  /// Unfinished `ADD COLUMN` job ids staged by this statement and not yet
  /// published; rollback aborts every one of them on failure or cancellation.
  pub(super) staged_add_job_li: Vec<u64>,
  pub(super) flushed_kv: bool,
  pub(super) kv_touched: bool,
}

impl AlterRollbackState {
  pub(super) fn new(saved_parent: EmbedTable) -> Self {
    Self {
      saved_parent,
      saved_child_li: Vec::new(),
      created_index_li: Vec::new(),
      rekeyed_li: Vec::new(),
      staged_add_job_li: Vec::new(),
      flushed_kv: false,
      kv_touched: false,
    }
  }

  fn record_child_snapshot<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &EngineCtx<B>,
    auth: &SessionIdentity,
    child_id: TableId,
  ) {
    if self
      .saved_child_li
      .iter()
      .any(|item| item.meta.table_id == child_id)
    {
      return;
    }
    if let Some(child) = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_id,
      )
      .cloned()
    {
      self.saved_child_li.push(child);
    }
  }

  /// Reverts any index builds, row re-keys, and descriptor flushes performed by
  /// earlier actions in the same `ALTER TABLE` statement.
  pub(super) async fn rollback<B: KvStore + Clone + 'static>(
    mut self,
    engine: &EngineCtx<B>,
    auth: &SessionIdentity,
    bridge: Option<&BridgeCtx<'_, B>>,
    budget: TimeoutBudget,
  ) {
    if !self.flushed_kv
      && !self.kv_touched
      && self.created_index_li.is_empty()
      && self.rekeyed_li.is_empty()
      && self.staged_add_job_li.is_empty()
    {
      return;
    }
    if !self.staged_add_job_li.is_empty()
      && let Ok(executor) = engine.ddl_executor()
    {
      let abort_source = AbortSource::new();
      let abort = abort_source.token();
      let call = DdlCall {
        budget,
        abort: &abort,
      };
      for job_id in self.staged_add_job_li.drain(..).rev() {
        if let Ok(updated) = executor
          .abort_add_column_job(&self.saved_parent.meta, job_id, call)
          .await
        {
          self.saved_parent.meta.table_version = updated.table_version;
        }
      }
      engine.evict_table_store(&self.saved_parent.meta);
    }
    if !self.created_index_li.is_empty()
      && let Ok(executor) = engine.ddl_executor()
    {
      let abort_source = AbortSource::new();
      let abort = abort_source.token();
      let call = DdlCall {
        budget,
        abort: &abort,
      };
      for (table_id, index_id) in self.created_index_li.into_iter().rev() {
        let current_meta = engine
          .catalog
          .dir
          .borrow()
          .table_by_id(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            table_id,
          )
          .map(|entry| entry.meta.clone());
        if let Some(meta) = current_meta
          && let Ok(report) = executor.drop_index(&meta, index_id, call).await
        {
          if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            report.meta.schema_id,
            report.meta.name.as_str(),
          ) {
            slot.meta = report.meta.clone();
          }
          engine.evict_table_store(&report.meta);
        }
      }
    }
    for (old_meta, new_meta) in self.rekeyed_li.into_iter().rev() {
      let _ = rekey_back_to_implicit(engine, auth, bridge, &new_meta, &old_meta, budget).await;
    }
    let current_parent_ver = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        self.saved_parent.meta.table_id,
      )
      .map_or(self.saved_parent.meta.table_version, |entry| {
        entry.meta.table_version
      });
    self.saved_parent.meta.table_version =
      current_parent_ver.max(self.saved_parent.meta.table_version);
    if !self.flushed_kv {
      // Only staged add-column jobs were aborted; refresh local cache from
      // persisted metadata instead of overwriting concurrent DDL changes.
      if let Ok(executor) = engine.ddl_executor()
        && let Ok(Some(live)) = load_table(
          executor.backend(),
          auth.tenant_id.get(),
          auth.db_id.get(),
          self.saved_parent.meta.schema_id.get(),
          self.saved_parent.meta.table_id.get(),
          budget,
        )
        .await
      {
        self.saved_parent.meta = live;
      }
      let saved_name = self.saved_parent.meta.name.to_string();
      engine.catalog.dir.borrow_mut().insert_table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        saved_name,
        self.saved_parent.clone(),
      );
      engine.evict_table_store(&self.saved_parent.meta);
    } else if flush_alter_table_ext(engine, auth, &mut self.saved_parent, budget)
      .await
      .is_ok()
    {
      let saved_name = self.saved_parent.meta.name.to_string();
      engine.catalog.dir.borrow_mut().insert_table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        saved_name,
        self.saved_parent.clone(),
      );
      engine.evict_table_store(&self.saved_parent.meta);
    }
    for mut child in self.saved_child_li {
      let current_child_ver = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          child.meta.table_id,
        )
        .map_or(child.meta.table_version, |entry| entry.meta.table_version);
      child.meta.table_version = current_child_ver.max(child.meta.table_version);
      if flush_alter_table_ext(engine, auth, &mut child, budget)
        .await
        .is_ok()
      {
        let child_name = child.meta.name.to_string();
        engine.catalog.dir.borrow_mut().insert_table(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          child_name,
          child.clone(),
        );
        engine.evict_table_store(&child.meta);
      }
    }
  }
}

/// Request parameters for executing one `ALTER TABLE ... VALIDATE CONSTRAINT` action.
pub(super) struct ValidateConstraintReq<'a, 'b, B: KvStore + Clone + 'static> {
  pub(super) ctx: &'a DdlCtx<'a, 'a, B>,
  pub(super) bridge: Option<&'a BridgeCtx<'b, B>>,
  pub(super) action: &'a AlterAction,
  pub(super) embed: &'a mut EmbedTable,
  pub(super) dirty: &'a mut bool,
  pub(super) rollback: &'a mut AlterRollbackState,
}

/// Request parameters for executing one `ALTER TABLE ... ADD CONSTRAINT` action.
pub(super) struct AddConstraintReq<'a, 'b, B: KvStore + Clone + 'static> {
  pub(super) ctx: &'a DdlCtx<'a, 'a, B>,
  pub(super) bridge: Option<&'a BridgeCtx<'b, B>>,
  pub(super) action: &'a AlterAction,
  pub(super) text: &'a str,
  pub(super) embed: &'a mut EmbedTable,
  pub(super) dirty: &'a mut bool,
  pub(super) rollback: &'a mut AlterRollbackState,
}

#[derive(Debug, Clone, Copy, Default)]
struct ConstraintAttrs {
  not_valid: bool,
  not_enforced: bool,
  deferrable: bool,
  initially_deferred: bool,
  no_inherit: bool,
  nulls_not_distinct: bool,
}

struct CheckValidateReq<'a, 'b, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  bridge: Option<&'a BridgeCtx<'b, B>>,
  parent_meta: &'a TableMeta,
  con_name: &'a str,
  expr_sql: &'a str,
  validate_rows: bool,
  is_partitioned: bool,
  budget: TimeoutBudget,
}

struct UniqueBackfillReq<'a, 'b, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  bridge: Option<&'a BridgeCtx<'b, B>>,
  parent_meta: &'a TableMeta,
  target_meta_li: &'a [TableMeta],
  parent_index: &'a IndexMeta,
  is_partitioned: bool,
  rollback: &'a mut AlterRollbackState,
  budget: TimeoutBudget,
}

struct RekeyRowsReq<'a, 'b, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  bridge: Option<&'a BridgeCtx<'b, B>>,
  old_meta: &'a TableMeta,
  old_store: &'a TableStore,
  new_meta: &'a TableMeta,
  pk_col_li: &'a [ColId],
  row_li: &'a [ChildRowPair],
  budget: TimeoutBudget,
}

struct FkExistingReq<'a, 'b, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  bridge: Option<&'a BridgeCtx<'b, B>>,
  parent_meta: &'a TableMeta,
  fk: &'a ForeignKey,
  ref_meta: &'a TableMeta,
  ref_col_li: &'a [ColId],
  is_partitioned: bool,
  budget: TimeoutBudget,
}

type TargetScanRow = (TableMeta, TableStore, Vec<ChildRowPair>);

struct LeafPropagateReq<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  parent_meta: &'a TableMeta,
  con: &'a ConstraintMeta,
  fk: Option<(&'a ForeignKey, &'a ForeignKeyMeta)>,
  rollback: &'a mut AlterRollbackState,
  budget: TimeoutBudget,
}

struct ChildPkApplyReq<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  parent_meta: &'a TableMeta,
  child_embed: &'a mut EmbedTable,
  pk_con: &'a ConstraintMeta,
  child_pk_col_li: &'a [ColId],
  budget: TimeoutBudget,
}

pub(in crate::sql::ddl) struct ApplyRekeyReq<'a> {
  pub(in crate::sql::ddl) old_store: &'a TableStore,
  pub(in crate::sql::ddl) new_meta: &'a TableMeta,
  pub(in crate::sql::ddl) new_store: &'a TableStore,
  pub(in crate::sql::ddl) pk_col_li: &'a [ColId],
  pub(in crate::sql::ddl) row_li: &'a [ChildRowPair],
  pub(in crate::sql::ddl) sec_spec_li: &'a [(IndexSpec, IndexSpec)],
}
