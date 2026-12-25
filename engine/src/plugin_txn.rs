//! Transaction-scoped plugin undo log shared by the extension registry and the
//! per-database embedding state.

use anydb_base::{DatabaseId, OrgId, SchemaId, SqlType, TimeoutBudget};
use anydb_plugin_core::{PluginDelta, PluginUndoOp};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginScope;

use crate::{
  engine::EngineCtx,
  plugin_host::{EmbedPluginHost, PersistedCFunc, PersistedExtension},
  sql::reconcile_plugin_undo,
};

/// One in-memory plugin-view mutation that a transaction rollback must revert.
#[derive(Debug, Clone)]
pub(crate) enum DbUndoOp {
  /// One registry reverse operation queued for this transaction.
  Registry(PluginUndoOp),
  /// Extension record/locator changed from `prev` to `next`.
  Ext {
    scope: PluginScope,
    name: String,
    prev: Option<(SchemaId, u64, PersistedExtension)>,
    next: Option<(SchemaId, u64)>,
  },
  /// C-function locator changed from `prev` to `next`.
  CFuncMeta {
    scope: PluginScope,
    name: String,
    prev: Option<(SchemaId, u64)>,
    next: Option<(SchemaId, u64)>,
  },
  /// One loaded C-function record changed; `prev` restores the rollback view.
  CFuncLoaded {
    scope: PluginScope,
    name: String,
    prev: Option<PersistedCFunc>,
  },
}

/// Transaction-scoped plugin undo log shared by the registry and `EmbedDbState`.
///
/// This is the single savepoint container: it reuses the SPI's generic
/// [`PluginDelta`] with the app-level [`DbUndoOp`] superset, so registry and
/// database-view reverse operations share one log rather than mirroring it.
pub(crate) type PluginTxnState = PluginDelta<DbUndoOp>;

/// Finalizes a committed plugin transaction by discarding its undo log and
/// releasing any idle plugin scope bindings.
pub(crate) fn commit_plugin_state<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  state: &mut PluginTxnState,
) {
  let scope = state.scope();
  let _ = state.take_all();
  let mut reg = engine.plugin.reg.borrow_mut();
  engine.plugin.host.unload_scope_if_idle(scope, &mut reg);
}

/// Reverts one unified plugin undo list against the registry and the host.
pub(crate) async fn revert_plugin_undo<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  op_li: Vec<DbUndoOp>,
  budget: TimeoutBudget,
) -> anydb_pg_proto::PgResult<()> {
  let mut db_li = Vec::new();
  for op in &op_li {
    apply_undo_one(engine, scope, op, &mut db_li);
  }
  reconcile_plugin_undo(engine, &db_li, budget).await
}

/// Reverts one unified plugin undo list without awaiting catalog cleanup.
pub(crate) fn revert_plugin_undo_mem<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  op_li: Vec<DbUndoOp>,
) {
  let mut db_li = Vec::new();
  for op in &op_li {
    apply_undo_one(engine, scope, op, &mut db_li);
  }
}

/// Applies one undo operation, collecting database-view entries for reconciliation.
fn apply_undo_one<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  op: &DbUndoOp,
  db_li: &mut Vec<DbUndoOp>,
) {
  match op {
    DbUndoOp::Registry(op) => {
      engine
        .plugin
        .reg
        .borrow_mut()
        .apply_undo_li_in(scope, vec![op.clone()]);
      engine.plugin.host.bump_epoch();
    }
    other => {
      apply_db_undo_op(&engine.plugin.host, other);
      db_li.push(other.clone());
    }
  }
}

/// Reverts one in-memory `EmbedDbState` mutation recorded by a transaction.
pub(crate) fn apply_db_undo_op(host: &EmbedPluginHost, op: &DbUndoOp) {
  match op {
    DbUndoOp::Registry(_) => {}
    DbUndoOp::Ext {
      scope,
      name,
      prev,
      next: _,
    } => {
      let (org_id, db_id) = (
        OrgId::new(scope.tenant_id.get()),
        DatabaseId::new(scope.db_id.get()),
      );
      match prev {
        Some((schema_id, object_id, record)) => {
          host.record_ext_meta(org_id, db_id, name, *schema_id, *object_id);
          host.record_ext_record(org_id, db_id, record);
        }
        None => {
          let _ = host.take_ext_meta(org_id, db_id, name);
          let _ = host.take_ext_record(org_id, db_id, name);
        }
      }
    }
    DbUndoOp::CFuncMeta {
      scope,
      name,
      prev,
      next: _,
    } => {
      let (org_id, db_id) = (
        OrgId::new(scope.tenant_id.get()),
        DatabaseId::new(scope.db_id.get()),
      );
      match prev {
        Some((schema_id, object_id)) => {
          host.record_c_func_meta(org_id, db_id, name, *schema_id, *object_id);
        }
        None => {
          let _ = host.take_c_func_meta(org_id, db_id, name);
        }
      }
    }
    DbUndoOp::CFuncLoaded { scope, name, prev } => {
      host.restore_c_func_record(*scope, name, prev.clone());
    }
  }
}

/// Owned C-language function loading specification passed to
/// [`crate::plugin_host::EmbedPluginHost::load_c_func`].
#[derive(Debug, Clone)]
pub(crate) struct CFuncLoadReq {
  pub sql_name: String,
  pub module_path: String,
  pub link_symbol: String,
  pub arg_ty_li: Vec<SqlType>,
  pub ret_ty: SqlType,
  pub strict: bool,
  pub returns_set: bool,
  pub volatility: u8,
  /// Database view owning the loaded record.
  pub db_scope: PluginScope,
  /// `(org, database)` scope installed around every C ABI invocation.
  #[cfg(feature = "pg_abi")]
  pub scope: anydb_pg_abi::AbiScope,
}
