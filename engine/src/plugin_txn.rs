//! Transaction-scoped plugin undo log shared by the extension registry and the
//! per-database embedding state.

use anydb_base::{SchemaId, SqlType, TimeoutBudget};
use anydb_plugin_core::{PluginDelta, PluginUndoOp};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginScope;

use crate::{
  engine::{EngineCtx, OrgId},
  plugin_host::{EmbedPluginHost, PersistedCFunc, PersistedExtension},
};

/// One in-memory plugin-view mutation that a transaction rollback must revert.
///
/// Persistent `SYS_META_EXT` writes live inside the caller's `SqlTxn`, so this
/// log tracks only in-memory registry and per-core plugin-host entries.
#[derive(Debug, Clone)]
pub(crate) enum DbUndoOp {
  /// One registry reverse operation queued for this transaction.
  Registry(PluginUndoOp),
  /// Extension record/locator changed from `prev`.
  Ext {
    scope: PluginScope,
    name: String,
    prev: Option<(SchemaId, u64, PersistedExtension)>,
  },
  /// C-function locator changed from `prev`.
  CFuncMeta {
    scope: PluginScope,
    name: String,
    prev: Option<(SchemaId, u64)>,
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

/// Reverts one unified plugin undo list against the in-memory registry and host.
pub(crate) async fn revert_plugin_undo<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  op_li: Vec<DbUndoOp>,
  _budget: TimeoutBudget,
) -> anydb_pg_proto::PgResult<()> {
  revert_plugin_undo_mem(engine, scope, op_li);
  Ok(())
}

/// Reverts one unified plugin undo list in memory.
pub(crate) fn revert_plugin_undo_mem<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  op_li: Vec<DbUndoOp>,
) {
  for op in &op_li {
    apply_undo_one(engine, scope, op);
  }
}

/// Applies one in-memory undo operation.
fn apply_undo_one<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  op: &DbUndoOp,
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
    other => apply_db_undo_op(&engine.plugin.host, other),
  }
}

/// Reverts one in-memory `EmbedDbState` mutation recorded by a transaction.
pub(crate) fn apply_db_undo_op(host: &EmbedPluginHost, op: &DbUndoOp) {
  match op {
    DbUndoOp::Registry(_) => {}
    DbUndoOp::Ext { scope, name, prev } => match prev {
      Some((schema_id, object_id, record)) => {
        host.record_ext_meta_in(*scope, name, *schema_id, *object_id);
        host.record_ext_record_in(*scope, record);
      }
      None => {
        let _ = host.take_ext_meta(OrgId::new(scope.tenant_id.get()), scope.db_id, name);
        let _ = host.take_ext_record(OrgId::new(scope.tenant_id.get()), scope.db_id, name);
      }
    },
    DbUndoOp::CFuncMeta { scope, name, prev } => match prev {
      Some((schema_id, object_id)) => {
        host.record_c_func_meta_in(*scope, name, *schema_id, *object_id);
      }
      None => {
        let _ = host.take_c_func_meta(OrgId::new(scope.tenant_id.get()), scope.db_id, name);
      }
    },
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
