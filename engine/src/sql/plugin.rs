//! Plugin transaction scope, savepoints and undo.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::*;
use crate::{
  catalog_store,
  engine::OrgId,
  plugin_txn::{revert_plugin_undo, revert_plugin_undo_mem},
};

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Database scope owned by this authenticated session.
  pub(super) fn plugin_scope(&self) -> PluginScope {
    self.engine.plugin_scope(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
    )
  }

  /// Selects this session's database view for scope-less registry lookups.
  pub(super) fn sync_plugin_scope(&self) {
    let scope = self.plugin_scope();
    self.engine.plugin.reg.borrow_mut().set_scope(scope);
    self.engine.plugin.host.set_active_scope(scope);
  }

  /// Ensures an explicit transaction owns a plugin undo log.
  pub(super) fn ensure_plugin_txn(&mut self) {
    let scope = self.plugin_scope();
    if self.txn.plugin_txn.is_none() {
      self.txn.plugin_txn = Some(Rc::new(RefCell::new(PluginTxnState::new(scope))));
    }
    self.sync_plugin_scope();
  }

  /// Applies every plugin undo operation after `mark`.
  pub(super) async fn rollback_plugin_to(
    &mut self,
    mark: usize,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Some(state_rc) = self.txn.plugin_txn.as_ref().map(Rc::clone) else {
      return Ok(());
    };
    let (scope, undo_li) = {
      let mut state = state_rc.borrow_mut();
      (state.scope(), state.rollback_to(mark))
    };
    let result = revert_plugin_undo(&self.engine, scope, undo_li, budget).await;
    if result.is_ok() && mark == 0 {
      let mut reg = self.engine.plugin.reg.borrow_mut();
      self
        .engine
        .plugin
        .host
        .unload_scope_if_idle(scope, &mut reg);
    }
    result
  }

  /// Reverts the whole plugin transaction without awaiting catalog cleanup.
  pub(super) fn rollback_plugin_in_memory(&mut self) {
    let Some(state_rc) = self.txn.plugin_txn.as_ref().map(Rc::clone) else {
      return;
    };
    let mut state = state_rc.borrow_mut();
    let scope = state.scope();
    let undo_li = state.take_all();
    revert_plugin_undo_mem(&self.engine, scope, undo_li);
    let mut reg = self.engine.plugin.reg.borrow_mut();
    self
      .engine
      .plugin
      .host
      .unload_scope_if_idle(scope, &mut reg);
  }

  /// Commits the plugin transaction, dropping its undo log.
  pub(super) fn commit_plugin_txn(&mut self) {
    if self.txn.plugin_txn.take().is_some() {
      let scope = self.plugin_scope();
      let mut reg = self.engine.plugin.reg.borrow_mut();
      self
        .engine
        .plugin
        .host
        .unload_scope_if_idle(scope, &mut reg);
    }
    self.txn.plugin_savepoint_li.clear();
  }

  /// Rolls back the plugin transaction and clears its state unconditionally.
  ///
  /// The undo result is captured before the state is dropped so a failed
  /// rollback can never leak an undo log or savepoint list into the next
  /// transaction.
  pub(super) async fn rollback_plugin_txn(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    let result = self.rollback_plugin_to(0, budget).await;
    self.txn.plugin_txn = None;
    self.txn.plugin_savepoint_li.clear();
    result
  }
}
/// Restores `SYS_META_EXT` rows touched by `undone_li` to their previous state.
pub(crate) async fn reconcile_plugin_undo<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  undone_li: &[DbUndoOp],
  budget: TimeoutBudget,
) -> PgResult<()> {
  for op in undone_li {
    match op {
      DbUndoOp::Registry(_) => {}
      DbUndoOp::Ext {
        scope,
        name: _,
        prev,
        next,
      } => match prev {
        Some((schema_id, object_id, record)) => {
          let org_id = OrgId::new(scope.tenant_id.get());
          let db_id = DatabaseId::new(scope.db_id.get());
          let obj = extension_object(org_id, db_id, *schema_id, *object_id, record);
          catalog_store::persist_extension_row(&engine.catalog.kv, &obj, budget)
            .await
            .map_err(store_diag)?;
          if let Some((next_schema, next_object)) = next
            && (*next_schema, *next_object) != (*schema_id, *object_id)
          {
            catalog_store::delete_ext_row(
              &engine.catalog.kv,
              org_id,
              db_id,
              *next_schema,
              *next_object,
              budget,
            )
            .await
            .map_err(store_diag)?;
          }
        }
        None => {
          if let Some((schema_id, object_id)) = next {
            let org_id = OrgId::new(scope.tenant_id.get());
            let db_id = DatabaseId::new(scope.db_id.get());
            catalog_store::delete_ext_row(
              &engine.catalog.kv,
              org_id,
              db_id,
              *schema_id,
              *object_id,
              budget,
            )
            .await
            .map_err(store_diag)?;
          }
        }
      },
      DbUndoOp::CFuncMeta {
        scope,
        name,
        prev,
        next,
      } => match prev {
        // A dropped function must reappear in `SYS_META_EXT`: the restored
        // in-memory record is re-encoded at its original locator so a later
        // catalog reload keeps the function alive.
        Some((schema_id, object_id)) => {
          let org_id = OrgId::new(scope.tenant_id.get());
          let db_id = DatabaseId::new(scope.db_id.get());
          if let Some(record) = engine.plugin.host.c_func_record_of(org_id, db_id, name) {
            let key = MetaKey {
              org_id,
              db_id,
              schema_id: *schema_id,
              object_id: *object_id,
            };
            persist_c_func_row(&engine.catalog.kv, key, &record, budget)
              .await
              .map_err(store_diag)?;
          }
          if let Some((next_schema, next_object)) = next
            && (*next_schema, *next_object) != (*schema_id, *object_id)
          {
            catalog_store::delete_c_func_row(
              &engine.catalog.kv,
              org_id,
              db_id,
              *next_schema,
              *next_object,
              budget,
            )
            .await
            .map_err(store_diag)?;
          }
        }
        None => {
          if let Some((schema_id, object_id)) = next {
            let org_id = OrgId::new(scope.tenant_id.get());
            let db_id = DatabaseId::new(scope.db_id.get());
            catalog_store::delete_c_func_row(
              &engine.catalog.kv,
              org_id,
              db_id,
              *schema_id,
              *object_id,
              budget,
            )
            .await
            .map_err(store_diag)?;
          }
        }
      },
      DbUndoOp::CFuncLoaded { .. } => {}
    }
  }
  Ok(())
}
