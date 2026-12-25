//! Plugin transaction scope, savepoints and undo.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::*;
use crate::{
  engine::OrgId,
  plugin_txn::{commit_plugin_state, revert_plugin_undo_mem},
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

  /// Applies every in-memory plugin undo operation after `mark`.
  ///
  /// Persistent `SYS_META_EXT` rows live inside `SqlTxn`, so KV state rolls back
  /// atomically with the SQL transaction or savepoint.
  pub(super) async fn rollback_plugin_to(
    &mut self,
    mark: usize,
    _budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Some(state_rc) = self.txn.plugin_txn.as_ref().map(Rc::clone) else {
      return Ok(());
    };
    let (scope, undo_li) = {
      let mut state = state_rc.borrow_mut();
      (state.scope(), state.rollback_to(mark))
    };
    revert_plugin_undo_mem(&self.engine, scope, undo_li);
    if mark == 0 {
      let mut reg = self.engine.plugin.reg.borrow_mut();
      self
        .engine
        .plugin
        .host
        .unload_scope_if_idle(scope, &mut reg);
    }
    Ok(())
  }

  /// Reverts the whole in-memory plugin transaction on disconnect or abort.
  pub(super) fn rollback_plugin_in_memory(&mut self) {
    let Some(state_rc) = self.txn.plugin_txn.take() else {
      return;
    };
    self.txn.plugin_savepoint_li.clear();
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
    if let Some(state_rc) = self.txn.plugin_txn.take() {
      commit_plugin_state(&self.engine, &mut state_rc.borrow_mut());
    }
    self.txn.plugin_savepoint_li.clear();
  }

  /// Rolls back the plugin transaction and clears its state unconditionally.
  pub(super) async fn rollback_plugin_txn(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    let result = self.rollback_plugin_to(0, budget).await;
    self.txn.plugin_txn = None;
    self.txn.plugin_savepoint_li.clear();
    result
  }
}
