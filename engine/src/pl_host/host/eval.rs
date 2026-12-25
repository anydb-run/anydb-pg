//! Host expression evaluation and transition table state.

use super::*;

impl<B: KvStore + Clone + 'static> EmbedRoutineHost<B> {
  /// Evaluates one `HostOp` with already evaluated arguments.
  pub(crate) async fn eval_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> PlResult<OwnedDatum> {
    super::super::row_expr::eval_host_op(self, op, arg_li).await
  }

  /// Evaluates one trigger `WHEN` or `CHECK` expression.
  pub(crate) fn eval_row_expr(
    &self,
    meta: &TableMeta,
    expr_sql: &str,
    old: Option<&anydb_trigger::RowImage>,
    new: Option<&anydb_trigger::RowImage>,
  ) -> PlResult<OwnedDatum> {
    self.row_eval.borrow().eval(meta, expr_sql, old, new)
  }

  /// Synchronizes mounted transition aliases with `old`/`new` shared sources.
  ///
  /// When the active `(alias -> source)` mapping already matches, this returns
  /// immediately without rebuilding the catalog or invalidating `plan_cache`.
  pub(crate) fn sync_transition_table_li(
    &self,
    base_meta: &TableMeta,
    old: Option<(&str, &Rc<SharedTransitionSource>)>,
    new: Option<(&str, &Rc<SharedTransitionSource>)>,
  ) {
    let expected_len = usize::from(old.is_some()) + usize::from(new.is_some());
    {
      let cur_map = self.transition_map.borrow();
      let matches_entry = |pair: Option<(&str, &Rc<SharedTransitionSource>)>| -> bool {
        match pair {
          None => true,
          Some((alias, src)) => {
            let lower = alias.to_ascii_lowercase();
            cur_map
              .get(&lower)
              .is_some_and(|(_, cur)| Rc::ptr_eq(cur, src))
          }
        }
      };
      if cur_map.len() == expected_len && matches_entry(old) && matches_entry(new) {
        return;
      }
    }
    let mut next_map = HashMap::default();
    {
      let cur_map = self.transition_map.borrow();
      for (alias, src) in [old, new].into_iter().flatten() {
        let lower = alias.to_ascii_lowercase();
        let table_id = if let Some((existing, _)) = cur_map.get(&lower) {
          existing.table_id
        } else {
          let next_id = self.next_transition_id.get();
          self.next_transition_id.set(next_id.saturating_sub(1));
          TableId::new(next_id)
        };
        let mut meta = base_meta.clone();
        meta.name = LocalHipStr::from(lower.as_str());
        meta.schema_id = DEFAULT_SCHEMA_ID;
        meta.table_id = table_id;
        next_map.insert(lower, (meta, Rc::clone(src)));
      }
    }
    *self.transition_map.borrow_mut() = next_map;
    self.rebuild_transition_catalog();
    self.plan_cache.borrow_mut().clear();
    self.plan_li.borrow_mut().clear();
  }

  /// Unmounts every transition alias once the `AFTER` phase exits.
  pub(crate) fn clear_transition_table_li(&self) {
    if self.transition_map.borrow().is_empty() {
      return;
    }
    self.transition_map.borrow_mut().clear();
    self.rebuild_transition_catalog();
    self.plan_cache.borrow_mut().clear();
    self.plan_li.borrow_mut().clear();
  }

  pub(in crate::pl_host) fn rebuild_transition_catalog(&self) {
    let base_catalog = Rc::clone(&self.base_catalog.borrow());
    let transition_map = self.transition_map.borrow();
    if transition_map.is_empty() {
      *self.catalog.borrow_mut() = base_catalog;
      *self.transition_table_map.borrow_mut() = None;
      return;
    }
    // Reuse the resident copy while this host owns it exclusively, so repeated
    // mounts patch `table_li` in place instead of deep-copying the base catalog;
    // a copy held by a live bridge forks from the base snapshot once.
    let resident = replace(&mut *self.catalog.borrow_mut(), base_catalog);
    let mut next_catalog = Rc::unwrap_or_clone(resident);
    let mut table_map = HashMap::default();
    for (meta, source) in transition_map.values() {
      next_catalog
        .table_li
        .retain(|snap| snap.meta.table_id != meta.table_id);
      next_catalog
        .table_li
        .push(TableSnapshot::from_meta(meta.clone()));
      table_map.insert(meta.table_id, (meta.clone(), Rc::clone(source)));
    }
    *self.catalog.borrow_mut() = Rc::new(next_catalog);
    *self.transition_table_map.borrow_mut() = Some(Rc::new(table_map));
  }

  /// Current savepoint depth.
  pub(crate) fn sp_depth(&self) -> usize {
    self.savepoint_li.borrow().len()
  }

  /// Reserves distributed sequence batches required by a PL/pgSQL host operation.
  pub(crate) async fn refill_sequence_pending(&self) -> PlResult<()> {
    if self.abort.is_aborted() {
      return Err(PlError::raise(
        "57014",
        "canceling statement due to user request",
      ));
    }
    self
      .engine
      .refill_sequence_pending_for(&self.sequence, self.budget)
      .await
      .map_err(|err| PlError::raise("XX000", err.to_string()))?;
    self.sequence.borrow_mut().reset_eval_cursor();
    Ok(())
  }
}
