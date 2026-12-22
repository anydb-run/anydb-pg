use super::*;

/// Host wrapper that defers the statement `AFTER` trigger until the stream ends.
pub(super) struct CopyInBatchHost<'a, B: KvStore + Clone + 'static> {
  pub(super) inner: EmbedDmlHost<'a, B>,
  pub(super) defer_after: bool,
  pub(super) before_done: bool,
}

impl<'a, B: KvStore + Clone + 'static> CopyInBatchHost<'a, B> {
  pub(super) async fn fire_before_stmt(&mut self) -> PgResult<()> {
    self.before_done = true;
    self.inner.fire_before_stmt(DmlEvent::Insert).await
  }

  pub(super) fn set_row_id_li(&mut self, row_id_li: Vec<i64>) {
    self.inner.set_row_id_li(row_id_li);
  }

  pub(super) fn affected_cnt(&self) -> usize {
    self.inner.affected_cnt()
  }

  pub(super) async fn finish_after(&mut self) -> ExecResult<()> {
    self.defer_after = false;
    self.inner.after_stmt(DmlEvent::Insert).await
  }
}

impl<B: KvStore + Clone + 'static> DmlHostSpi<B> for CopyInBatchHost<'_, B> {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    self.inner.validate_row(projection, row)
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    self.inner.resolve_handle(store, projection, row, pk_col_li)
  }

  fn coerce_value(
    &self,
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    self.inner.coerce_value(store, col_id, value)
  }

  async fn track_predicate_epoch(&self, txn: &mut SqlTxn<B>, store: &TableStore) -> ExecResult<()> {
    self.inner.track_predicate_epoch(txn, store).await
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn defer_auto_id(
    &self,
    auto: &DeferredAutoId<B>,
    conflict: Option<&ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
  ) -> bool {
    self
      .inner
      .defer_auto_id(auto, conflict, target, projection, pk_col_li)
  }

  async fn before_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
    if self.before_done {
      return Ok(());
    }
    self.before_done = true;
    self.inner.before_stmt(event).await
  }

  async fn before_row(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    old_row: Option<&[OwnedDatum]>,
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<BeforeOutcome> {
    self.inner.before_row(event, row, old_row, view).await
  }

  async fn compute_generated_col_li(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self.inner.compute_generated_col_li(event, row, view).await
  }

  async fn validate_check_constraint_li(
    &mut self,
    event: DmlEvent,
    row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<bool> {
    self
      .inner
      .validate_check_constraint_li(event, row, view)
      .await
  }

  async fn prefetch_fk_batch(
    &mut self,
    event: DmlEvent,
    row_li: &[&[OwnedDatum]],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self.inner.prefetch_fk_batch(event, row_li, view).await
  }

  async fn validate_fk(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self.inner.validate_fk(event, old_row, new_row, view).await
  }

  async fn apply_fk_cascade(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self
      .inner
      .apply_fk_cascade(event, old_row, new_row, view)
      .await
  }

  fn cascade_mutated_table(&self, phys_table_id: i64) -> bool {
    self.inner.cascade_mutated_table(phys_table_id)
  }

  fn has_fk(&self) -> bool {
    self.inner.has_fk()
  }

  fn route_partition(
    &self,
    event: DmlEvent,
    row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    self.inner.route_partition(event, row, view)
  }

  async fn maintain_custom_index(
    &mut self,
    event: DmlEvent,
    handle: IndexHandle<'_>,
    store: &TableStore,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> ExecResult<()> {
    self
      .inner
      .maintain_custom_index(event, handle, store, old_row, new_row)
      .await
  }

  async fn capture_transition_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self
      .inner
      .capture_transition_row(event, old_row, new_row, view)
      .await
  }

  async fn after_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self.inner.after_row(event, old_row, new_row, view).await
  }

  async fn after_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
    if self.defer_after {
      Ok(())
    } else {
      self.inner.after_stmt(event).await
    }
  }

  async fn eval_default(
    &mut self,
    col_id: ColId,
    expr: &str,
    generated: bool,
  ) -> ExecResult<Option<OwnedDatum>> {
    self.inner.eval_default(col_id, expr, generated).await
  }

  fn defer_default(
    &self,
    conflict: Option<&ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
    col_id: ColId,
  ) -> bool {
    self
      .inner
      .defer_default(conflict, target, projection, pk_col_li, col_id)
  }

  fn has_before_insert_trigger(&self) -> bool {
    self.inner.has_before_insert_trigger()
  }

  fn has_before_update_trigger(&self) -> bool {
    self.inner.has_before_update_trigger()
  }

  fn has_partition_key(&self) -> bool {
    self.inner.has_partition_key()
  }
}
