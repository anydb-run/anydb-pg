use super::*;

impl<B: KvClient> DmlHostSpi<B> for EmbedDmlHost<'_, B> {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    constraint::validate_enum_not_null(self.bridge, &self.table, projection, row)
      .map_err(ExecError::Diag)
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    if pk_col_li.is_empty() {
      return self.next_row_id();
    }
    let meta = store.meta();
    let mut value_li = Vec::with_capacity(pk_col_li.len());
    for col in pk_col_li {
      let Some(slot) = projection.iter().position(|item| item == col) else {
        return Err(ExecError::Invalid("primary key column is not projected"));
      };
      let Some(value) = row.get(slot) else {
        return Err(ExecError::Invalid(
          "primary key column is missing from the row",
        ));
      };
      if value.is_null() {
        // A primary key column is implicitly `NOT NULL`. Reporting it here
        // keeps the conflict probe from allocating a synthetic row id for a
        // row that can never be stored.
        let name = meta.column(*col).map_or("?", |column| column.name.as_str());
        return Err(ExecError::Diag(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!("null value in column \"{name}\" violates not-null constraint"),
          )
          .with_table(meta.name.as_str())
          .with_column(name),
        )));
      }
      value_li.push(value.clone());
    }
    let value_ref_li: Vec<&OwnedDatum> = value_li.iter().collect();
    if let Some(handle) = anydb_exec::encode_pk_handle_for_col_li(meta, pk_col_li, &value_ref_li) {
      return Ok(handle);
    }
    let pair_li: Vec<(ColId, OwnedDatum)> = pk_col_li.iter().copied().zip(value_li).collect();
    encode_pk_handle(meta, &pair_li).ok_or(ExecError::Invalid("unsupported primary key type"))
  }

  fn coerce_value(
    &self,
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    match store.meta().column(col_id) {
      Some(column) => coerce_for_column(column, value).map_err(ExecError::Diag),
      None => Ok(value),
    }
  }

  async fn track_predicate_epoch(&self, txn: &mut SqlTxn<B>, store: &TableStore) -> ExecResult<()> {
    // A partial unique probe is a predicate read, not a point read: it asserts
    // that no stored row matches the index key under the predicate. The exact
    // index key the compiled probe reads is rewritten by this transaction's
    // own maintenance, so commit filters it out of the read set. Tracking the
    // table epoch keeps the phantom write the probe depends on inside the
    // serializable conflict set.
    if !txn.isolation().is_serializable() {
      return Ok(());
    }
    let meta = store.meta();
    if !has_predicated_unique(&self.table) && !has_predicated_unique(meta) {
      return Ok(());
    }
    // A partial unique predicate is table-wide: the probe has no narrow key
    // range, so the whole scope epoch must stay tracked.
    txn
      .track_range_epoch(meta.phys_table_id, meta.scope_id, &[], &[])
      .await
      .map_err(|err| ExecError::Diag(store_error_diag(err)))?;
    Ok(())
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    Some(&self.table)
  }

  fn has_before_insert_trigger(&self) -> bool {
    self
      .trigger_mask
      .has(Timing::Before, Level::Row, Event::Insert)
  }

  fn has_before_update_trigger(&self) -> bool {
    self
      .trigger_mask
      .has(Timing::Before, Level::Row, Event::Update)
  }

  fn has_fk(&self) -> bool {
    !self.fk_li.is_empty() || !self.incoming_fk_li.is_empty()
  }

  fn cascade_mutated_table(&self, phys_table_id: i64) -> bool {
    self.cascade_state.borrow().has_mutated(phys_table_id)
  }

  fn has_partition_key(&self) -> bool {
    self.is_partitioned()
  }

  fn defer_default(
    &self,
    conflict: Option<&anydb_exec::ConflictSpec>,
    target: Option<&[ColId]>,
    projection: &[ColId],
    pk_col_li: &[ColId],
    col_id: ColId,
  ) -> bool {
    self.defer_autoid
      && !self.has_before_insert_trigger()
      && !self.is_partitioned()
      && defer_default_for(self, conflict, target, projection, pk_col_li, col_id)
  }

  async fn eval_default(
    &mut self,
    _col_id: ColId,
    expr: &str,
    generated: bool,
  ) -> ExecResult<Option<OwnedDatum>> {
    // A generated expression reads the row being written, so a scope-less
    // evaluation can never resolve its base columns: answer NULL and let
    // [`Self::compute_generated_col_li`] derive the value. The transmitted
    // flag is authoritative; the textual scan only stands until it retires.
    if generated
      || self.table.column_li.iter().any(|column| {
        column.attgenerated != GeneratedKind::None
          && matches!(&column.default_val, Some(OwnedDatum::Text(text)) if text.as_str() == expr)
      })
    {
      return Ok(Some(OwnedDatum::Null));
    }
    prefetch_default_nextval_li(self.bridge, expr)
      .await
      .map_err(ExecError::Diag)?;
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(None);
    };
    let mut guard = cell.borrow_mut();
    let Some(host) = guard.as_mut() else {
      return Ok(None);
    };
    let value = host
      .eval_row_expr(&self.table, expr, None, None)
      .map_err(pl_diag_err)
      .map_err(ExecError::Diag)?;
    Ok(Some(value))
  }

  async fn before_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
    self.fire_before_stmt(event).await.map_err(ExecError::Diag)
  }

  async fn before_row(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    old_row: Option<&[OwnedDatum]>,
    view: RowView<'_>,
  ) -> ExecResult<BeforeOutcome> {
    let trig_event = event_of(event);
    if !self
      .trigger_mask
      .has(Timing::Before, Level::Row, trig_event)
    {
      return Ok(BeforeOutcome::Keep);
    }
    let Some(trigger_set) = self.trigger_set.as_deref() else {
      return Ok(BeforeOutcome::Keep);
    };
    // A `DELETE` trigger only observes `OLD`; the tier-2 layer dispatches it to
    // the delete chain and ignores the placeholder `NEW` image.
    let new_img = if event == DmlEvent::Delete {
      RowImage::new(Vec::new())
    } else {
      self.image_for(view, row)
    };
    let old_img = match event {
      DmlEvent::Insert => None,
      _ => old_row.map(|old| self.image_for(view, old)),
    };
    let target_col_li = self.trigger_target_col_li(event).to_vec();
    let Some(mut lease) = self.pl_host.as_ref().and_then(HostLease::acquire) else {
      return Ok(BeforeOutcome::Keep);
    };
    let Some(host) = lease.host_mut() else {
      return Ok(BeforeOutcome::Keep);
    };
    let fired = self
      .bridge
      .engine
      .tier2
      .fire_before_row(BeforeRowReq {
        set: trigger_set,
        meta: &self.table,
        event: trig_event,
        old: old_img.as_ref(),
        new: new_img,
        target_col_li: &target_col_li,
        host,
        engine: self.bridge.engine,
        budget: self.bridge.budget,
        abort: self.bridge.abort,
      })
      .await;
    let action = fired.map_err(|err| ExecError::Diag(tier2_diag(err)))?;
    match action {
      Action::Skip => Ok(BeforeOutcome::Skip),
      Action::Continue => Ok(BeforeOutcome::Keep),
      Action::Proceed(rewritten) => {
        if event != DmlEvent::Delete {
          let (store, projection) = view;
          image::apply_image(&self.table, store.meta(), projection, &rewritten, row);
        }
        Ok(BeforeOutcome::Keep)
      }
    }
  }

  async fn compute_generated_col_li(
    &mut self,
    event: DmlEvent,
    row: &mut DataRow,
    view: RowView<'_>,
  ) -> ExecResult<()> {
    if !self.has_generated || event == DmlEvent::Delete {
      return Ok(());
    }
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(());
    };
    let mut img = self.image_for(view, row);
    {
      let mut guard = cell.borrow_mut();
      let Some(host) = guard.as_mut() else {
        return Ok(());
      };
      recompute_generated_with_host(&self.table, &mut img, host)
        .map_err(|err| ExecError::Diag(tier2_diag(err)))?;
    }
    let (store, projection) = view;
    image::apply_image(&self.table, store.meta(), projection, &img, row);
    Ok(())
  }

  async fn validate_check_constraint_li(
    &mut self,
    event: DmlEvent,
    row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<bool> {
    if !self.has_check || event == DmlEvent::Delete {
      return Ok(true);
    }
    let Some(cell) = self.pl_host.as_ref() else {
      return Ok(true);
    };
    let img = self.image_for(view, row);
    let mut guard = cell.borrow_mut();
    let Some(host) = guard.as_mut() else {
      return Ok(true);
    };
    constraint::validate_check_li(&self.table, &img, host).map_err(ExecError::Diag)?;
    Ok(true)
  }

  async fn prefetch_fk_batch(
    &mut self,
    event: DmlEvent,
    row_li: &[&[OwnedDatum]],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    if event == DmlEvent::Delete || self.fk_li.is_empty() || row_li.is_empty() {
      return Ok(());
    }
    let (store, projection) = view;
    let txn_rc = Rc::clone(&self.bridge.txn);
    let mut txn = txn_rc.lock().await;
    constraint::prefetch_fk_batch(
      self.bridge,
      constraint::FkBatchPrefetchReq {
        table: &self.table,
        fk_li: &self.fk_li,
        cache: &mut self.fk_cache,
        store_meta: store.meta(),
        projection,
        row_li,
      },
      &mut txn,
    )
    .await
    .map_err(ExecError::Diag)
  }

  async fn validate_fk(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    let (store, projection) = view;
    let txn_rc = Rc::clone(&self.bridge.txn);
    let mut txn = txn_rc.lock().await;
    if event != DmlEvent::Delete && !self.fk_li.is_empty() {
      let pair_li = image::parent_pairs(&self.table, store.meta(), projection, new_row);
      constraint::validate_fk_li(
        self.bridge,
        &self.table,
        &self.fk_li,
        &mut self.fk_cache,
        &pair_li,
        &mut txn,
      )
      .await
      .map_err(ExecError::Diag)?;
    }
    if event != DmlEvent::Insert {
      let new_pair_li = image::parent_pairs(&self.table, store.meta(), projection, new_row);
      let old_pair_li = match event {
        DmlEvent::Update => {
          old_row.map(|old| image::parent_pairs(&self.table, store.meta(), projection, old))
        }
        DmlEvent::Delete | DmlEvent::Insert => None,
      };
      let (key_row, updated, self_handle) = if event == DmlEvent::Delete {
        let handle = encode_pk_handle(&self.table, &new_pair_li);
        (new_pair_li.as_slice(), None, handle)
      } else {
        (
          old_pair_li.as_deref().unwrap_or(new_pair_li.as_slice()),
          Some(new_pair_li.as_slice()),
          None,
        )
      };
      constraint::validate_incoming_fk_li(
        self.bridge,
        &self.incoming_fk_li,
        &mut self.incoming_cache,
        constraint::IncomingFkCheck {
          parent: &self.table,
          store_meta: store.meta(),
          old_row: key_row,
          new_row: updated,
          self_handle: self_handle.as_ref(),
        },
        &mut txn,
      )
      .await
      .map_err(ExecError::Diag)?;
    }
    Ok(())
  }

  async fn apply_fk_cascade(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    if event == DmlEvent::Insert || self.incoming_fk_li.is_empty() {
      return Ok(());
    }
    let (store, projection) = view;
    let new_pair_li = image::parent_pairs(&self.table, store.meta(), projection, new_row);
    let old_pair_li = match event {
      DmlEvent::Update => {
        old_row.map(|old| image::parent_pairs(&self.table, store.meta(), projection, old))
      }
      DmlEvent::Delete | DmlEvent::Insert => None,
    };
    let (key_row, updated, self_handle) = if event == DmlEvent::Delete {
      let handle = encode_pk_handle(&self.table, &new_pair_li);
      (new_pair_li.as_slice(), None, handle)
    } else {
      (
        old_pair_li.as_deref().unwrap_or(new_pair_li.as_slice()),
        Some(new_pair_li.as_slice()),
        None,
      )
    };
    cascade::apply_incoming_fk_li(
      self.bridge,
      &self.incoming_fk_li,
      &mut self.incoming_cache,
      constraint::IncomingFkCheck {
        parent: &self.table,
        store_meta: store.meta(),
        old_row: key_row,
        new_row: updated,
        self_handle: self_handle.as_ref(),
      },
      &self.cascade_state,
    )
    .await
    .map_err(ExecError::Diag)
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<Option<PartitionTarget>> {
    self.route_target(view, row).map_err(ExecError::Diag)
  }

  async fn maintain_custom_index(
    &mut self,
    event: DmlEvent,
    index_handle: IndexHandle<'_>,
    store: &TableStore,
    _old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> ExecResult<()> {
    if !self.has_gin && !self.has_hnsw {
      return Ok(());
    }
    let IndexHandle { handle, old_handle } = index_handle;
    let meta = store.meta();
    let projection = store.full_projection();
    let new_img = image::image_of(&self.table, meta, &projection, new_row);
    let col_pos_li = col_pos_map(&self.table);
    if self.has_gin {
      let table_id = self.table.table_id.get();
      let pending = Rc::clone(&self.bridge.gin_pending);
      let mut pending = pending.borrow_mut();
      match event {
        DmlEvent::Insert => {
          pending.stage_upsert(
            &self.bridge.engine.tier2,
            table_id,
            handle,
            &new_img.val_li,
            &col_pos_li,
          );
        }
        DmlEvent::Update => {
          pending.stage_delete(
            &self.bridge.engine.tier2,
            table_id,
            old_handle.unwrap_or(handle),
          );
          pending.stage_upsert(
            &self.bridge.engine.tier2,
            table_id,
            handle,
            &new_img.val_li,
            &col_pos_li,
          );
        }
        DmlEvent::Delete => {
          pending.stage_delete(&self.bridge.engine.tier2, table_id, handle);
        }
      }
    }
    if self.has_hnsw {
      self.maintain_hnsw(event, handle, old_handle, &new_img, &col_pos_li);
    }
    Ok(())
  }

  async fn capture_transition_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    if self.trigger_mask.is_empty() || (!self.need_capture_old && !self.need_capture_new) {
      return Ok(());
    }
    let old_img = old_row
      .filter(|_| self.need_capture_old)
      .map(|row| self.image_for(view, row));
    let new_img =
      (event != DmlEvent::Delete && self.need_capture_new).then(|| self.image_for(view, new_row));
    Tier2State::<B>::capture_transition_row(&mut self.capture, &mut self.spill, old_img, new_img)
      .await
      .map_err(|err| ExecError::Diag(Box::new(PgDiag::new(SQLSTATE_INTERNAL_ERROR, err))))?;
    Ok(())
  }

  async fn after_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: RowView<'_>,
  ) -> ExecResult<()> {
    self.affected_cnt = self.affected_cnt.saturating_add(1);
    let bit = dml_event_bit(event);
    if self.row_after_mask & bit == 0 {
      return Ok(());
    }
    let frame_idx = match self.query_frame {
      Some(idx) => idx,
      None => {
        let idx = self.bridge.after_trigger.borrow_mut().push_query();
        self.query_frame = Some(idx);
        idx
      }
    };
    let target_col_li_idx = match event {
      DmlEvent::Update => {
        let target_col_li = self.trigger_target_col_li(DmlEvent::Update);
        self
          .bridge
          .after_trigger
          .borrow_mut()
          .intern_target_col_li(frame_idx, target_col_li)
      }
      _ => 0,
    };
    let old_img = old_row.map(|row| self.image_for(view, row));
    let new_img = (event != DmlEvent::Delete).then(|| self.image_for(view, new_row));
    AfterTriggerState::push_query_row(
      &self.bridge.after_trigger,
      frame_idx,
      event_of(event),
      target_col_li_idx,
      old_img,
      new_img,
    )
    .await
    .map_err(|err| ExecError::Diag(tier2_diag(err)))?;
    Ok(())
  }

  async fn after_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
    self.after_stmt_li(&[event]).await
  }

  async fn after_stmt_li(&mut self, event_li: &[DmlEvent]) -> ExecResult<()> {
    let frame = self
      .query_frame
      .take()
      .and_then(|idx| self.bridge.after_trigger.borrow_mut().pop_query(idx));
    let stmt_event_li: Vec<Event> = event_li.iter().copied().map(event_of).collect();
    let has_stmt_event = stmt_event_li.iter().any(|event| {
      self
        .trigger_mask
        .has(Timing::After, Level::Statement, *event)
    });
    if self.row_after_mask == 0
      && !has_stmt_event
      && !self.need_capture_old
      && !self.need_capture_new
      && frame.is_none()
    {
      return Ok(());
    }
    let work_mem = self.bridge.engine.runtime.work_mem;
    let mut frame = frame.unwrap_or_else(|| AfterQueryFrame {
      queue: AfterQueue::new(work_mem),
      spill: HioSpill::default(),
      target_col_set_li: vec![Vec::new()],
    });
    let mut capture = replace(
      &mut self.capture,
      TransitionCapture::new(self.need_capture_old, self.need_capture_new, work_mem),
    );
    let mut capture_spill = take(&mut self.spill);
    let Some(mut lease) = self.pl_host.as_ref().and_then(HostLease::acquire) else {
      let _ = frame.queue.clear(&mut frame.spill).await;
      let _ = capture.clear(&mut capture_spill).await;
      return Ok(());
    };
    let Some(host) = lease.host_mut() else {
      let _ = frame.queue.clear(&mut frame.spill).await;
      let _ = capture.clear(&mut capture_spill).await;
      return Ok(());
    };
    let role = self.repl_role;
    self
      .bridge
      .engine
      .tier2
      .fire_after_phase_li(
        AfterPhaseReq {
          table_id: self.table.table_id.get(),
          meta: &self.table,
          target_col_set_li: frame.target_col_set_li,
          after_queue: frame.queue,
          after_spill: frame.spill,
          capture,
          capture_spill,
          host,
          after_trigger: &self.bridge.after_trigger,
          role,
          engine: self.bridge.engine,
          budget: self.bridge.budget,
          abort: self.bridge.abort,
        },
        &stmt_event_li,
      )
      .await
      .map_err(|err| ExecError::Diag(tier2_diag(err)))?;
    Ok(())
  }
}
