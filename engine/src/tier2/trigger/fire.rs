//! Trigger firing entry points for statement, row and deferred phases.

use super::*;

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Fires one statement-trigger phase once against `host`.
  async fn fire_statement_once(&self, fire: StatementFire<'_, B>) -> Result<u64, Tier2Error> {
    let StatementFire {
      set,
      meta,
      event,
      timing,
      host,
      capture,
      spill,
      transition_old,
      transition_new,
      phase_mounted,
      role,
      abort,
      budget,
    } = fire;
    let stack = session_stack(host.tier2_id);
    let mut trig_host = TriggerHostImpl {
      state: self,
      host,
      meta,
      fired: 0,
      transition_old,
      transition_new,
      phase_mounted,
      abort: Some(abort.clone()),
      budget,
    };
    let mut runner =
      TriggerRunner::<_, _, PgDialect>::new(meta, set, &mut trig_host, spill, &stack, role)
        .with_abort(abort.clone());
    runner
      .fire_statement(timing, event, &[], capture)
      .await
      .map_err(trigger_host_error)?;
    Ok(trig_host.fired)
  }

  /// Fires statement triggers of `event` and `timing` against `host`.
  pub(crate) async fn fire_statement_with_host(
    &self,
    req: StmtTriggerReq<'_, B>,
  ) -> Result<u64, Tier2Error> {
    let StmtTriggerReq {
      table_id,
      meta,
      event,
      timing,
      host,
      capture,
      spill,
      engine,
      budget,
      abort,
    } = req;
    let role = host_repl_role(host);
    let Some(set) = self.trigger_set(table_id) else {
      return Ok(0);
    };
    if !set.mask().has(timing, Level::Statement, event) {
      return Ok(0);
    }
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));
    loop {
      let notice_cnt = host.notice_li.borrow().len();
      host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
      // The savepoint discards the whole phase, so rerunning every trigger in
      // it cannot duplicate an earlier trigger's staged writes.
      let attempt = self
        .fire_statement_once(StatementFire {
          set: &set,
          meta,
          event,
          timing,
          host,
          capture: capture.as_deref(),
          spill: &mut *spill,
          transition_old: None,
          transition_new: None,
          phase_mounted: false,
          role,
          abort,
          budget,
        })
        .await;
      match attempt {
        Ok(fired) => {
          host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
          return Ok(fired);
        }
        Err(err) => {
          host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
          host.notice_li.borrow_mut().truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            return Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
            return Err(Tier2Error::message(refill.to_string()));
          }
          seq.borrow_mut().reset_eval_cursor();
        }
      }
    }
  }

  /// Fires `BEFORE` row triggers and returns the resulting [`Action`].
  pub(crate) async fn fire_before_row(
    &self,
    req: BeforeRowReq<'_, B>,
  ) -> Result<Action, Tier2Error> {
    let BeforeRowReq {
      set,
      meta,
      event,
      old,
      new,
      target_col_li,
      host,
      engine,
      budget,
      abort,
    } = req;
    if !set.mask().has(Timing::Before, Level::Row, event) {
      return Ok(Action::Continue);
    }
    let role = host_repl_role(host);
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));
    loop {
      let notice_cnt = host.notice_li.borrow().len();
      host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
      let stack = session_stack(host.tier2_id);
      let attempt = if event == Event::Delete {
        let Some(old_img) = old else {
          return Err(Tier2Error::message("DELETE requires an OLD row image"));
        };
        let mut trig_host = TriggerHostImpl {
          state: self,
          host,
          meta,
          fired: 0,
          transition_old: None,
          transition_new: None,
          phase_mounted: false,
          abort: Some(abort.clone()),
          budget,
        };
        let mut spill = HioSpill::default();
        let mut runner = TriggerRunner::<_, _, PgDialect>::new(
          meta,
          set,
          &mut trig_host,
          &mut spill,
          &stack,
          role,
        )
        .with_abort(abort.clone());
        runner
          .before_delete(old_img)
          .await
          .map_err(trigger_host_error)
      } else {
        let mut trig_host = TriggerHostImpl {
          state: self,
          host,
          meta,
          fired: 0,
          transition_old: None,
          transition_new: None,
          phase_mounted: false,
          abort: Some(abort.clone()),
          budget,
        };
        let mut spill = HioSpill::default();
        let mut runner = TriggerRunner::<_, _, PgDialect>::new(
          meta,
          set,
          &mut trig_host,
          &mut spill,
          &stack,
          role,
        )
        .with_abort(abort.clone());
        runner
          .before_row(event, old, new.clone(), target_col_li)
          .await
          .map_err(trigger_host_error)
      };
      match attempt {
        Ok(action) => {
          host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
          return Ok(action);
        }
        Err(err) => {
          host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
          host.notice_li.borrow_mut().truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            return Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
            return Err(Tier2Error::message(refill.to_string()));
          }
          seq.borrow_mut().reset_eval_cursor();
        }
      }
    }
  }

  /// Fires the `INSTEAD OF` row trigger chain of one view.
  pub(crate) async fn fire_instead_of_row(
    &self,
    req: InsteadOfRowReq<'_, B>,
  ) -> Result<Action, Tier2Error> {
    let InsteadOfRowReq {
      set,
      meta,
      event,
      old,
      new,
      host,
      engine,
      budget,
      abort,
    } = req;
    if !set.mask().has(Timing::InsteadOf, Level::Row, event) {
      return Ok(Action::Continue);
    }
    let role = host_repl_role(host);
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));
    loop {
      let notice_cnt = host.notice_li.borrow().len();
      host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
      let stack = session_stack(host.tier2_id);
      let mut trig_host = TriggerHostImpl {
        state: self,
        host,
        meta,
        fired: 0,
        transition_old: None,
        transition_new: None,
        phase_mounted: false,
        abort: Some(abort.clone()),
        budget,
      };
      let mut spill = HioSpill::default();
      let mut runner =
        TriggerRunner::<_, _, PgDialect>::new(meta, set, &mut trig_host, &mut spill, &stack, role)
          .with_abort(abort.clone());
      let attempt = runner
        .instead_of_row(event, old, new.clone())
        .await
        .map_err(trigger_host_error);
      match attempt {
        Ok(action) => {
          host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
          return Ok(action);
        }
        Err(err) => {
          host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
          host.notice_li.borrow_mut().truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            return Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
            return Err(Tier2Error::message(refill.to_string()));
          }
          seq.borrow_mut().reset_eval_cursor();
        }
      }
    }
  }

  /// Runs the unified `AFTER` phase (`AFTER ROW` + deferred enqueue +
  /// `AFTER STATEMENT`), sharing one read-only transition source across every
  /// row and statement trigger in O(N), for an ordered statement-event list.
  pub(crate) async fn fire_after_phase_li(
    &self,
    req: AfterPhaseReq<'_, B>,
    stmt_event_li: &[Event],
  ) -> Result<(), Tier2Error> {
    let AfterPhaseReq {
      table_id,
      meta,
      target_col_set_li,
      mut after_queue,
      mut after_spill,
      mut capture,
      mut capture_spill,
      host,
      after_trigger,
      role,
      engine,
      budget,
      abort,
    } = req;
    let Some(set) = self.trigger_set(table_id) else {
      let _ = after_queue.clear(&mut after_spill).await;
      let _ = capture.clear(&mut capture_spill).await;
      return Ok(());
    };
    let has_row = !after_queue.is_empty();
    let has_stmt = stmt_event_li
      .iter()
      .any(|event| set.mask().has(Timing::After, Level::Statement, *event));
    if !has_row && !has_stmt {
      let _ = after_queue.clear(&mut after_spill).await;
      let _ = capture.clear(&mut capture_spill).await;
      return Ok(());
    }
    let shared_spill = Rc::new(RefCell::new(capture_spill));
    let transition_old = capture
      .old
      .take()
      .map(|buf| Rc::new(SharedTransitionSource::new(buf, Rc::clone(&shared_spill))));
    let transition_new = capture
      .new
      .take()
      .map(|buf| Rc::new(SharedTransitionSource::new(buf, Rc::clone(&shared_spill))));
    let marker_capture =
      TransitionCapture::new(transition_old.is_some(), transition_new.is_some(), 0);
    let table_meta_rc = Rc::new(meta.clone());
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));

    let phase_res = async {
      loop {
        let notice_cnt = host.notice_li.borrow().len();
        host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
        let attempt = async {
          if has_row {
            let mut cursor = after_queue.batch_cursor();
            while let Some((_, batch)) = cursor
              .next_batch(&after_queue, &after_spill)
              .await
              .map_err(trigger_host_error)?
            {
              for ev in batch {
                let target_col_li = target_col_set_li
                  .get(ev.target_col_li_idx as usize)
                  .map_or(&[][..], Vec::as_slice);
                let deferred_idx_li = {
                  let stack = session_stack(host.tier2_id);
                  let mut trig_host = TriggerHostImpl {
                    state: self,
                    host,
                    meta,
                    fired: 0,
                    transition_old: transition_old.clone(),
                    transition_new: transition_new.clone(),
                    phase_mounted: true,
                    abort: Some(abort.clone()),
                    budget,
                  };
                  let mut runner = TriggerRunner::<_, _, PgDialect>::new(
                    meta,
                    &set,
                    &mut trig_host,
                    &mut after_spill,
                    &stack,
                    role,
                  )
                  .with_abort(abort.clone());
                  runner
                    .after_row_filtered(
                      AfterRowInput {
                        event: ev.event,
                        old: ev.old.as_ref(),
                        new: ev.new.as_ref(),
                        target_col_li,
                        capture: Some(&marker_capture),
                      },
                      |trig| after_trigger.borrow().is_deferred(meta.schema_id, trig),
                    )
                    .await
                    .map_err(trigger_host_error)?
                };
                for idx in deferred_idx_li {
                  let Some(trigger) = set.trigger(idx) else {
                    continue;
                  };
                  AfterTriggerState::push_deferred(
                    after_trigger,
                    DeferredScope {
                      table_id,
                      table_meta: Rc::clone(&table_meta_rc),
                      trigger_set: Rc::clone(&set),
                      trigger: trigger.clone(),
                    },
                    ev.event,
                    ev.old.clone(),
                    ev.new.clone(),
                  )
                  .await?;
                }
              }
            }
          }
          if has_stmt {
            for &stmt_event in stmt_event_li {
              if !set.mask().has(Timing::After, Level::Statement, stmt_event) {
                continue;
              }
              self
                .fire_statement_once(StatementFire {
                  set: &set,
                  meta,
                  event: stmt_event,
                  timing: Timing::After,
                  host,
                  capture: Some(&marker_capture),
                  spill: &mut after_spill,
                  transition_old: transition_old.clone(),
                  transition_new: transition_new.clone(),
                  phase_mounted: true,
                  role,
                  abort,
                  budget,
                })
                .await?;
            }
          }
          Ok::<(), Tier2Error>(())
        }
        .await;

        match attempt {
          Ok(()) => {
            host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
            return Ok(());
          }
          Err(err) => {
            host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
            host.notice_li.borrow_mut().truncate(notice_cnt);
            if !matches!(err, Tier2Error::SequenceRefill) {
              return Err(err);
            }
            if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
              return Err(Tier2Error::message(refill.to_string()));
            }
            seq.borrow_mut().reset_eval_cursor();
          }
        }
      }
    }
    .await;

    host.clear_transition_table_li();
    let queue_clear = after_queue.clear(&mut after_spill).await;
    if let Some(src) = transition_old
      && let Err(err) = SharedTransitionSource::clear_owned(src).await
    {
      log::warn!("old transition table cleanup failed: {err}");
    }
    if let Some(src) = transition_new
      && let Err(err) = SharedTransitionSource::clear_owned(src).await
    {
      log::warn!("new transition table cleanup failed: {err}");
    }
    phase_res?;
    queue_clear.map_err(trigger_host_error)
  }

  /// Fires pending deferred constraint triggers (all, or matching `filter_key_li`).
  pub(crate) async fn fire_deferred_triggers(
    &self,
    engine: &EngineCtx<B>,
    req: DeferredFireReq<'_, B>,
  ) -> Result<(), Tier2Error> {
    let DeferredFireReq {
      after_trigger,
      filter_key_li,
      host,
      budget,
      abort,
    } = req;
    if !after_trigger.borrow().has_pending_deferred() {
      return Ok(());
    }
    let role = host_repl_role(host);
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));
    loop {
      if after_trigger
        .borrow()
        .next_pending_idx(filter_key_li)
        .is_none()
      {
        break;
      }
      let notice_cnt = host.notice_li.borrow().len();
      let fired_undo_mark = after_trigger.borrow().fired_undo_li.len();
      host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
      let attempt = async {
        loop {
          let Some(batch_start) = after_trigger.borrow().next_pending_idx(filter_key_li) else {
            break;
          };
          let mut cursor = after_trigger
            .borrow()
            .deferred_queue
            .batch_cursor_at(batch_start);
          let mut fired_any = false;
          while let Some((base_idx, batch)) =
            AfterTriggerState::read_deferred_batch(after_trigger, &mut cursor).await?
          {
            for (offset, ev) in batch.into_iter().enumerate() {
              let ev_idx = base_idx + offset;
              if !after_trigger
                .borrow()
                .is_event_pending(ev_idx, filter_key_li, ev.queue_scope)
              {
                continue;
              }
              let scope = after_trigger
                .borrow()
                .deferred_scope_li
                .get(ev.queue_scope as usize)
                .cloned();
              let Some(scope) = scope else {
                after_trigger.borrow_mut().mark_event_fired(ev_idx);
                continue;
              };
              fired_any = true;
              let stack = session_stack(host.tier2_id);
              let mut dummy_spill = HioSpill::new(None);
              let mut trig_host = TriggerHostImpl {
                state: self,
                host,
                meta: &scope.table_meta,
                fired: 0,
                transition_old: None,
                transition_new: None,
                phase_mounted: false,
                abort: Some(abort.clone()),
                budget,
              };
              let mut runner = TriggerRunner::<_, _, PgDialect>::new(
                &scope.table_meta,
                &scope.trigger_set,
                &mut trig_host,
                &mut dummy_spill,
                &stack,
                role,
              )
              .with_abort(abort.clone());
              runner
                .fire_single_after_row(&scope.trigger, ev.event, ev.old.as_ref(), ev.new.as_ref())
                .await
                .map_err(trigger_host_error)?;
              after_trigger.borrow_mut().mark_event_fired(ev_idx);
            }
          }
          if !fired_any {
            break;
          }
        }
        Ok::<(), Tier2Error>(())
      }
      .await;
      match attempt {
        Ok(()) => {
          host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
          AfterTriggerState::reclaim_if_all_fired(after_trigger).await;
          return Ok(());
        }
        Err(err) => {
          after_trigger
            .borrow_mut()
            .unmark_fired_since(fired_undo_mark);
          host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
          host.notice_li.borrow_mut().truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            return Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
            return Err(Tier2Error::message(refill.to_string()));
          }
          seq.borrow_mut().reset_eval_cursor();
        }
      }
    }
    AfterTriggerState::reclaim_if_all_fired(after_trigger).await;
    Ok(())
  }

  /// Validates constraint names for `SET CONSTRAINTS` and applies mode changes,
  /// firing matching deferred triggers immediately when switched to `IMMEDIATE`.
  pub(crate) async fn apply_set_constraints(
    &self,
    engine: &EngineCtx<B>,
    req: SetConstraintsReq<'_, B>,
  ) -> Result<(), Tier2Error> {
    let SetConstraintsReq {
      org_id,
      db_id,
      after_trigger,
      host,
      sql,
      budget,
      abort,
    } = req;
    let parsed =
      parse_set_constraints_sql(sql).map_err(|(code, msg)| Tier2Error::sql(code, msg))?;
    let resolved_key_li = if parsed.all {
      Vec::new()
    } else {
      self.resolve_constraint_name_li(engine, (org_id, db_id), &parsed.name_li, parsed.deferred)?
    };
    after_trigger
      .borrow_mut()
      .set_constraints_mode(parsed.all, &resolved_key_li, parsed.deferred);
    if !parsed.deferred {
      let filter = (!parsed.all).then_some(resolved_key_li.as_slice());
      self
        .fire_deferred_triggers(
          engine,
          DeferredFireReq {
            after_trigger,
            filter_key_li: filter,
            host,
            budget,
            abort,
          },
        )
        .await?;
    }
    Ok(())
  }

  fn resolve_constraint_name_li(
    &self,
    engine: &EngineCtx<B>,
    scope: (OrgId, DatabaseId),
    raw_name_li: &[String],
    deferred: bool,
  ) -> Result<Vec<ConstraintScopeKey>, Tier2Error> {
    let (org_id, db_id) = scope;
    let dir = engine.catalog.dir.borrow();
    let trigger_map = self.trigger_map.borrow();
    let mut out = Vec::with_capacity(raw_name_li.len());
    for raw in raw_name_li {
      let (schema_opt, cname) = match raw.rsplit_once('.') {
        Some((s, c)) => (Some(s), c),
        None => (None, raw.as_str()),
      };
      let target_schema_id = if let Some(schema_name) = schema_opt {
        let Some(sid) = dir.schema(org_id, db_id, schema_name).map(|s| s.schema_id) else {
          return Err(Tier2Error::sql(
            "42704",
            format!("constraint \"{raw}\" does not exist"),
          ));
        };
        Some(sid)
      } else {
        None
      };
      let mut found_any = false;
      let mut found_deferrable = false;
      let cname_lower = cname.to_ascii_lowercase();
      for (_, embed) in dir.table_li(org_id, db_id) {
        if let Some(sid) = target_schema_id
          && embed.meta.schema_id != sid
        {
          continue;
        }
        let mut matched_here = false;
        if let Some(set) = trigger_map.get(&embed.meta.table_id.get()) {
          for trig in set.trigger_li() {
            if trig.is_constraint && trig.name.as_str().eq_ignore_ascii_case(cname) {
              found_any = true;
              matched_here = true;
              found_deferrable |= trig.deferrable;
            }
          }
        }
        for constr in &embed.meta.constraint_li {
          if constr.name.as_str().eq_ignore_ascii_case(cname) {
            found_any = true;
            matched_here = true;
          }
        }
        if matched_here {
          let key = (embed.meta.schema_id, cname_lower.clone());
          if !out.contains(&key) {
            out.push(key);
          }
        }
      }
      if !found_any {
        return Err(Tier2Error::sql(
          "42704",
          format!("constraint \"{raw}\" does not exist"),
        ));
      }
      if deferred && !found_deferrable {
        return Err(Tier2Error::sql(
          "55000",
          format!("constraint \"{cname}\" is not deferrable"),
        ));
      }
    }
    Ok(out)
  }

  /// Captures one affected row's `OLD`/`NEW` image into `capture` for transition tables.
  ///
  /// `spill` is owned by the statement so sealed segments stay readable when
  /// the statement trigger later replays the transition tables.
  pub(crate) async fn capture_transition_row(
    capture: &mut TransitionCapture,
    spill: &mut HioSpill,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), String> {
    if let Some(row) = old {
      capture
        .push_old(spill, row)
        .await
        .map_err(|err| err.to_string())?;
    }
    if let Some(row) = new {
      capture
        .push_new(spill, row)
        .await
        .map_err(|err| err.to_string())?;
    }
    Ok(())
  }
}
