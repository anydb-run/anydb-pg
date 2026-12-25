use anydb_base::DatabaseId;
use anydb_spi_rel::RelTxn;

use super::*;
use crate::engine::OrgId;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Starts or keeps the transaction of an explicit `BEGIN` block.
  pub(in crate::sql) async fn exec_begin(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid BEGIN statement"));
    };
    let Stmt::Transaction(txn_stmt) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid BEGIN statement"));
    };
    if self.txn.shared.is_none() {
      let txn_start = Instant::now();
      let anchored = TimeoutBudget::new(
        budget.stmt_deadline,
        deadline(self.effective_timeout().transaction_ms, txn_start),
        budget.lock_deadline,
      );
      let effective_budget = stricter(anchored, self.budget_at(txn_start));
      let isolation = if mode_word_li(&parsed.arena, txn_stmt.mode_li)
        .iter()
        .any(|word| word.eq_ignore_ascii_case("isolation"))
      {
        isolation_of_nodes(&parsed.arena, txn_stmt.mode_li)?
      } else {
        self
          .txn
          .default_isolation
          .unwrap_or(IsolationLevel::ReadCommitted)
      };
      let txn = self.begin_txn_with(effective_budget, isolation).await?;
      self.engine.register_active_txn(
        u32::try_from(self.advisory_session()).unwrap_or(0),
        txn.start_ts(),
      );
      self.txn.start = Some(txn_start);
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
      // A nested `BEGIN` is a no-op in PostgreSQL and must keep savepoints.
      self.txn.plugin_savepoint_li.clear();
      self.txn.routine_savepoint_li.clear();
      self.txn.index_savepoint_li.clear();
    }
    self.ensure_plugin_txn();
    self.txn.explicit = true;
    self.txn.state = TransactionStatus::InTransaction;
    self.output.out_tag = String::from("BEGIN");
    Ok(())
  }

  pub(in crate::sql) async fn exec_savepoint(&mut self, text: &str) -> PgResult<()> {
    let name = parsed_savepoint_name(text)?;
    let name = name.as_str();
    let Some(txn_rc) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .savepoint(name)
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().savepoint(name);
    self.txn.hnsw_pending.borrow_mut().savepoint(name);
    self.txn.fk_ref_cache.borrow_mut().savepoint(name);
    self
      .txn
      .notify_buf
      .savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self
      .guc
      .savepoint_li
      .push((name.to_owned(), self.guc.undo_li.len()));
    self.ensure_plugin_txn();
    let mark = self
      .txn
      .plugin_txn
      .as_ref()
      .map_or(0, |state| state.borrow().savepoint());
    self.txn.plugin_savepoint_li.push((name.to_owned(), mark));
    self
      .txn
      .routine_savepoint_li
      .push((name.to_owned(), self.txn.pending_routine_li.len()));
    self
      .txn
      .index_savepoint_li
      .push((name.to_owned(), self.txn.index_undo_li.borrow().len()));
    self.txn.after_trigger.borrow_mut().savepoint(name);
    self.output.out_tag = String::from("SAVEPOINT");
    Ok(())
  }

  pub(in crate::sql) async fn exec_release(&mut self, text: &str) -> PgResult<()> {
    let name = parsed_savepoint_name(text)?;
    let name = name.as_str();
    let Some(txn_rc) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("RELEASE SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .release_savepoint(name)
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().release(name);
    self.txn.hnsw_pending.borrow_mut().release(name);
    self.txn.fk_ref_cache.borrow_mut().release(name);
    self
      .txn
      .notify_buf
      .release_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    // PostgreSQL releases the target savepoint and every savepoint established
    // after it, so truncate the stacks instead of removing one entry.
    if let Some(pos) = self
      .guc
      .savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.guc.savepoint_li.truncate(pos);
    }
    if let Some(pos) = self
      .txn
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name)
    {
      self.txn.plugin_savepoint_li.truncate(pos);
    }
    if let Some(pos) = self
      .txn
      .routine_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.txn.routine_savepoint_li.truncate(pos);
    }
    if let Some(pos) = self
      .txn
      .index_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.txn.index_savepoint_li.truncate(pos);
    }
    self.txn.after_trigger.borrow_mut().release_savepoint(name);
    self.output.out_tag = String::from("RELEASE");
    Ok(())
  }

  pub(in crate::sql) async fn exec_rollback_to(&mut self, text: &str) -> PgResult<()> {
    let name = parsed_savepoint_name(text)?;
    let name = name.as_str();
    let Some(txn_rc) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("ROLLBACK TO SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .rollback_to_savepoint(name)
      .await
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().rollback_to(name);
    self.txn.hnsw_pending.borrow_mut().rollback_to(name);
    self.txn.fk_ref_cache.borrow_mut().rollback_to(name);
    self
      .txn
      .notify_buf
      .rollback_to_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self.rollback_local_guc_to(name);
    if let Some(pos) = self
      .txn
      .routine_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      let (_, pending_mark) = self.txn.routine_savepoint_li[pos];
      self.txn.pending_routine_li.truncate(pending_mark);
      self.txn.routine_savepoint_li.truncate(pos + 1);
    }
    if let Some(pos) = self
      .txn
      .index_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      let (_, undo_mark) = self.txn.index_savepoint_li[pos];
      self.rollback_index_undo_to(undo_mark);
      self.txn.index_savepoint_li.truncate(pos + 1);
    }
    let mark = self
      .txn
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name);
    if let Some(pos) = mark {
      let (_, mark) = self.txn.plugin_savepoint_li[pos];
      self
        .rollback_plugin_to(mark, TimeoutBudget::empty())
        .await?;
      // PostgreSQL discards every savepoint established after the target, so
      // stale child marks must not survive a nested `ROLLBACK TO`.
      self.txn.plugin_savepoint_li.truncate(pos + 1);
    }
    AfterTriggerState::rollback_to(&self.txn.after_trigger, name)
      .await
      .map_err(|err| Box::new(err.to_diag()))?;
    self.txn.state = TransactionStatus::InTransaction;
    self.output.out_tag = String::from("ROLLBACK");
    Ok(())
  }

  /// Parses and applies `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }`.
  pub(in crate::sql) async fn exec_set_constraints(
    &mut self,
    sql: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if self.txn.state != TransactionStatus::InTransaction {
      parse_set_constraints_sql(sql).map_err(|(code, msg)| pg_error(code, msg))?;
      self.output.out_tag = String::from("SET CONSTRAINTS");
      return Ok(());
    }
    let txn_rc = match self.txn.shared.as_ref() {
      Some(rc) => Rc::clone(rc),
      None => {
        let txn = self
          .begin_txn_with(budget, self.default_isolation_level())
          .await?;
        let rc = Rc::new(Mutex::new(txn));
        self.txn.shared = Some(Rc::clone(&rc));
        rc
      }
    };
    let mut host = self
      .build_routine_host(
        txn_rc,
        self.identity.auth.clone(),
        self.identity.bypass_rls,
        budget,
        abort,
      )
      .await?;
    let after_trigger = Rc::clone(&self.txn.after_trigger);
    let applied = self
      .engine
      .tier2
      .apply_set_constraints(
        &self.engine,
        SetConstraintsReq {
          org_id: OrgId::new(self.identity.auth.tenant_id.get()),
          db_id: DatabaseId::new(self.identity.auth.db_id.get()),
          after_trigger: &after_trigger,
          host: &mut host,
          sql,
          budget,
          abort,
        },
      )
      .await
      .map_err(|err| Box::new(err.to_diag()));
    let effects = self.finish_host_effects(&host, budget, abort, true).await;
    applied?;
    effects?;
    self.output.out_tag = String::from("SET CONSTRAINTS");
    Ok(())
  }

  /// Fires any pending deferred constraint triggers before transaction commit.
  pub(in crate::sql) async fn flush_deferred_triggers(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if !self.txn.after_trigger.borrow().has_pending_deferred() {
      return Ok(());
    }
    pinned(|| self.flush_deferred_triggers_slow(budget, abort)).await
  }

  #[cold]
  async fn flush_deferred_triggers_slow(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) else {
      AfterTriggerState::clear_all(&self.txn.after_trigger).await;
      return Ok(());
    };
    let mut host = self
      .build_routine_host(
        txn_rc,
        self.identity.auth.clone(),
        self.identity.bypass_rls,
        budget,
        abort,
      )
      .await?;
    let after_trigger = Rc::clone(&self.txn.after_trigger);
    let fired = self
      .engine
      .tier2
      .fire_deferred_triggers(
        &self.engine,
        DeferredFireReq {
          after_trigger: &after_trigger,
          filter_key_li: None,
          host: &mut host,
          budget,
          abort,
        },
      )
      .await
      .map_err(|err| Box::new(err.to_diag()));
    let effects = self
      .finish_host_effects(
        &host,
        budget,
        abort,
        self.txn.state == TransactionStatus::InTransaction,
      )
      .await;
    fired?;
    effects?;
    Ok(())
  }

  pub(in crate::sql) async fn exec_commit(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    self.txn.start = None;
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    // Non-holdable cursors and portals close when their transaction ends.
    self.plan.cursor.clear();
    self.clear_ended_txn_portals();
    if self.txn.state == TransactionStatus::FailedTransaction {
      if let Some(txn_rc) = self.txn.shared.take()
        && let Err(err) = txn_rc.lock().await.rollback().await
      {
        log::warn!("transaction rollback failed: {err}");
      }
      if let Some(rel_txn) = self.txn.static_rel_txn.lock().await.take() {
        let _ = rel_txn.rollback().await;
      }
      // Transaction-level advisory locks are released only after the rollback
      // completed, so a waiter never observes the lock before the abort.
      self.engine.release_active_txn(pid);
      if self.engine.cluster.advisory.held_cnt() > 0 {
        pinned(|| self.release_xact_advisory()).await;
      }
      self.gin_discard();
      self.clear_pending_routine();
      self.rollback_index_undo();
      self.txn.notify_buf.rollback();
      pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
      self.restore_local_guc();
      if let Err(rollback_err) = pinned(|| self.rollback_plugin_txn(budget)).await {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
      self.txn.read_only = false;
      self.txn.explicit = false;
      self.txn.state = TransactionStatus::Idle;
      self.output.out_tag = String::from("ROLLBACK");
      return Ok(());
    }
    if self.txn.after_trigger.borrow().has_pending_deferred()
      && let Err(err) = pinned(|| self.flush_deferred_triggers(budget, abort)).await
    {
      if let Some(txn_rc) = self.txn.shared.take()
        && let Err(rollback_err) = txn_rc.lock().await.rollback().await
      {
        log::warn!("transaction rollback failed: {rollback_err}");
      }
      if let Some(rel_txn) = self.txn.static_rel_txn.lock().await.take() {
        let _ = rel_txn.rollback().await;
      }
      self.engine.release_active_txn(pid);
      if self.engine.cluster.advisory.held_cnt() > 0 {
        pinned(|| self.release_xact_advisory()).await;
      }
      self.gin_discard();
      self.clear_pending_routine();
      self.rollback_index_undo();
      self.txn.notify_buf.rollback();
      pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
      self.restore_local_guc();
      if let Err(rollback_err) = pinned(|| self.rollback_plugin_txn(budget)).await {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
      self.txn.read_only = false;
      self.txn.explicit = false;
      self.txn.state = TransactionStatus::Idle;
      return Err(err);
    }
    pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
    let mut routine_err = None;
    if let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) {
      if let Err(err) = pinned(|| self.commit_txn_durable(txn_rc, budget)).await {
        // Detach only after the failed commit settled; a cancelled commit
        // keeps the handle so the session Drop can still roll it back.
        self.txn.shared = None;
        if let Some(rel_txn) = self.txn.static_rel_txn.lock().await.take() {
          let _ = rel_txn.rollback().await;
        }
        self.engine.release_active_txn(pid);
        if self.engine.cluster.advisory.held_cnt() > 0 {
          pinned(|| self.release_xact_advisory()).await;
        }
        self.gin_discard();
        self.clear_pending_routine();
        self.rollback_index_undo();
        self.txn.notify_buf.rollback();
        self.restore_local_guc();
        if let Err(rollback_err) = pinned(|| self.rollback_plugin_txn(budget)).await {
          log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
        }
        self.txn.read_only = false;
        self.txn.explicit = false;
        self.txn.state = TransactionStatus::Idle;
        return Err(err);
      }
      self.txn.shared = None;
      let had_index_ddl = !self.txn.index_undo_li.borrow().is_empty();
      self.clear_index_undo();
      if had_index_ddl {
        self.engine.bump_catalog_epoch(
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          None,
        );
        self.plan.cached_catalog = None;
      }
      // The storage commit is durable: a routine registration failure must
      // not roll back the transaction nor discard committed session state.
      if !self.txn.pending_routine_li.is_empty() {
        routine_err = pinned(|| self.flush_pending_routine_li(budget)).await.err();
      }
    }
    if let Some(rel_txn) = self.txn.static_rel_txn.lock().await.take() {
      rel_txn
        .commit()
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    // The commit is durable before the transaction-level locks disappear, so
    // a waiter that acquires them observes this transaction's writes.
    self.engine.release_active_txn(pid);
    if self.engine.cluster.advisory.held_cnt() > 0 {
      pinned(|| self.release_xact_advisory()).await;
    }
    self.commit_plugin_txn();
    self.restore_local_guc();
    self.txn.read_only = false;
    self.txn.explicit = false;
    let committed = self.txn.notify_buf.commit();
    self.engine.tier2.deliver_from(
      u32::try_from(self.backend_pid()).unwrap_or(0),
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      &committed,
    );
    self.txn.state = TransactionStatus::Idle;
    self.output.out_tag = String::from("COMMIT");
    match routine_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  pub(in crate::sql) async fn exec_rollback(&mut self) -> PgResult<()> {
    self.txn.start = None;
    // Non-holdable cursors and portals close when their transaction ends.
    self.plan.cursor.clear();
    self.clear_ended_txn_portals();
    let rollback_err = if let Some(txn_rc) = self.txn.shared.take() {
      txn_rc.lock().await.rollback().await.err()
    } else {
      None
    };
    if let Some(rel_txn) = self.txn.static_rel_txn.lock().await.take() {
      let _ = rel_txn.rollback().await;
    }
    self
      .engine
      .release_active_txn(u32::try_from(self.advisory_session()).unwrap_or(0));
    // Release only after the rollback settled, so an aborted transaction never
    // drops its locks before its writes are discarded.
    self.release_xact_advisory().await;
    // A failed rollback must not leave staged mutations or session state for
    // the next statement, so reset everything before reporting the error.
    self.gin_discard();
    self.clear_pending_routine();
    self.rollback_index_undo();
    self.txn.notify_buf.rollback();
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    self.restore_local_guc();
    let plugin_err = self.rollback_plugin_txn(TimeoutBudget::empty()).await.err();
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.txn.state = TransactionStatus::Idle;
    self.output.out_tag = String::from("ROLLBACK");
    if let Some(err) = &rollback_err {
      log::warn!("transaction rollback failed: {err}");
    }
    if let Some(err) = plugin_err {
      return Err(err);
    }
    rollback_err.map_or(Ok(()), |err| Err(store_diag(err)))
  }

  /// Drops every portal of the ending transaction.
  ///
  /// The portal that is currently running `COMMIT`/`ROLLBACK` over the
  /// extended protocol must survive until its output is encoded, so it is the
  /// one entry retained.
  fn clear_ended_txn_portals(&mut self) {
    // Only the portal currently driving this statement survives: the
    // txn-control portal that ran `COMMIT`/`ROLLBACK` still needs its output
    // encoded. Every other portal closes with the transaction, so an earlier
    // unclosed portal can never evict the executing one.
    let active = self.plan.active_portal.borrow().clone();
    self
      .plan
      .portal
      .retain(|name, _| active.as_deref() == Some(name.as_str()));
  }

  pub(in crate::sql) async fn abort_statement(&mut self) -> PgResult<()> {
    self.plan.active_portal.replace(None);
    // A cancel delivered mid-statement has been consumed; arm a fresh source
    // so a later statement is not immediately cancelled again.
    self.rearm_session_cancel();
    let explicit = self.txn.state == TransactionStatus::InTransaction
      || self.txn.state == TransactionStatus::FailedTransaction;
    if explicit {
      self.txn.after_trigger.borrow_mut().clear_query_stack_sync();
      self.txn.state = TransactionStatus::FailedTransaction;
    } else {
      if let Some(txn_rc) = self.txn.shared.take()
        && let Err(err) = txn_rc.lock().await.rollback().await
      {
        log::warn!("transaction rollback failed: {err}");
      }
      if let Some(rel_txn) = self.txn.static_rel_txn.lock().await.take() {
        let _ = rel_txn.rollback().await;
      }
      // Releasing after the rollback keeps an aborted statement from exposing
      // its transaction-level locks before its writes are gone.
      self.release_xact_advisory().await;
      self.gin_discard();
      self.clear_pending_routine();
      self.rollback_index_undo();
      self.txn.notify_buf.rollback();
      pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
      self.restore_local_guc();
      if let Err(rollback_err) = pinned(|| self.rollback_plugin_txn(TimeoutBudget::empty())).await {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
      self.txn.read_only = false;
      self.txn.explicit = false;
      self.plan.cursor.clear();
      self.txn.start = None;
      self.txn.state = TransactionStatus::Idle;
    }
    Ok(())
  }

  pub(in crate::sql) async fn begin_txn_with(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
  ) -> PgResult<SqlTxn<B>> {
    self.begin_txn_with_snapshot(budget, isolation, None).await
  }

  pub(in crate::sql) async fn begin_txn_with_snapshot(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
    snapshot_ts: Option<u64>,
  ) -> PgResult<SqlTxn<B>> {
    let mut cfg = SqlTxnCfg::new()
      .with_budget(budget)
      .with_lock_wait_ms(self.effective_timeout().lock_ms)
      .with_isolation(isolation)
      .with_rc_check_ts(self.engine.runtime.enable_rc_check_ts)
      .with_owner(Some(self.identity.login_auth.principal_id.get()));
    if let Some(ts) = snapshot_ts {
      cfg = cfg.with_snapshot_ts(ts);
    }
    let mut txn = SqlTxn::begin(self.engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    self.engine.attach_schema_validator(&mut txn);
    self.engine.attach_txid_allocator(
      &mut txn,
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
    );
    if isolation.is_serializable() {
      pinned(|| self.engine.attach_ssi_snapshot_proof(&mut txn, budget))
        .await
        .map_err(store_diag)?;
    }
    Ok(txn)
  }
}

/// Extracts a savepoint name from a parsed `SAVEPOINT` / `RELEASE` / `ROLLBACK TO` statement.
fn parsed_savepoint_name(text: &str) -> PgResult<String> {
  let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
  let Some(&stmt_id) = parsed.stmt_li.first() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  let Stmt::Transaction(txn) = parsed.stmt(stmt_id) else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  let Some(list) = txn.savepoint else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  let Some(&first) = parsed.arena.list_slice(list).first() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  match parsed.arena.node(first) {
    Node::Ident(ident) if !ident.as_str().is_empty() => Ok(ident.as_str().to_owned()),
    _ => Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing")),
  }
}
