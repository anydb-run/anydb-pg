//! Simple-statement dispatch and maintenance command handling.

use anydb_base::DatabaseId;
use anydb_pg_parser::{DiscardKind, TransactionKind};

use super::{
  lock_table::lock_savepoint_name, prelude::*, text::transaction_mode_read_only,
  tier2::Tier2ExecReq, *,
};
use crate::engine::{OrgId, temp_schema_name};

mod ctas;
mod locked;
mod prepare;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Releases the autocommit statement's durable table locks on every exit
  /// path, preserving the statement outcome when release also fails.
  async fn finish_statement_locks(
    &mut self,
    budget: TimeoutBudget,
    outcome: PgResult<()>,
  ) -> PgResult<()> {
    if self.txn.state == TransactionStatus::Idle {
      if outcome.is_err() && self.txn.shared.is_some() {
        let txn_rc = self.txn.shared.take();
        if let Some(txn_rc) = txn_rc {
          let _ = pinned(|| async { txn_rc.lock().await.rollback().await }).await;
        }
      }
      let release_budget = if outcome.is_ok() {
        budget
      } else {
        TimeoutBudget::empty()
      };
      let release = pinned(|| self.release_table_locks_durable(release_budget)).await;
      if outcome.is_ok() {
        release?;
      }
    }
    outcome
  }

  /// Executes one simple statement against the embedded engine.
  pub(super) async fn dispatch(&mut self, req: DispatchReq<'_>) -> PgResult<()> {
    pinned(move || async move {
      let DispatchReq {
        sql,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      } = req;
      let stripped = strip_comment(sql);
      let text = stripped.trim().trim_end_matches(';').trim();
      // `now()` is fixed for the whole statement, including every row a DML
      // statement evaluates.
      self.env.stmt_now_micro = now_us();
      // Discard a `COPY TO STDOUT` cursor the client abandoned before running
      // this statement; its scan and autocommit transaction must end first.
      pinned(|| self.reap_copy_out(budget)).await;
      self.reset_output();
      pinned(|| self.flush_table_lock_releases(budget)).await?;
      if self.txn.state == TransactionStatus::Idle {
        pinned(|| self.release_table_locks_durable(budget)).await?;
      }
      self.sync_plugin_scope();
      if text.is_empty() {
        return Ok(());
      }
      // Every statement resolves names against its own database, so a cold
      // session lazily loads exactly that scope before dispatch continues.
      pinned(|| {
        self.engine.ensure_db_loaded(
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          budget,
        )
      })
      .await
      .map_err(store_diag)?;
      let parsed_ast = parse(text).ok();
      let stmt_entry = parsed_ast
        .as_ref()
        .and_then(|parsed| parsed.stmt_li.first().copied().map(|id| (parsed, id)));
      if let Some((parsed, stmt_id)) = stmt_entry
        && let Stmt::Transaction(txn_stmt) = parsed.stmt(stmt_id)
      {
        match txn_stmt.kind {
          TransactionKind::Commit | TransactionKind::CommitPrepared => {
            // Stage every held table-lock holder as a prewrite assertion in
            // the committing transaction so lease loss and commit are atomic.
            let res = if self.txn.state == TransactionStatus::FailedTransaction {
              pinned(|| self.exec_commit(budget, abort)).await
            } else {
              match pinned(|| self.guard_statement_table_locks(budget)).await {
                Ok(()) => pinned(|| self.exec_commit(budget, abort)).await,
                Err(diag) => {
                  let _ = pinned(|| self.exec_rollback()).await;
                  Err(diag)
                }
              }
            };
            let release = pinned(|| self.release_table_locks_durable(budget)).await;
            if res.is_ok() {
              release?;
            }
            return res;
          }
          TransactionKind::RollbackTo => {
            let res = pinned(|| self.exec_rollback_to(text)).await;
            if res.is_ok()
              && let Some(name) = lock_savepoint_name(&parsed.arena, txn_stmt)
            {
              pinned(|| self.table_lock_rollback_to(&name, budget)).await?;
            }
            return res;
          }
          TransactionKind::Rollback | TransactionKind::RollbackPrepared => {
            let res = pinned(|| self.exec_rollback()).await;
            let release = pinned(|| self.release_table_locks_durable(budget)).await;
            if res.is_ok() {
              release?;
            }
            return res;
          }
          _ => {}
        }
      }

      if self.txn.state == TransactionStatus::FailedTransaction {
        return Err(failed_txn_diag());
      }

      if let Some((parsed, stmt_id)) = stmt_entry {
        if let Err(diag) = self.check_read_only_ast(parsed, stmt_id) {
          if self.txn.state == TransactionStatus::InTransaction {
            let _ = pinned(|| self.abort_statement()).await;
          }
          return Err(diag);
        }

        match parsed.stmt(stmt_id) {
          #[cfg(feature = "cron")]
          Stmt::Select(_) => {
            if pinned(|| self.try_exec_cron_select(parsed, stmt_id, budget)).await? {
              return Ok(());
            }
          }
          Stmt::SetConstraints(_) => {
            let res = pinned(|| self.exec_set_constraints(text, budget, abort)).await;
            if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
              let _ = pinned(|| self.abort_statement()).await;
            }
            return res;
          }
          Stmt::Set(_) => return pinned(|| self.exec_set(text, budget)).await,
          Stmt::Reset(_) => return self.exec_reset(text),
          Stmt::Show(_) => {
            let value = if self.txn.force_read_only
              || self.txn.read_only
              || (self.txn.state == TransactionStatus::Idle && self.default_transaction_read_only())
            {
              "on"
            } else {
              "off"
            };
            let previous = self
              .guc
              .map
              .insert(String::from("transaction_read_only"), String::from(value));
            let res = self.exec_show(text);
            match previous {
              Some(value) => {
                self
                  .guc
                  .map
                  .insert(String::from("transaction_read_only"), value);
              }
              None => {
                self.guc.map.remove("transaction_read_only");
              }
            }
            return res;
          }
          Stmt::Prepare(_) => {
            let res = pinned(|| self.exec_sql_prepare(text, parsed, stmt_id, budget)).await;
            if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
              let _ = pinned(|| self.abort_statement()).await;
            }
            return res;
          }
          Stmt::Execute(_) => {
            let res = pinned(|| self.exec_sql_execute(text, parsed, stmt_id, budget, abort)).await;
            if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
              let _ = pinned(|| self.abort_statement()).await;
            }
            return res;
          }
          Stmt::Deallocate(_) => {
            let res = pinned(|| self.exec_sql_deallocate(parsed, stmt_id)).await;
            if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
              let _ = pinned(|| self.abort_statement()).await;
            }
            return res;
          }
          Stmt::Lock(_) => {
            let res = pinned(|| self.exec_lock_table(parsed, stmt_id, budget)).await;
            if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
              let _ = pinned(|| self.abort_statement()).await;
            }
            return res;
          }
          Stmt::Discard(discard) => {
            if parsed.stmt_li.len() != 1 {
              return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid DISCARD statement"));
            }
            let kind = discard.kind;
            let tag = match kind {
              DiscardKind::Plan => {
                self.engine.invalidate_db_plan_cache(
                  OrgId::new(self.identity.auth.tenant_id.get()),
                  DatabaseId::new(self.identity.auth.db_id.get()),
                );
                for slot in self.plan.prepared.values_mut() {
                  slot.cached_plan = None;
                }
                "DISCARD PLANS"
              }
              DiscardKind::Sequence => {
                self.sequence.borrow_mut().clear_all();
                "DISCARD SEQUENCES"
              }
              DiscardKind::Temporary => {
                pinned(|| self.discard_temp_tables(budget)).await?;
                "DISCARD TEMP"
              }
              DiscardKind::All => {
                if self.txn.explicit || self.txn.state == TransactionStatus::FailedTransaction {
                  return Err(pg_error(
                    "25001",
                    "DISCARD ALL cannot run inside a transaction block",
                  ));
                }
                // A pooled connection must not inherit any state from its previous
                // owner: prepared statements, portals, cursors, GUCs, local GUC
                // undo, effective role, temp tables, sequence state, advisory
                // locks and LISTEN registrations.
                self.engine.invalidate_db_plan_cache(
                  OrgId::new(self.identity.auth.tenant_id.get()),
                  DatabaseId::new(self.identity.auth.db_id.get()),
                );
                self.plan.cached_catalog = None;
                self.plan.has_temp_table = false;
                self.plan.prepared.clear();
                self.plan.portal.clear();
                self.plan.cursor.clear();
                *self.plan.active_portal.borrow_mut() = None;
                self.sequence.borrow_mut().clear_all();
                pinned(|| self.discard_temp_tables(budget)).await?;
                self.identity.auth = self.identity.login_auth.clone();
                self.identity.bypass_rls = self.identity.login_bypass_rls;
                let session_authorization = self.guc.map.get("session_authorization").cloned();
                self.guc.map.clear();
                if let Some(value) = session_authorization {
                  self
                    .guc
                    .map
                    .insert(String::from("session_authorization"), value);
                }
                let temp = temp_schema_name(u32::try_from(self.backend_pid()).unwrap_or(0));
                self.guc.map.insert(
                  String::from("search_path"),
                  format!("{temp}, \"$user\", public"),
                );
                self.env.session_timeout = TimeoutCfg::default();
                self.guc.defer_autoid = self.engine.runtime.on_conflict_defer_autoid;
                self.txn.default_isolation = None;
                self.guc.undo_li.clear();
                self.guc.savepoint_li.clear();
                self.txn.pending_routine_li.clear();
                self.txn.routine_savepoint_li.clear();
                self.txn.read_only = self.txn.force_read_only;
                self.txn.explicit = false;
                if self.txn.force_read_only {
                  self.guc.map.insert(
                    String::from("default_transaction_read_only"),
                    String::from("on"),
                  );
                }
                self
                  .engine
                  .tier2
                  .unlisten(
                    self.env.tier2_id,
                    OrgId::new(self.identity.auth.tenant_id.get()),
                    DatabaseId::new(self.identity.auth.db_id.get()),
                    None,
                  )
                  .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
                let _ = pinned(|| {
                  self.engine.cluster.advisory.release_all(
                    self.identity.auth.tenant_id.get(),
                    self.identity.auth.db_id.get(),
                    self.advisory_session(),
                    TimeoutBudget::empty(),
                  )
                })
                .await;
                self.engine.cluster.lock_wake.signal();
                self.txn.notify_buf.rollback();
                pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
                self.reset_output();
                "DISCARD ALL"
              }
            };
            self.output.out_tag = String::from(tag);
            return Ok(());
          }
          Stmt::Analyze(_) => return pinned(|| self.exec_analyze(text, budget, abort)).await,
          Stmt::Vacuum(_) | Stmt::Reindex(_) | Stmt::Cluster(_) | Stmt::Comment(_) => {
            if let Some(tag) = pinned(|| self.exec_maintenance(text, budget, abort)).await? {
              self.output.out_tag = String::from(tag);
              return Ok(());
            }
          }
          Stmt::Transaction(txn_stmt)
            if matches!(
              txn_stmt.kind,
              TransactionKind::Begin | TransactionKind::Start
            ) =>
          {
            let requested_ro = transaction_mode_read_only(&parsed.arena, txn_stmt.mode_li);
            if self.txn.force_read_only && requested_ro == Some(false) {
              return Err(pg_error(
                anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
                "cannot start READ WRITE transaction in a forced read-only session",
              ));
            }
            let starting_txn = self.txn.shared.is_none();
            let res = pinned(|| self.exec_begin(text, budget)).await;
            if res.is_ok() && starting_txn {
              let read_only = self.txn.force_read_only
                || requested_ro.unwrap_or_else(|| self.default_transaction_read_only());
              self.txn.read_only = read_only;
            }
            return res;
          }
          Stmt::Transaction(txn_stmt) if txn_stmt.kind == TransactionKind::Savepoint => {
            let res = pinned(|| self.exec_savepoint(text)).await;
            if res.is_ok()
              && let Some(name) = lock_savepoint_name(&parsed.arena, txn_stmt)
            {
              self.table_lock_savepoint(&name);
            }
            return res;
          }
          Stmt::Transaction(txn_stmt) if txn_stmt.kind == TransactionKind::Release => {
            let res = pinned(|| self.exec_release(text)).await;
            if res.is_ok()
              && let Some(name) = lock_savepoint_name(&parsed.arena, txn_stmt)
            {
              self.table_lock_release_savepoint(&name);
            }
            return res;
          }
          Stmt::Declare(_) => return pinned(|| self.exec_declare(text, budget, abort)).await,
          Stmt::Fetch(fetch) => {
            return pinned(|| self.exec_fetch(text, fetch.move_only, budget, abort)).await;
          }
          Stmt::Close(_) => return self.exec_close(text),
          _ => {}
        }

        if is_tier2_stmt(parsed, stmt_id, text) {
          match pinned(|| {
            self.exec_tier2_parsed(
              parsed,
              stmt_id,
              Tier2ExecReq {
                text,
                budget,
                abort,
                param_li: &param_li,
                result_fmt_li,
              },
            )
          })
          .await
          {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(diag) => {
              let _ = pinned(|| self.abort_statement()).await;
              return Err(diag);
            }
          }
        }

        if let Some(res) = try_exec_repl_pub_query(&self.engine, &self.identity.auth, text) {
          let col_cnt = res.col_ty_li.len();
          self.output.col_name_li = Some(Rc::new(res.col_name_li));
          self.output.col_tymod_li = Some(Rc::new(vec![-1; col_cnt]));
          self.output.col_ty_li = Some(Rc::new(res.col_ty_li));
          self.output.col_fmt_li = res.col_fmt_li;
          self.output.out_row_li = res.row_li;
          self.output.out_tag = res.tag;
          return Ok(());
        }

        if let Err(diag) =
          pinned(|| self.acquire_statement_table_locks(parsed, stmt_id, budget)).await
        {
          if self.txn.state == TransactionStatus::InTransaction {
            let _ = pinned(|| self.abort_statement()).await;
          }
          return self
            .finish_statement_locks(TimeoutBudget::empty(), Err(diag))
            .await;
        }
        if self.txn.state == TransactionStatus::Idle
          && !matches!(parsed.stmt(stmt_id), Stmt::Copy(_))
          && let Err(diag) = pinned(|| self.guard_statement_table_locks(budget)).await
        {
          return self
            .finish_statement_locks(TimeoutBudget::empty(), Err(diag))
            .await;
        }

        let outcome = pinned(|| {
          self.exec_locked_statement(
            Some((parsed, stmt_id)),
            DispatchReq {
              sql: text,
              budget,
              abort,
              max_row,
              param_li,
              result_fmt_li,
            },
          )
        })
        .await;
        return self.finish_statement_locks(budget, outcome).await;
      }

      let outcome = pinned(|| {
        self.exec_locked_statement(
          None,
          DispatchReq {
            sql: text,
            budget,
            abort,
            max_row,
            param_li,
            result_fmt_li,
          },
        )
      })
      .await;
      self.finish_statement_locks(budget, outcome).await
    })
    .await
  }

  /// Drops temporary tables owned by the current session and invalidates the
  /// session's cached catalog snapshot when any were present.
  async fn discard_temp_tables(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    let temp_owner = u32::try_from(self.advisory_session()).unwrap_or(0);
    if temp_owner == 0 {
      return Ok(());
    }
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    let had_temp = self
      .engine
      .catalog
      .dir
      .borrow()
      .table_li(org_id, db_id)
      .any(|(_, table)| table.temp_owner == Some(temp_owner));
    if !had_temp {
      return Ok(());
    }
    drop_session_temp_tables(&self.engine, &self.identity.auth, temp_owner, budget).await?;
    self.plan.cached_catalog = None;
    self.plan.has_temp_table = false;
    self.engine.bump_catalog_epoch(org_id, db_id, None);
    self.engine.prune_plan_cache(org_id, db_id);
    Ok(())
  }
}
