//! Nested PL/pgSQL and live SQL-routine invocation for [`EmbedRoutineHost`].

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{DatabaseId, OidMap, OwnedDatum, RoleId, SqlType};
use anydb_pg_binder::bind_sql;
use anydb_pg_parser::{Stmt as PgStmt, parse as parse_pg};
use anydb_pg_plpgsql::{CallCfg, Error as PlError, Result as PlResult};
use anydb_plan::RoleContext;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_trigger::DEFAULT_MAX_STACK_DEPTH;

use super::{
  EmbedRoutineHost, EmbedRowEval, RowEvalHost, SqlOutcome,
  util::{ColumnDesc, bind_context, pl_diag},
};
use crate::{
  engine::OrgId,
  sql::{
    ParsedRoutineArg, parse_routine_call_ast_raw,
    util::{effective_search_path, split_sql_stmt_li},
    value_type,
  },
  tier2::{Tier2Error, check_execute, definer_identity},
};

/// Restores the active PL/pgSQL call depth when a nested frame exits or drops.
pub(super) struct PlDepthGuard {
  depth: Rc<Cell<usize>>,
  prev: usize,
}

impl Drop for PlDepthGuard {
  fn drop(&mut self) {
    self.depth.set(self.prev);
  }
}

impl<B: KvStore + Clone + 'static> EmbedRoutineHost<B> {
  /// Builds an isolated child routine host sharing transaction and session
  /// state while scoping identity, role context, and prepared plans to the callee.
  pub(super) fn child_for_call(&self, identity: Option<(SessionIdentity, bool)>) -> Self {
    let (auth, bypass_rls) = match identity {
      Some((auth, bypass)) => (auth, bypass),
      None => (self.auth.borrow().clone(), self.bypass_rls.get()),
    };
    let guc_map = self.guc.borrow().clone();
    let bind_ctx = bind_context(&auth, &guc_map);
    let role_ctx = RoleContext {
      role_id: RoleId::new(auth.principal_id.get()),
      is_superuser: auth.is_superuser,
      bypass_rls,
      cap_mask: if auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    };
    let base_catalog = Rc::clone(&self.base_catalog.borrow());
    let catalog = Rc::clone(&self.catalog.borrow());
    let listening_channel_li = self.listening_channel_li.borrow().clone();
    let row_eval = EmbedRowEval::new(RowEvalHost {
      engine: Rc::clone(&self.engine),
      auth: auth.clone(),
      bypass_rls,
      catalog: Rc::clone(&catalog),
      sequence: Rc::clone(&self.sequence),
      guc: guc_map,
      guc_update_li: Some(Rc::clone(&self.guc_update_li)),
      listening_channel_li,
      backend_pid: self.backend_pid,
      now_micro: self.stmt_now_micro,
      budget: self.budget,
      abort: Some(self.abort.clone()),
    });
    Self {
      engine: Rc::clone(&self.engine),
      auth: Rc::new(RefCell::new(auth)),
      login_role_name: Rc::clone(&self.login_role_name),
      bypass_rls: Rc::new(Cell::new(bypass_rls)),
      base_catalog: Rc::new(RefCell::new(base_catalog)),
      catalog: Rc::new(RefCell::new(catalog)),
      bind_ctx: Rc::new(RefCell::new(bind_ctx)),
      role_ctx: Rc::new(Cell::new(role_ctx)),
      txn: Rc::clone(&self.txn),
      gin_pending: Rc::clone(&self.gin_pending),
      hnsw_pending: Rc::clone(&self.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.fk_ref_cache),
      explicit_txn: self.explicit_txn,
      sequence: Rc::clone(&self.sequence),
      guc: Rc::clone(&self.guc),
      guc_update_li: Rc::clone(&self.guc_update_li),
      effect: Rc::clone(&self.effect),
      listening_channel_li: Rc::clone(&self.listening_channel_li),
      backend_pid: self.backend_pid,
      tier2_id: self.tier2_id,
      stmt_now_micro: self.stmt_now_micro,
      budget: self.budget,
      abort: self.abort.clone(),
      lock_timeout_ms: self.lock_timeout_ms,
      isolation: self.isolation,
      txn_start_ts: self.txn_start_ts,
      overlay_empty: self.overlay_empty,
      notice_li: Rc::clone(&self.notice_li),
      savepoint_li: Rc::clone(&self.savepoint_li),
      next_sp_id: Rc::clone(&self.next_sp_id),
      txn_ended: Rc::clone(&self.txn_ended),
      ddl_changed: Rc::clone(&self.ddl_changed),
      transition_map: Rc::clone(&self.transition_map),
      transition_table_map: Rc::clone(&self.transition_table_map),
      next_transition_id: Rc::clone(&self.next_transition_id),
      after_trigger: Rc::clone(&self.after_trigger),
      plugin_txn: Rc::clone(&self.plugin_txn),
      index_overlay: Rc::clone(&self.index_overlay),
      plan_cache: Rc::new(RefCell::new(None)),
      next_plan_id: Rc::clone(&self.next_plan_id),
      row_eval: Rc::new(RefCell::new(row_eval)),
      trampoline: self.trampoline.clone(),
      call_depth: Rc::clone(&self.call_depth),
    }
  }

  /// Acquires one nested call-depth slot, restoring it when dropped.
  fn enter_call_depth(&self) -> PlResult<PlDepthGuard> {
    let prev = self.call_depth.get();
    let next = prev.saturating_add(1);
    if next > DEFAULT_MAX_STACK_DEPTH as usize {
      return Err(PlError::raise("54001", "stack depth limit exceeded"));
    }
    self.call_depth.set(next);
    Ok(PlDepthGuard {
      depth: Rc::clone(&self.call_depth),
      prev,
    })
  }

  /// Checks whether `sql` syntactically targets a known PL/pgSQL or SQL routine candidate.
  pub(in crate::pl_host) fn is_nested_routine_candidate(&self, sql: &str) -> bool {
    let Some((name, _, arg_spec_li)) = parse_routine_call_ast_raw(sql, false) else {
      return false;
    };
    let (org_id, db_id, principal_name) = {
      let auth = self.auth.borrow();
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        auth.principal_name.as_ref().to_owned(),
      )
    };
    let search_path: Vec<String> = {
      let guc_map = self.guc.borrow();
      effective_search_path(Some(&*guc_map))
        .into_iter()
        .map(|entry| {
          if entry == "$user" {
            principal_name.clone()
          } else {
            entry
          }
        })
        .collect()
    };
    !self
      .engine
      .tier2
      .pl_call_candidate_li(org_id, db_id, &name, &search_path, arg_spec_li.len())
      .is_empty()
      || !self
        .engine
        .tier2
        .sql_call_candidate_li(org_id, db_id, &name, &search_path, arg_spec_li.len())
        .is_empty()
  }

  /// Evaluates one nested routine argument expression under the caller host.
  async fn eval_nested_arg_expr(
    &mut self,
    expr_sql: &str,
    param_li: &[OwnedDatum],
  ) -> PlResult<OwnedDatum> {
    let sql = format!("SELECT {expr_sql}");
    let outcome = Box::pin(self.execute_sql(&sql, param_li)).await?;
    Ok(outcome.first_datum())
  }

  /// Dispatches a nested PL/pgSQL or live multi-statement SQL routine call.
  ///
  /// Returns `Ok(None)` when `sql` is not a direct routine call or when a
  /// single-statement `LANGUAGE sql` overload binds cleanly through `bind_sql`.
  pub(super) async fn try_execute_nested_routine(
    &mut self,
    sql: &str,
    param_li: &[OwnedDatum],
  ) -> PlResult<Option<SqlOutcome>> {
    let Some((name, col_label, arg_spec_li)) = parse_routine_call_ast_raw(sql, false) else {
      return Ok(None);
    };
    let is_call = matches!(
      parse_pg(sql),
      Ok(parsed) if parsed
        .stmt_li
        .first()
        .is_some_and(|&id| matches!(parsed.stmt(id), PgStmt::Call(_)))
    );
    let (org_id, db_id, caller_auth, caller_bypass) = {
      let auth = self.auth.borrow();
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        auth.clone(),
        self.bypass_rls.get(),
      )
    };
    let search_path: Vec<String> = {
      let guc_map = self.guc.borrow();
      effective_search_path(Some(&*guc_map))
        .into_iter()
        .map(|entry| {
          if entry == "$user" {
            caller_auth.principal_name.as_ref().to_owned()
          } else {
            entry
          }
        })
        .collect()
    };

    let pl_cand_li =
      self
        .engine
        .tier2
        .pl_call_candidate_li(org_id, db_id, &name, &search_path, arg_spec_li.len());
    let sql_cand_li = self.engine.tier2.sql_call_candidate_li(
      org_id,
      db_id,
      &name,
      &search_path,
      arg_spec_li.len(),
    );
    if pl_cand_li.is_empty() && sql_cand_li.is_empty() {
      if search_path.is_empty()
        && !name.contains('.')
        && (self.engine.tier2.has_sql_function(org_id, db_id, &name)
          || self.engine.tier2.pl_name_exists(org_id, db_id, &name))
      {
        let kind = if is_call { "procedure" } else { "function" };
        return Err(PlError::raise(
          "42883",
          format!("{kind} \"{name}\" does not exist"),
        ));
      }
      return Ok(None);
    }

    let mut arg_val_li = Vec::with_capacity(arg_spec_li.len());
    for arg in arg_spec_li {
      let val = match arg {
        ParsedRoutineArg::Param(slot, raw) => match param_li.get(slot).cloned() {
          Some(val) => val,
          None => self.eval_nested_arg_expr(raw, param_li).await?,
        },
        ParsedRoutineArg::Literal(val) => val,
        ParsedRoutineArg::Expr(raw) => self.eval_nested_arg_expr(raw, param_li).await?,
      };
      arg_val_li.push(val);
    }

    let pl_match =
      self
        .engine
        .tier2
        .resolve_pl_call(org_id, db_id, &name, &search_path, &arg_val_li);
    let sql_match =
      self
        .engine
        .tier2
        .resolve_sql_call(org_id, db_id, &name, &search_path, &arg_val_li);

    if let Some((sig_key, compiled)) = pl_match {
      let _depth_guard = self.enter_call_depth()?;
      check_execute(&self.engine, &caller_auth, &sig_key.sig_text()).map_err(pl_diag)?;
      let (def_auth, def_bypass) = if compiled.security_definer {
        definer_identity(
          &self.engine,
          &caller_auth,
          &sig_key.sig_text(),
          self.stmt_now_micro,
          self.budget,
        )
        .await
        .map_err(pl_diag)?
      } else {
        (caller_auth, caller_bypass)
      };
      let mut child = self.child_for_call(Some((def_auth, def_bypass)));
      let call_res = loop {
        match self
          .engine
          .tier2
          .invoke_compiled_with_host(&compiled, &arg_val_li, &mut child, CallCfg::nested())
          .await
        {
          Ok(res) => break res,
          Err(Tier2Error::SequenceRefill) => child.refill_sequence_pending().await?,
          Err(Tier2Error::Sql { sqlstate, message }) => {
            return Err(PlError::raise(sqlstate, message));
          }
          Err(Tier2Error::Message(message)) => return Err(PlError::raise("XX000", message)),
        }
      };
      if is_call {
        return Ok(Some(SqlOutcome::tagged("CALL")));
      }
      if !call_res.row_li.is_empty() {
        let column_li = call_res
          .col_li
          .iter()
          .enumerate()
          .map(|(idx, col)| {
            let ty = call_res
              .row_li
              .first()
              .and_then(|row| row.get(idx))
              .map(value_type)
              .unwrap_or(SqlType::Text);
            ColumnDesc {
              name: col.clone(),
              type_oid: OidMap::oid(ty).get(),
            }
          })
          .collect();
        return Ok(Some(SqlOutcome {
          tag: format!("SELECT {}", call_res.row_li.len()),
          column_li,
          row_li: call_res.row_li,
        }));
      }
      let scalar = call_res.scalar.unwrap_or(OwnedDatum::Null);
      let ty = value_type(&scalar);
      return Ok(Some(SqlOutcome {
        tag: String::from("SELECT 1"),
        column_li: vec![ColumnDesc {
          name: col_label,
          type_oid: OidMap::oid(ty).get(),
        }],
        row_li: vec![vec![scalar]],
      }));
    }

    if !is_call && let Some(routine) = sql_match {
      let body_stmt_li: Vec<&str> = split_sql_stmt_li(&routine.exec_body)
        .into_iter()
        .map(str::trim)
        .filter(|stmt| !stmt.is_empty())
        .collect();
      let single_pure_bind = body_stmt_li.len() == 1 && {
        let catalog = Rc::clone(&self.catalog.borrow());
        let bind_ctx = self.bind_ctx.borrow().clone();
        let role_ctx = self.role_ctx.get();
        bind_sql(catalog.as_ref(), bind_ctx, role_ctx, body_stmt_li[0]).is_ok()
      };
      if single_pure_bind {
        return Ok(None);
      }
      let _depth_guard = self.enter_call_depth()?;
      check_execute(&self.engine, &caller_auth, &routine.sig_text()).map_err(pl_diag)?;
      let (def_auth, def_bypass) = if routine.security_definer {
        definer_identity(
          &self.engine,
          &caller_auth,
          &routine.sig_text(),
          self.stmt_now_micro,
          self.budget,
        )
        .await
        .map_err(pl_diag)?
      } else {
        (caller_auth, caller_bypass)
      };
      let mut child = self.child_for_call(Some((def_auth, def_bypass)));
      let stmt_owned_li: Vec<String> = body_stmt_li.into_iter().map(str::to_owned).collect();
      let trampoline = self.trampoline.clone();
      let outcome = trampoline
        .run_boxed(Box::pin(async move {
          let mut last = SqlOutcome::tagged("SELECT 0");
          for stmt_sql in &stmt_owned_li {
            last = child.execute_sql(stmt_sql, &arg_val_li).await?;
          }
          Ok::<SqlOutcome, PlError>(last)
        }))
        .await?;
      return Ok(Some(outcome));
    }

    if is_call {
      return Err(PlError::raise(
        "42883",
        format!("procedure \"{name}\" does not exist"),
      ));
    }
    Ok(None)
  }
}
