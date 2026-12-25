//! PL/pgSQL routines, `DO` blocks and Tier-2 statements.

use core::mem::take;

use anydb_base::DatabaseId;
use anydb_pg_parser::{Literal, Parsed, StmtId};
use anydb_pg_plpgsql::{CallCfg, FunctionKind};
use anydb_spi_kv::KvStore;

use super::{param::datum_from_text, prelude::*, tier2_lit::*, *};
use crate::{
  engine::{OrgId, RoleId},
  pl_host::{EmbedRoutineHost, HostReq, RoutineTrampoline},
  tier2::{HioSpill, StmtTriggerReq, check_execute, definer_identity, type_pg_oid},
};

mod stmt_trigger;

/// Inputs to execute one Tier-2 PL/pgSQL, `DO` or live SQL-routine statement.
pub(super) struct Tier2ExecReq<'a> {
  pub(super) text: &'a str,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  pub(super) param_li: &'a [OwnedDatum],
  pub(super) result_fmt_li: &'a [FormatCode],
}

/// Inputs to fire a statement trigger phase from an embedded session.
pub(crate) struct SessionStmtTriggerReq<'a> {
  pub(crate) table_id: u64,
  pub(crate) meta: &'a TableMeta,
  pub(crate) event: anydb_trigger::Event,
  pub(crate) timing: anydb_trigger::Timing,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
}

/// Parameter OIDs and output metadata inferred for one `SELECT pl_fn(...)` call.
pub(super) type PlSelectDesc = (Rc<Vec<u32>>, Rc<Vec<String>>, Rc<Vec<SqlType>>);

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  #[inline]
  pub(super) fn scope_ids(&self) -> (OrgId, DatabaseId) {
    (
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
    )
  }

  /// Runs Tier-2 PL/pgSQL, `LISTEN`/`NOTIFY` and function/procedure registration,
  /// parsing `req.text` when no caller-parsed AST is supplied.
  pub(super) async fn exec_tier2(&mut self, req: Tier2ExecReq<'_>) -> PgResult<bool> {
    record_tier2_reparse();
    let parsed_stmt = parse(req.text).ok();
    let stmt_id = parsed_stmt
      .as_ref()
      .and_then(|parsed| parsed.stmt_li.first().copied());
    let Some((parsed_ast, stmt_id)) = parsed_stmt.as_ref().zip(stmt_id) else {
      return Ok(false);
    };
    self.exec_tier2_parsed(parsed_ast, stmt_id, req).await
  }

  /// Runs Tier-2 PL/pgSQL, `LISTEN`/`NOTIFY`, `LANGUAGE sql` live-host calls and
  /// function/procedure registration over the already-parsed AST.
  pub(super) async fn exec_tier2_parsed(
    &mut self,
    parsed_ast: &Parsed<'_>,
    stmt_id: StmtId,
    req: Tier2ExecReq<'_>,
  ) -> PgResult<bool> {
    let Tier2ExecReq {
      text,
      budget,
      abort,
      param_li,
      result_fmt_li,
    } = req;
    let (org_id, db_id) = self.scope_ids();
    pinned(|| self.engine.ensure_db_loaded(org_id, db_id, budget))
      .await
      .map_err(store_diag)?;
    match parsed_ast.stmt(stmt_id) {
      Stmt::Do(_) => {
        match classify_do(text) {
          ClassifiedDo::Session(plan) => {
            pinned(|| self.do_session_run(&plan, budget, abort)).await?
          }
          ClassifiedDo::Pl(preflight_ddl_li) => {
            pinned(|| self.run_pl_with_args(text, None, &preflight_ddl_li, budget, abort)).await?;
          }
        }
        self.reset_output();
        self.output.out_tag = String::from("DO");
        return Ok(true);
      }
      Stmt::Create(create) => {
        if let CreateObject::Function(def) = &create.object
          && function_def_is_plpgsql(&parsed_ast.arena, def, text)
        {
          let replace = def.or_replace;
          let search_li = util::effective_search_path(Some(&self.guc.map));
          let parsed = anydb_pg_plpgsql::parse_function(text).ok();
          let is_fn = parsed.as_ref().map_or(def.return_type.is_some(), |func| {
            func.kind == FunctionKind::Function
          });
          // A qualified target keeps its own schema; only an unqualified name
          // consults `search_path` for the default creation schema.
          let default_schema = match parsed.as_ref().and_then(|func| func.name.split_once('.')) {
            Some((schema, _)) => schema.to_owned(),
            None => ddl::default_routine_schema(&self.engine, &self.identity.auth, &search_li)?,
          };
          let (sig_text, sig) = self
            .engine
            .tier2
            .function_sig_key_in(text, &default_schema)
            .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err))?;
          let routine_schema_id =
            ddl::schema_id_for_name(&self.engine, &self.identity.auth, &sig.schema)?;
          pinned(|| {
            ddl::require_schema_create(
              &self.engine,
              &self.identity.auth,
              routine_schema_id,
              &sig.schema,
              budget,
            )
          })
          .await?;
          // The latest staged definition of this signature carries the creator
          // role captured when it was replaced or created in this transaction.
          let pending_owner = self
            .txn
            .pending_routine_li
            .iter()
            .rev()
            .find(|item| item.sig_text.eq_ignore_ascii_case(&sig_text))
            .map(|item| item.owner_role_id);
          let pending_exists = pending_owner.is_some();
          let local_exists =
            pending_exists || self.engine.tier2.routine_sig_exists(org_id, db_id, &sig);
          // Another node may have persisted this signature in `SYS_META_EXT`
          // without this core observing the invalidation yet.
          let live_row = if local_exists {
            None
          } else {
            pinned(|| {
              live_routine_info(
                &self.engine.catalog.kv,
                org_id,
                db_id,
                routine_schema_id,
                &sig_text,
                budget,
              )
            })
            .await
            .map_err(store_diag)?
          };
          let live_object_id = live_row.map(|(object_id, _)| object_id);
          // The recorded creator survives an `OR REPLACE`, so a maintenance
          // replacement can never take ownership of another role's routine. A
          // definition staged earlier in this transaction has no registry entry
          // yet, so its creator is read from the staged entry instead.
          let existing_owner = if local_exists {
            self
              .engine
              .tier2
              .routine_owner_of(org_id, db_id, &sig_text)
              .or(pending_owner)
          } else {
            live_row.and_then(|(_, owner)| owner)
          };
          if !replace && (local_exists || live_object_id.is_some()) {
            return Err(pg_error(
              "42723",
              format!("function \"{sig_text}\" already exists"),
            ));
          }
          if replace && (local_exists || live_object_id.is_some()) {
            pinned(|| {
              ddl::require_routine_replace_owner(
                &self.engine,
                &self.identity.auth,
                &sig_text,
                existing_owner,
                budget,
              )
            })
            .await?;
          }
          // Appending keeps savepoint truncation exact: rolling back to a mark
          // before an `OR REPLACE` restores the definition staged before it. The
          // creator is captured here, and the registry is only updated once the
          // definition is durable, so a savepoint rollback needs no owner undo.
          let entry = PendingRoutine {
            text: text.to_owned(),
            sig_text,
            schema_name: sig.schema,
            schema_id: routine_schema_id,
            live_object_id,
            owner_role_id: existing_owner
              .unwrap_or(RoleId::new(self.identity.auth.principal_id.get())),
          };
          pinned(|| self.begin_routine_stage(budget)).await?;
          self.txn.pending_routine_li.push(entry);
          self.output.out_tag = String::from(if is_fn {
            "CREATE FUNCTION"
          } else {
            "CREATE PROCEDURE"
          });
          if self.txn.state != TransactionStatus::InTransaction {
            if let Some(txn_rc) = self.txn.shared.take()
              && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
            {
              self.clear_pending_routine();
              let _ = pinned(|| self.abort_statement()).await;
              return Err(err);
            }
            self.release_xact_advisory().await;
            self.txn.start = None;
            self.txn.state = TransactionStatus::Idle;
          }
          return Ok(true);
        }
      }
      Stmt::Call(call) => {
        let name = dotted_ident_name(&parsed_ast.arena, call.function)
          .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing routine name"))?;
        let search_path = self.expanded_search_path();
        // An empty `search_path` selects no schema, so an unqualified procedure
        // can never resolve through a global scan.
        if search_path.is_empty() && !name.contains('.') {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_FUNCTION,
            format!("procedure \"{name}\" does not exist"),
          ));
        }
        if !self
          .engine
          .tier2
          .has_function_in(org_id, db_id, &name, &search_path)
        {
          pinned(|| self.refresh_stale_catalog_if_idle(budget)).await?;
          if !self
            .engine
            .tier2
            .has_function_in(org_id, db_id, &name, &search_path)
          {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_FUNCTION,
              format!("procedure \"{name}\" does not exist"),
            ));
          }
        }
        let parsed_arg_li = extract_routine_arg_li(&parsed_ast.arena, call.arg_li, text);
        let arg_li =
          pinned(|| self.eval_parsed_routine_arg_li(&parsed_arg_li, param_li, budget, abort))
            .await?;
        pinned(|| self.run_pl_with_args(text, Some((&name, arg_li)), &[], budget, abort)).await?;
        self.output.out_tag = String::from("CALL");
        return Ok(true);
      }
      Stmt::Select(_) => {
        if let Some((name, col_label, parsed_arg_li)) =
          extract_routine_call_ast(parsed_ast, stmt_id, text, true)
        {
          let search_path = self.expanded_search_path();
          let arity = parsed_arg_li.len();
          // A name shared by PL/pgSQL and `LANGUAGE sql` overloads must resolve by
          // argument types, not by name, so one language can never shadow the
          // other. Different arities already disambiguate; equal arities are
          // resolved against the evaluated argument values below.
          let pl_cand_li =
            self
              .engine
              .tier2
              .pl_call_candidate_li(org_id, db_id, &name, &search_path, arity);
          let sql_cand_li =
            self
              .engine
              .tier2
              .sql_call_candidate_li(org_id, db_id, &name, &search_path, arity);
          // A stored routine outside an empty `search_path` is not callable; the
          // generic planner must not resolve it by bare name instead.
          if pl_cand_li.is_empty()
            && sql_cand_li.is_empty()
            && search_path.is_empty()
            && !name.contains('.')
            && (self.engine.tier2.has_sql_function(org_id, db_id, &name)
              || self.engine.tier2.pl_name_exists(org_id, db_id, &name))
          {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_FUNCTION,
              format!("function \"{name}\" does not exist"),
            ));
          }
          let mut evaluated_arg_li = None;
          let use_pl = if pl_cand_li.is_empty() {
            false
          } else {
            let arg_li =
              pinned(|| self.eval_parsed_routine_arg_li(&parsed_arg_li, param_li, budget, abort))
                .await?;
            let matched = sql_cand_li.is_empty()
              || self
                .engine
                .tier2
                .resolve_pl_call(org_id, db_id, &name, &search_path, &arg_li)
                .is_some();
            evaluated_arg_li = Some(arg_li);
            matched
          };
          if use_pl {
            let arg_li = evaluated_arg_li.unwrap_or_default();
            let scalar =
              pinned(|| self.run_pl_with_args(text, Some((&name, arg_li)), &[], budget, abort))
                .await?;
            let value = scalar.unwrap_or(OwnedDatum::Null);
            let ty = value_type(&value);
            let mut row_li = vec![vec![value]];
            self.encode_flat_row_li(
              &mut row_li,
              Rc::new(vec![col_label]),
              Rc::new(vec![ty]),
              Rc::new(vec![-1]),
              result_fmt_li,
            )?;
            self.output.out_tag = String::from("SELECT 1");
            return Ok(true);
          }
          let mut needs_live = false;
          for sql_routine in &sql_cand_li {
            if pinned(|| self.sql_routine_needs_live_host(sql_routine, budget)).await? {
              needs_live = true;
              break;
            }
          }
          if needs_live {
            pinned(|| {
              self.run_sql_routine(SqlRoutineCallReq {
                name: &name,
                search_path: &search_path,
                parsed_arg_li: &parsed_arg_li,
                evaluated_arg_li,
                budget,
                abort,
                param_li,
                result_fmt_li,
              })
            })
            .await?;
            return Ok(true);
          }
        }
      }
      Stmt::Listen(listen) => {
        let channel = dotted_ident_name(&parsed_ast.arena, listen.channel)
          .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing channel name"))?;
        self
          .engine
          .tier2
          .listen(self.env.tier2_id, org_id, db_id, &channel)
          .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err))?;
        self.output.out_tag = String::from("LISTEN");
        return Ok(true);
      }
      Stmt::Unlisten(unlisten) => {
        let channel = if unlisten.star {
          None
        } else {
          Some(
            dotted_ident_name(&parsed_ast.arena, unlisten.name)
              .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing channel name"))?,
          )
        };
        self
          .engine
          .tier2
          .unlisten(self.env.tier2_id, org_id, db_id, channel.as_deref())
          .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err))?;
        self.output.out_tag = String::from("UNLISTEN");
        return Ok(true);
      }
      Stmt::Notify(notify) => {
        let channel = dotted_ident_name(&parsed_ast.arena, notify.channel)
          .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "invalid NOTIFY"))?;
        let payload = match notify.payload {
          None => String::new(),
          Some(expr_id) => match parsed_ast.arena.expr(expr_id) {
            Expr::Literal {
              lit: Literal::String { value, .. },
              ..
            } => value.to_string(),
            other => other.span().slice(text).trim().to_owned(),
          },
        };
        let notification = Notification::new(&channel, &payload)
          .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
        self
          .txn
          .notify_buf
          .notify_one(notification)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        if self.txn.state == TransactionStatus::Idle {
          // The standalone `NOTIFY` owns one implicit statement transaction, so
          // the durable log row commits atomically with the notification instead
          // of a separate error-swallowing auxiliary transaction.
          let txn = pinned(|| self.begin_txn_with(budget, self.default_isolation_level())).await?;
          self.txn.shared = Some(Rc::new(Mutex::new(txn)));
          let Some(txn_rc) = self.txn.shared.take() else {
            return Err(internal("transaction was not started"));
          };
          if let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await {
            self.txn.notify_buf.rollback();
            return Err(err);
          }
          let committed = self.txn.notify_buf.commit();
          self.engine.tier2.deliver_from(
            u32::try_from(self.backend_pid()).unwrap_or(0),
            org_id,
            db_id,
            &committed,
          );
        }
        self.output.out_tag = String::from("NOTIFY");
        return Ok(true);
      }
      _ => {}
    }
    Ok(false)
  }

  /// Runs one PL/pgSQL routine with already evaluated arguments.
  async fn run_pl_with_args(
    &mut self,
    text: &str,
    routine_call: Option<(&str, Vec<OwnedDatum>)>,
    preflight_ddl_li: &[String],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Option<OwnedDatum>> {
    let (routine, arg_li) = match routine_call {
      Some((name, args)) => (Some(name), args),
      None => (None, Vec::new()),
    };
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    if self.txn.shared.is_none() {
      self.txn.shared = Some(Rc::new(Mutex::new(
        pinned(|| self.begin_txn_with(budget, self.default_isolation_level())).await?,
      )));
    }
    let Some(txn_rc) = self.txn.shared.clone() else {
      return Err(internal("transaction was not started"));
    };
    // Resolve the overloaded PL/pgSQL routine before opening the host so
    // `SECURITY DEFINER` executes strictly under its persisted creator role.
    let resolved_routine = match routine {
      Some(name) => {
        let search_path = self.expanded_search_path();
        let found = self.engine.tier2.resolve_pl_call(
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          name,
          &search_path,
          &arg_li,
        );
        let Some((sig_key, compiled)) = found else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_FUNCTION,
            format!("function \"{name}\" does not exist"),
          ));
        };
        Some((sig_key, compiled))
      }
      None => None,
    };
    if let Some((sig_key, _)) = &resolved_routine {
      // A `SECURITY DEFINER` call still requires `EXECUTE` for the caller.
      check_execute(&self.engine, &self.identity.auth, &sig_key.sig_text())?;
    }
    let (routine_auth, routine_bypass) = match &resolved_routine {
      Some((sig_key, compiled)) if compiled.security_definer => {
        let sig_text = sig_key.sig_text();
        pinned(|| {
          definer_identity(
            &self.engine,
            &self.identity.auth,
            &sig_text,
            self.env.stmt_now_micro,
            budget,
          )
        })
        .await?
      }
      _ => (self.identity.auth.clone(), self.identity.bypass_rls),
    };
    if routine.is_none() && !preflight_ddl_li.is_empty() {
      let search_li = util::effective_search_path(Some(&self.guc.map));
      ddl::preflight_ddl_li(&self.engine, &routine_auth, &search_li, preflight_ddl_li)?;
    }
    let mut host =
      pinned(|| self.build_routine_host(txn_rc, routine_auth, routine_bypass, budget, abort))
        .await?;
    let cfg = CallCfg::top_level_call(explicit);
    let eval_guard = SequenceEvalGuard::new(Rc::clone(&self.sequence));
    let scalar = loop {
      let res = match &resolved_routine {
        Some((_, compiled)) => pinned(|| {
          self
            .engine
            .tier2
            .invoke_compiled_with_host(compiled, &arg_li, &mut host, cfg)
        })
        .await
        .map(|cr| cr.scalar),
        None => pinned(|| self.engine.tier2.run_do_with_host(text, &mut host, cfg))
          .await
          .map(|_| None),
      };
      match res {
        Ok(scalar) => break scalar,
        Err(Tier2Error::SequenceRefill) => {
          if let Err(err) = pinned(|| {
            self
              .engine
              .refill_sequence_pending_for(&self.sequence, budget)
          })
          .await
          {
            return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
          }
          self.sequence.borrow_mut().reset_eval_cursor();
        }
        Err(err) => {
          if host.ddl_changed.get() {
            self.engine.bump_catalog_epoch(
              OrgId::new(self.identity.auth.tenant_id.get()),
              DatabaseId::new(self.identity.auth.db_id.get()),
              None,
            );
            self.plan.cached_catalog = None;
          }
          if (host.txn_ended.get() || !explicit)
            && let Err(cleanup_err) = pinned(|| self.reset_txn_after_abort(budget, true)).await
          {
            log::debug!("aborted routine cleanup reported: {cleanup_err:?}");
          }
          return Err(Box::new(err.to_diag()));
        }
      }
    };
    drop(eval_guard);
    let host_ended = host.txn_ended.get();
    if let Err(err) =
      pinned(|| self.finish_host_effects(&host, budget, abort, explicit && !host_ended)).await
    {
      if (host_ended || !explicit)
        && let Err(cleanup_err) = pinned(|| self.reset_txn_after_abort(budget, true)).await
      {
        log::debug!("aborted routine cleanup reported: {cleanup_err:?}");
      }
      return Err(err);
    }
    if host_ended || !explicit {
      pinned(|| {
        self.finish_autocommit_txn(txn::control::AutocommitFinishReq {
          budget,
          abort,
          fence_li: &[],
          fence_armed: false,
          fast_committed: false,
          clear_cursors: true,
        })
      })
      .await?;
    }
    Ok(scalar)
  }

  /// Evaluates the pre-parsed argument expressions of one `CALL` / `SELECT fn(...)`.
  ///
  /// Literal and bare `$N` positional parameter arguments resolve directly; any
  /// remaining expression list is evaluated by a single `SELECT` batch with
  /// `param_li` bound so `SELECT fn($1 + 1, $2)` forwards the evaluated values.
  pub(super) async fn eval_parsed_routine_arg_li(
    &mut self,
    arg_li: &[ParsedRoutineArg<'_>],
    param_li: &[OwnedDatum],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<OwnedDatum>> {
    if arg_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut out = vec![OwnedDatum::Null; arg_li.len()];
    let mut expr_idx_li: Vec<usize> = Vec::new();
    let mut expr_sql_li: Vec<&str> = Vec::new();
    for (idx, arg) in arg_li.iter().enumerate() {
      match arg {
        ParsedRoutineArg::Param(slot, raw) => {
          if let Some(val) = param_li.get(*slot).cloned() {
            out[idx] = val;
          } else {
            expr_idx_li.push(idx);
            expr_sql_li.push(*raw);
          }
        }
        ParsedRoutineArg::Literal(val) => out[idx] = val.clone(),
        ParsedRoutineArg::Expr(raw) => {
          expr_idx_li.push(idx);
          expr_sql_li.push(*raw);
        }
      }
    }
    if expr_sql_li.is_empty() {
      return Ok(out);
    }
    let eval_li = self
      .eval_select_expr_li(&expr_sql_li, param_li, budget, abort)
      .await?;
    for (idx, val) in expr_idx_li.into_iter().zip(eval_li) {
      out[idx] = val;
    }
    Ok(out)
  }

  /// Builds a live routine host over `txn_rc`.
  pub(super) async fn build_routine_host(
    &mut self,
    txn_rc: Rc<Mutex<SqlTxn<B>>>,
    auth: SessionIdentity,
    bypass_rls: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<EmbedRoutineHost<B>> {
    self.ensure_plugin_txn();
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let stmt_read_ts = txn_rc.lock().await.stmt_read_ts();
    let (org_id, db_id) = self.scope_ids();
    Ok(EmbedRoutineHost::<B>::new(HostReq::<B> {
      engine: Rc::clone(&self.engine),
      auth,
      login_role_name: self.identity.login_auth.principal_name.to_string(),
      bypass_rls,
      catalog,
      txn: txn_rc,
      gin_pending: Rc::clone(&self.txn.gin_pending),
      hnsw_pending: Rc::clone(&self.txn.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.txn.fk_ref_cache),
      after_trigger: Rc::clone(&self.txn.after_trigger),
      plugin_txn: self.txn.plugin_txn.clone(),
      index_overlay: Some(Rc::clone(&self.txn.index_overlay)),
      explicit_txn: self.txn.state == TransactionStatus::InTransaction,
      sequence: Rc::clone(&self.sequence),
      guc: self.guc.map.clone(),
      guc_update_li: Rc::new(RefCell::new(Vec::new())),
      effect: {
        let effect = Rc::new(RefCell::new(EvalEffect::default()));
        effect
          .borrow_mut()
          .set_time_zone_name(&self.effective_time_zone());
        effect
      },
      listening_channel_li: self.engine.tier2.listening_channel_li(
        self.env.tier2_id,
        org_id,
        db_id,
      ),
      backend_pid: self.backend_pid(),
      tier2_id: self.env.tier2_id,
      stmt_now_micro: self.env.stmt_now_micro,
      budget,
      abort: abort.clone(),
      lock_timeout_ms: self.effective_timeout().lock_ms,
      isolation: self.default_isolation_level(),
      txn_start_ts: stmt_read_ts,
      overlay_empty: false,
      trampoline: RoutineTrampoline::default(),
    }))
  }

  /// Converts the first row left by an evaluation `SELECT` into datums.
  pub(super) fn take_eval_output(&mut self) -> Vec<OwnedDatum> {
    let col_ty_li = self
      .output
      .col_ty_li
      .as_deref()
      .map_or(&[][..], Vec::as_slice);
    let col_cnt = col_ty_li.len();
    let mut out = Vec::with_capacity(col_cnt);
    for idx in 0..col_cnt {
      let ty = col_ty_li.get(idx).copied().unwrap_or(SqlType::Text);
      let value = match self.output.out_flat_span_li.get(idx).copied() {
        Some((start, len)) if start != FLAT_NULL_START => self
          .output
          .out_flat_buf
          .get(start as usize..(start as usize).saturating_add(len as usize))
          .map_or(OwnedDatum::Null, |raw| datum_from_text(ty, raw)),
        Some(_) => OwnedDatum::Null,
        None => self
          .output
          .out_row_li
          .first()
          .and_then(|row| row.get(idx))
          .and_then(|cell| cell.as_deref())
          .map_or(OwnedDatum::Null, |raw| datum_from_text(ty, raw)),
      };
      out.push(value);
    }
    self.reset_output();
    out
  }

  /// Returns the effective session `search_path`, expanding `$user` to the role name.
  pub(super) fn expanded_search_path(&self) -> Vec<String> {
    util::effective_search_path(Some(&self.guc.map))
      .into_iter()
      .map(|entry| {
        if entry == "$user" {
          self.identity.auth.principal_name.as_ref().to_owned()
        } else {
          entry
        }
      })
      .collect()
  }

  /// Describes a top-level `SELECT pl_fn(...)` call for Extended Query `Parse`.
  pub(super) fn pl_select_describe(&self, text: &str) -> Option<PlSelectDesc> {
    let (name, col_label, arg_li) = parse_routine_call_ast(text, true)?;
    let search_path = self.expanded_search_path();
    let max_slot = arg_li
      .iter()
      .filter_map(|arg| match arg {
        ParsedRoutineArg::Param(slot, _) => Some(*slot + 1),
        _ => None,
      })
      .max()
      .unwrap_or(0);
    let (org_id, db_id) = self.scope_ids();
    let cand_li =
      self
        .engine
        .tier2
        .pl_call_candidate_li(org_id, db_id, &name, &search_path, arg_li.len());
    let sig_key = match cand_li.as_slice() {
      [(key, _)] => key.clone(),
      [] => return None,
      _ => {
        return Some((
          Rc::new(vec![0_u32; max_slot]),
          Rc::new(vec![col_label]),
          Rc::new(vec![SqlType::Unknown]),
        ));
      }
    };
    let mut inferred_param_li = vec![0_u32; max_slot];
    for (arg_idx, arg) in arg_li.iter().enumerate() {
      if let ParsedRoutineArg::Param(slot, _) = arg
        && let Some((ty, elem)) = sig_key.arg_ty_li.get(arg_idx)
      {
        inferred_param_li[*slot] = type_pg_oid(*ty, *elem);
      }
    }
    Some((
      Rc::new(inferred_param_li),
      Rc::new(vec![col_label]),
      Rc::new(vec![SqlType::Unknown]),
    ))
  }

  /// Applies catalog invalidation, notifications, sleep and GUC writes from `host`.
  pub(super) async fn finish_host_effects(
    &mut self,
    host: &EmbedRoutineHost<B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
    allow_local_guc: bool,
  ) -> PgResult<()> {
    if host.ddl_changed.get() {
      let (org_id, db_id) = self.scope_ids();
      self.engine.bump_catalog_epoch(org_id, db_id, None);
      self.plan.cached_catalog = None;
    }
    let effect = take(&mut *host.effect.borrow_mut());
    self.stage_eval_notify(&effect)?;
    plan_run::delay_abortable(effect.sleep_sec, abort, budget).await?;
    let mut guc_write_li = take(&mut *host.guc_update_li.borrow_mut());
    if !allow_local_guc {
      guc_write_li.retain(|write| !write.is_local);
    }
    self.apply_guc_write_li(guc_write_li, budget).await
  }
}
