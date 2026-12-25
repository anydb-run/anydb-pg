//! Literal argument parsing and folding for direct SQL routine invocations.

use core::mem::take;

use anydb_base::DatabaseId;
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_parser::{
  AstArena, Expr, ExprAstId, Literal, Node, NodeList, Stmt, StrKind, UnaryOp, parse,
};
use anydb_pg_plpgsql::{
  Error as PlError, FunctionKind as PlFunctionKind, SqlAst as PlSqlAst, SqlPiece as PlSqlPiece,
  parse_do,
};
use anydb_plan::{Slot, TableFunc};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use hipstr::LocalHipStr;

use super::{
  exec_bridge::internal,
  param::datum_from_text,
  prelude::value_type,
  text::{dotted_ident_name, is_ddl_stmt, select_call_target},
  *,
};
use crate::{
  engine::OrgId,
  pl_host::EmbedRoutineHost,
  tier2::{SqlRoutine, check_execute, definer_identity, type_pg_oid},
};

/// One extracted argument from a parsed `CALL` or `SELECT fn(...)` invocation.
pub(crate) enum ParsedRoutineArg<'a> {
  /// Positional parameter slot (zero-based) and its raw source slice.
  Param(usize, &'a str),
  /// Compile-time literal value.
  Literal(OwnedDatum),
  /// General SQL expression slice evaluated via `SELECT`.
  Expr(&'a str),
}

/// Parsed `(qualified_name, column_label, arguments)` of a direct routine call.
pub(crate) type ParsedRoutineCall<'a> = (String, String, Vec<ParsedRoutineArg<'a>>);

/// Parses `CALL` or simple `SELECT fn(...)` into `(qualified_name, col_label, arg_li)`.
pub(crate) fn parse_routine_call_ast<'a>(
  text: &'a str,
  select_only: bool,
) -> Option<ParsedRoutineCall<'a>> {
  let parsed = parse(text).ok()?;
  let &stmt_id = parsed.stmt_li.first()?;
  let (fn_nodes, arg_nodes) = match parsed.stmt(stmt_id) {
    Stmt::Call(call) if !select_only => (call.function, call.arg_li),
    Stmt::Select(_) => select_call_target(&parsed, stmt_id)?,
    _ => return None,
  };
  let name = dotted_ident_name(&parsed.arena, fn_nodes)?;
  let col_label = parsed
    .arena
    .list_slice(fn_nodes)
    .last()
    .and_then(|&id| match parsed.arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str().to_owned()),
      _ => None,
    })
    .unwrap_or_else(|| name.clone());
  let arg_li = extract_routine_arg_li(&parsed.arena, arg_nodes, text);
  Some((name, col_label, arg_li))
}

/// Converts AST call arguments into [`ParsedRoutineArg`] items.
fn extract_routine_arg_li<'a>(
  arena: &AstArena<'_>,
  arg_li: NodeList,
  src: &'a str,
) -> Vec<ParsedRoutineArg<'a>> {
  arena
    .list_slice(arg_li)
    .iter()
    .map(|&id| match arena.node(id) {
      Node::Expr(_) => arg_from_expr(arena, ExprAstId(id.0), src),
      Node::NamedArg(named) => ParsedRoutineArg::Expr(named.span.slice(src).trim()),
      node => ParsedRoutineArg::Expr(node.span().slice(src).trim()),
    })
    .collect()
}

/// Converts one AST expression node into a [`ParsedRoutineArg`].
fn arg_from_expr<'a>(
  arena: &AstArena<'_>,
  expr_id: ExprAstId,
  src: &'a str,
) -> ParsedRoutineArg<'a> {
  let expr = arena.expr(expr_id);
  let slice = expr.span().slice(src).trim();
  match expr {
    Expr::Param { id, .. } => id
      .checked_sub(1)
      .map_or(ParsedRoutineArg::Expr(slice), |slot| {
        ParsedRoutineArg::Param(slot as usize, slice)
      }),
    Expr::Literal { lit, .. } => {
      literal_ast_datum(lit, false).map_or(ParsedRoutineArg::Expr(slice), ParsedRoutineArg::Literal)
    }
    Expr::Unary {
      op: op @ (UnaryOp::Plus | UnaryOp::Minus),
      expr: inner,
      ..
    } => match arena.expr(*inner) {
      Expr::Literal {
        lit: lit @ Literal::Number { .. },
        ..
      } => literal_ast_datum(lit, *op == UnaryOp::Minus)
        .map_or(ParsedRoutineArg::Expr(slice), ParsedRoutineArg::Literal),
      _ => ParsedRoutineArg::Expr(slice),
    },
    _ => ParsedRoutineArg::Expr(slice),
  }
}

/// Materializes a numeric, boolean, string, or null AST literal into a datum.
fn literal_ast_datum(lit: &Literal<'_>, negated: bool) -> Option<OwnedDatum> {
  match lit {
    Literal::Null if !negated => Some(OwnedDatum::Null),
    Literal::Bool(val) if !negated => Some(OwnedDatum::Bool(*val)),
    Literal::String { value, kind } if !negated && !matches!(kind, StrKind::Bit | StrKind::Hex) => {
      Some(OwnedDatum::Text(LocalHipStr::from(value.as_str())))
    }
    Literal::Number { text, .. } => {
      let mut cleaned = String::with_capacity(text.len() + usize::from(negated));
      if negated {
        cleaned.push('-');
      }
      for ch in text.chars() {
        if ch != '_' {
          cleaned.push(ch);
        }
      }
      cleaned
        .parse::<i64>()
        .map(OwnedDatum::Int8)
        .ok()
        .or_else(|| cleaned.parse::<f64>().ok().map(OwnedDatum::Float8))
    }
    _ => None,
  }
}

/// One `DO` block executed through the session statement dispatcher.
pub(super) struct DoPlan {
  pub(super) body_src: String,
  pub(super) stmt_li: Vec<PlStmt>,
}

/// Parses a `DO` block that the session dispatcher can run directly.
pub(super) fn do_session_plan(text: &str) -> Option<DoPlan> {
  let mut func = parse_do(text).ok()?;
  if func.kind != PlFunctionKind::Do
    || !func.body.decl_li.is_empty()
    || !func.body.handler_li.is_empty()
    || !do_stmt_supported(&func.body.stmt_li)
    || !do_stmt_has_ddl(&func.body.stmt_li)
  {
    return None;
  }
  Some(DoPlan {
    body_src: func.body_src,
    stmt_li: take(&mut func.body.stmt_li),
  })
}

/// Whether every statement is an `IF` or a plain SQL statement without `INTO`.
pub(super) fn do_stmt_supported(stmt_li: &[PlStmt]) -> bool {
  stmt_li.iter().all(|stmt| match stmt {
    PlStmt::Null => true,
    PlStmt::Sql(sql) => sql.into.is_none(),
    PlStmt::If { branch_li, else_li } => {
      branch_li.iter().all(|(_, body)| do_stmt_supported(body)) && do_stmt_supported(else_li)
    }
    _ => false,
  })
}

/// Whether any reachable statement is a utility command.
pub(super) fn do_stmt_has_ddl(stmt_li: &[PlStmt]) -> bool {
  stmt_li.iter().any(|stmt| match stmt {
    PlStmt::Sql(sql) => do_sql_is_utility(&do_sql_text(sql)),
    PlStmt::If { branch_li, else_li } => {
      branch_li.iter().any(|(_, body)| do_stmt_has_ddl(body)) || do_stmt_has_ddl(else_li)
    }
    _ => false,
  })
}

/// Renders one PL/pgSQL SQL statement with its original token spelling.
pub(super) fn do_sql_text(sql: &PlSqlAst) -> String {
  let mut out = String::new();
  for piece in &sql.piece_li {
    let raw = match piece {
      PlSqlPiece::Raw(raw) => raw.as_str(),
      PlSqlPiece::Var { text, .. } => text.as_str(),
    };
    if raw.is_empty() {
      continue;
    }
    if !out.is_empty() {
      out.push(' ');
    }
    out.push_str(raw);
  }
  out
}

/// Whether SQL text parses as a DDL/utility statement.
pub(super) fn do_sql_is_utility(text: &str) -> bool {
  let Ok(parsed) = parse(text) else {
    return false;
  };
  parsed
    .stmt_li
    .first()
    .is_some_and(|&id| is_ddl_stmt(parsed.stmt(id)))
}

/// Inputs to invoke one live `LANGUAGE sql` routine through the session host.
pub(super) struct SqlRoutineCallReq<'a> {
  pub(super) text: &'a str,
  pub(super) name: &'a str,
  pub(super) search_path: &'a [String],
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  pub(super) param_li: &'a [OwnedDatum],
  pub(super) result_fmt_li: &'a [FormatCode],
}

fn is_pure_sql_udf_node(node: &PlanNode) -> bool {
  match node {
    PlanNode::SingleRow
    | PlanNode::Values(_)
    | PlanNode::Project { .. }
    | PlanNode::Filter { .. }
    | PlanNode::Limit { .. }
    | PlanNode::Aggregate(_) => true,
    PlanNode::TableFunc(tf) => tf.func != TableFunc::ExtSrf,
    _ => false,
  }
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Returns whether a scalar `LANGUAGE sql` routine accesses relations, runs
  /// multiple statements, or uses planner nodes outside synchronous `SqlUdfEval`.
  pub(super) async fn sql_routine_needs_live_host(
    &mut self,
    routine: &SqlRoutine,
    budget: TimeoutBudget,
  ) -> PgResult<bool> {
    if routine.returns_set {
      return Ok(false);
    }
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let tz = self.effective_time_zone();
    let bind_ctx = BindContext::new(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      self.identity.auth.db_name.as_ref(),
      self.identity.auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(&tz);
    let role_ctx = RoleContext {
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      is_superuser: self.identity.auth.is_superuser,
      bypass_rls: self.identity.bypass_rls,
      cap_mask: if self.identity.auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    };
    let mut stmt_cnt = 0_usize;
    for stmt in util::split_sql_stmt_li(&routine.exec_body) {
      let trimmed = stmt.trim();
      if trimmed.is_empty() {
        continue;
      }
      stmt_cnt += 1;
      if stmt_cnt > 1 {
        return Ok(true);
      }
      let Ok(plan) = bind_sql(catalog.as_ref(), bind_ctx.clone(), role_ctx, trimmed) else {
        return Ok(true);
      };
      if plan.stmt_kind() != StmtKind::Select
        || !plan.dml_cte_li.is_empty()
        || plan
          .slot_li
          .iter()
          .any(|slot| matches!(slot, Slot::Subquery(_) | Slot::Window(_)))
        || !plan.node_li.iter().all(is_pure_sql_udf_node)
        || plan.expr_node_li.iter().any(|node| {
          matches!(
            node,
            ExprNode::FuncCall { id, .. }
              if matches!(id, FuncId::Notify | FuncId::Sleep) || id.is_sys_func()
          )
        })
      {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Executes a table/DML `LANGUAGE sql` call on the live transaction host.
  pub(super) async fn run_sql_routine(&mut self, req: SqlRoutineCallReq<'_>) -> PgResult<()> {
    let SqlRoutineCallReq {
      text,
      name,
      search_path,
      budget,
      abort,
      param_li,
      result_fmt_li,
    } = req;
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    let arg_li = self
      .eval_routine_arg_li(text, param_li, budget, abort)
      .await?;
    let Some(routine) = self.engine.tier2.resolve_sql_call(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      name,
      search_path,
      &arg_li,
    ) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function \"{name}\" does not exist"),
      ));
    };
    // The caller's `EXECUTE` privilege is checked before the definer identity
    // is resolved, so ownership never authorizes a strict NULL call either.
    check_execute(&self.engine, &self.identity.auth, &routine.sig_text())?;
    let value = if routine.strict && arg_li.iter().any(OwnedDatum::is_null) {
      OwnedDatum::Null
    } else {
      if self.txn.shared.is_none() {
        self.txn.shared = Some(Rc::new(Mutex::new(
          self
            .begin_txn_with(budget, self.default_isolation_level())
            .await?,
        )));
      }
      let Some(txn_rc) = self.txn.shared.clone() else {
        return Err(internal("transaction was not started"));
      };
      let (routine_auth, routine_bypass) = if routine.security_definer {
        definer_identity(
          &self.engine,
          &self.identity.auth,
          &routine.sig_key().sig_text(),
          self.env.stmt_now_micro,
          budget,
        )
        .await?
      } else {
        (self.identity.auth.clone(), self.identity.bypass_rls)
      };
      let mut host = self
        .build_routine_host(txn_rc, routine_auth, routine_bypass, budget, abort)
        .await?;
      if explicit {
        host
          .push_live_sp()
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      }
      let eval_guard = SequenceEvalGuard::new(Rc::clone(&self.sequence));
      let mut last_datum = OwnedDatum::Null;
      let mut exec_err = None;
      for stmt in util::split_sql_stmt_li(&routine.exec_body) {
        let trimmed = stmt.trim();
        if trimmed.is_empty() {
          continue;
        }
        loop {
          match host.execute_sql(trimmed, &arg_li).await {
            Ok(outcome) => {
              last_datum = outcome.first_datum();
              break;
            }
            Err(PlError::SequenceRefill) => {
              if let Err(err) = host.refill_sequence_pending().await {
                exec_err = Some(Box::new(Tier2Error::from_pl(err).to_diag()));
                break;
              }
            }
            Err(err) => {
              exec_err = Some(Box::new(Tier2Error::from_pl(err).to_diag()));
              break;
            }
          }
        }
        if exec_err.is_some() {
          break;
        }
      }
      drop(eval_guard);
      if let Some(diag) = exec_err {
        if host.ddl_changed.get() {
          self.engine.bump_catalog_epoch(
            OrgId::new(self.identity.auth.tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
            None,
          );
          self.plan.cached_catalog = None;
        }
        if explicit {
          let _ = host.rollback_live_sp().await;
        } else {
          self.cleanup_aborted_routine_txn(budget).await;
        }
        return Err(diag);
      }
      if explicit {
        host
          .release_live_sp()
          .await
          .map_err(|err| Box::new(Tier2Error::from_pl(err).to_diag()))?;
      }
      if let Err(err) = self
        .finish_host_effects(&host, budget, abort, explicit)
        .await
      {
        if explicit {
          let _ = host.rollback_live_sp().await;
        } else {
          self.cleanup_aborted_routine_txn(budget).await;
        }
        return Err(err);
      }
      if !explicit && let Some(rc) = self.txn.shared.take() {
        if let Err(err) = self.commit_txn(rc, budget).await {
          self.cleanup_aborted_routine_txn(budget).await;
          return Err(err);
        }
        self.release_xact_advisory().await;
        self.commit_plugin_txn();
        if !self.txn.notify_buf.is_empty() {
          let committed = self.txn.notify_buf.commit();
          self.engine.tier2.deliver_from(
            u32::try_from(self.backend_pid()).unwrap_or(0),
            OrgId::new(self.identity.auth.tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
            &committed,
          );
        }
        self.restore_local_guc();
        self.txn.read_only = false;
        self.txn.explicit = false;
        self.plan.cursor.clear();
        self.txn.start = None;
        self.txn.state = TransactionStatus::Idle;
      }
      last_datum
    };
    let ty = if routine.ret_ty != SqlType::Unknown {
      routine.ret_ty
    } else {
      value_type(&value)
    };
    let col_label = name.rsplit('.').next().unwrap_or(name).to_owned();
    let mut row_li = vec![vec![value]];
    self.encode_flat_row_li(
      &mut row_li,
      Rc::new(vec![col_label]),
      Rc::new(vec![ty]),
      Rc::new(vec![-1]),
      result_fmt_li,
    )?;
    self.output.out_tag = String::from("SELECT 1");
    Ok(())
  }

  /// Executes a `DO` block whose body only needs conditional and SQL
  /// statements, routing each SQL statement through the session so utility
  /// statements observe and mutate the real catalog.
  pub(super) async fn do_session_run(
    &mut self,
    plan: &DoPlan,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
    }
    if !explicit {
      self.txn.state = TransactionStatus::InTransaction;
    }
    let outcome = Box::pin(self.do_stmt_run(plan, &plan.stmt_li, budget, abort)).await;
    match outcome {
      Ok(()) => {
        if !explicit {
          if let Some(txn_rc) = self.txn.shared.take()
            && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
          {
            self.release_xact_advisory().await;
            self.gin_discard();
            self.clear_pending_routine();
            self.txn.notify_buf.rollback();
            self.restore_local_guc();
            if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
              log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
            }
            self.txn.read_only = false;
            self.plan.cursor.clear();
            self.txn.start = None;
            self.txn.state = TransactionStatus::Idle;
            return Err(err);
          }
          self.release_xact_advisory().await;
          self.commit_plugin_txn();
          self.restore_local_guc();
          self.txn.read_only = false;
          self.plan.cursor.clear();
          self.txn.start = None;
          self.txn.state = TransactionStatus::Idle;
        }
        Ok(())
      }
      Err(diag) => {
        if !explicit {
          // Restore Idle before aborting so an autocommit DO failure rolls
          // back instead of trapping the session in FailedTransaction.
          self.txn.state = TransactionStatus::Idle;
          let _ = pinned(|| self.abort_statement()).await;
        }
        Err(diag)
      }
    }
  }

  /// Runs a supported `DO` statement list.
  pub(super) async fn do_stmt_run(
    &mut self,
    plan: &DoPlan,
    stmt_li: &[PlStmt],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    for stmt in stmt_li {
      match stmt {
        PlStmt::Null => {}
        PlStmt::Sql(sql) => {
          let text = do_sql_text(sql);
          if text.trim().is_empty() {
            continue;
          }
          Box::pin(self.dispatch(DispatchReq {
            sql: &text,
            budget,
            abort,
            max_row: None,
            param_li: Vec::new(),
            result_fmt_li: &[],
          }))
          .await?;
        }
        PlStmt::If { branch_li, else_li } => {
          let mut matched = false;
          for (cond, body) in branch_li {
            if self.do_cond_eval(plan, cond, budget, abort).await? {
              Box::pin(self.do_stmt_run(plan, body, budget, abort)).await?;
              matched = true;
              break;
            }
          }
          if !matched {
            Box::pin(self.do_stmt_run(plan, else_li, budget, abort)).await?;
          }
        }
        _ => {
          return Err(pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, "DO statement"));
        }
      }
    }
    Ok(())
  }

  /// Evaluates one `IF` condition through the session and returns its truth.
  pub(super) async fn do_cond_eval(
    &mut self,
    plan: &DoPlan,
    cond: &PlExprAst,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    let expr_text = cond.span.slice(plan.body_src.as_str());
    let sql = format!("SELECT ({expr_text})");
    Box::pin(self.dispatch(DispatchReq {
      sql: &sql,
      budget,
      abort,
      max_row: None,
      param_li: Vec::new(),
      result_fmt_li: &[],
    }))
    .await?;
    // Planned query results are packed into the flat output buffers; only
    // maintenance statements fill the row vector.
    let cell = self
      .output
      .out_flat_span_li
      .first()
      .filter(|(start, _)| *start != FLAT_NULL_START)
      .and_then(|(start, len)| {
        self
          .output
          .out_flat_buf
          .get(*start as usize..start.saturating_add(*len) as usize)
      })
      .or_else(|| {
        self
          .output
          .out_row_li
          .first()
          .and_then(|row| row.first())
          .and_then(|value| value.as_deref())
      });
    Ok(matches!(cell, Some(b"t" | b"true" | b"TRUE" | b"1")))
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
      self.engine.bump_catalog_epoch(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        None,
      );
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

  /// Rolls back an active routine/autocommit transaction and resets session state.
  pub(super) async fn cleanup_aborted_routine_txn(&mut self, budget: TimeoutBudget) {
    if let Some(rc) = self.txn.shared.take() {
      let _ = rc.lock().await.rollback().await;
    }
    self.release_xact_advisory().await;
    self.gin_discard();
    self.clear_pending_routine();
    self.rollback_index_overlay();
    self.txn.notify_buf.rollback();
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    self.restore_local_guc();
    if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
      log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
    }
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.plan.cursor.clear();
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
  }
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Converts the first row left by [`Self::eval_routine_arg_li`] into datums.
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
    // The evaluation result belongs to the argument list only: clear every
    // buffer so `CALL` keeps its command tag and `SELECT fn(...)` renders the
    // routine's return value instead of the evaluated argument row.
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
}

/// Parameter OIDs and output metadata inferred for one `SELECT pl_fn(...)` call.
pub(super) type PlSelectDesc = (Rc<Vec<u32>>, Rc<Vec<String>>, Rc<Vec<SqlType>>);

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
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
    let cand_li = self.engine.tier2.pl_call_candidate_li(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      &name,
      &search_path,
      arg_li.len(),
    );
    let sig_key = match cand_li.as_slice() {
      [(key, _)] => key.clone(),
      [] => return None,
      // Ambiguous overloads cannot be ranked from unknown parameter types, so
      // report every slot as `0` instead of trusting an arbitrary map order.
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
}
