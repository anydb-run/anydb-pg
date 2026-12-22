//! SQL `PREPARE`, `EXECUTE` and `DEALLOCATE` session state handling.

use anydb_base::SQLSTATE_DATATYPE_MISMATCH;
use anydb_pg_parser::{AstArena, NodeId};

use super::*;

/// SQLSTATE of a duplicate SQL prepared statement name.
const SQLSTATE_DUPLICATE_PREPARED: &str = "42P05";
/// SQLSTATE of an unknown SQL prepared statement name.
const SQLSTATE_UNDEFINED_PREPARED: &str = "26000";

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Resolves one declared SQL `PREPARE` parameter type from the AST.
  fn sql_prepare_param_type(arena: &AstArena<'_>, node_id: NodeId) -> PgResult<SqlType> {
    let Node::Type(type_name) = arena.node(node_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid parameter type"));
    };
    if let Some(ty) = type_name.builtin {
      return Ok(if type_name.array_dim > 0 {
        SqlType::AnyArray
      } else {
        ty
      });
    }
    let mut part_li = Vec::new();
    for &id in arena.list_slice(type_name.name) {
      let Node::Ident(ident) = arena.node(id) else {
        return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid parameter type"));
      };
      part_li.push(ident.as_str());
    }
    let raw = part_li.join(".");
    let (ty, _) = super::super::sql_type::resolve_exact_type_and_elem(&raw)
      .ok_or_else(|| super::super::sql_type::unknown_type_error(&raw))?;
    Ok(if type_name.array_dim > 0 {
      SqlType::AnyArray
    } else {
      ty
    })
  }

  /// Registers one SQL `PREPARE` statement in the session prepared table.
  pub(super) async fn exec_sql_prepare(
    &mut self,
    text: &str,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Stmt::Prepare(prepare) = parsed.stmt(stmt_id) else {
      return Err(internal("statement is not PREPARE"));
    };
    let name = dotted_ident_name(&parsed.arena, prepare.name)
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "invalid prepared statement name"))?;
    if self.plan.prepared.contains_key(&name) {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_PREPARED,
        format!("prepared statement \"{name}\" already exists"),
      ));
    }
    if self.plan.prepared.len() >= super::super::PREPARED_CAP {
      return Err(pg_error(
        "54000",
        "too many prepared statements in this session",
      ));
    }
    let query_id = prepare.query;
    if !matches!(
      parsed.stmt(query_id),
      Stmt::Select(_) | Stmt::Insert(_) | Stmt::Update(_) | Stmt::Delete(_) | Stmt::Merge(_)
    ) {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "utility statements cannot be prepared",
      ));
    }
    let inner_sql = parsed.stmt(query_id).span().slice(text).trim().to_owned();
    let mut param_type_li = Vec::new();
    let declared_cnt = if prepare.type_li.is_empty() {
      None
    } else {
      for &node_id in parsed.arena.list_slice(prepare.type_li) {
        param_type_li.push(Self::sql_prepare_param_type(&parsed.arena, node_id)?);
      }
      Some(param_type_li.len())
    };
    let mut catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let mut bind_res =
      self.bind_cached_prepared(&catalog, &inner_sql, &param_type_li, declared_cnt);
    if let Err(diag) = &bind_res
      && self.stale_bind_retry(diag)
    {
      catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
      bind_res = self.bind_cached_prepared(&catalog, &inner_sql, &param_type_li, declared_cnt);
    }
    let entry = bind_res?;
    let cached_plan = Some(self.make_cached_plan(Rc::clone(&entry)));
    let slot = Prepared {
      trimmed_sql: Rc::clone(&entry.trimmed_sql),
      can_fast_exec: entry.can_fast_exec,
      from_sql: true,
      needs_cluster_view: Self::needs_cluster_view(&inner_sql),
      param_oid_li: Rc::clone(&entry.inferred_param_li),
      cache_param_type_li: param_type_li,
      col_name_li: Rc::clone(&entry.col_name_li),
      col_ty_li: Rc::clone(&entry.col_ty_li),
      col_tymod_li: Rc::clone(&entry.col_tymod_li),
      cached_plan,
    };
    self.plan.prepared.insert(name, slot);
    self.output.out_tag = String::from("PREPARE");
    Ok(())
  }

  /// Returns the live cached plan of one SQL prepared statement.
  fn prepared_entry(
    &mut self,
    name: &str,
    catalog: &EmbedCatalog,
  ) -> PgResult<Rc<CachedPlanEntry>> {
    if let Some(hit) = self
      .plan
      .prepared
      .get(name)
      .and_then(|prepared| self.cached_plan_entry(prepared))
    {
      return Ok(hit);
    }
    let (sql, cache_param_type_li) = {
      let prepared = self.plan.prepared.get(name).ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_PREPARED,
          format!("prepared statement \"{name}\" does not exist"),
        )
      })?;
      (
        Rc::clone(&prepared.trimmed_sql),
        prepared.cache_param_type_li.clone(),
      )
    };
    let entry = if cache_param_type_li.is_empty() {
      self.bind_cached_typed(catalog, &sql, &cache_param_type_li)?
    } else {
      self.bind_cached_prepared(
        catalog,
        &sql,
        &cache_param_type_li,
        Some(cache_param_type_li.len()),
      )?
    };
    let cached_plan = Some(self.make_cached_plan(Rc::clone(&entry)));
    if let Some(prepared) = self.plan.prepared.get_mut(name) {
      prepared.cached_plan = cached_plan;
      prepared.can_fast_exec = entry.can_fast_exec;
      prepared.col_name_li = Rc::clone(&entry.col_name_li);
      prepared.col_ty_li = Rc::clone(&entry.col_ty_li);
      prepared.col_tymod_li = Rc::clone(&entry.col_tymod_li);
    }
    Ok(entry)
  }

  /// Coerces SQL `EXECUTE` argument datums to the plan parameter types.
  fn coerce_execute_params(plan: &PlanIr, datum_li: Vec<OwnedDatum>) -> PgResult<Vec<OwnedDatum>> {
    let mut out = Vec::with_capacity(datum_li.len());
    for (index, value) in datum_li.into_iter().enumerate() {
      let expected = plan
        .param_li()
        .get(index)
        .map_or(SqlType::Unknown, |info| info.sql_type);
      if value.is_null() || matches!(expected, SqlType::Unknown | SqlType::AnyArray) {
        out.push(value);
        continue;
      }
      let actual = value.sql_type().unwrap_or(SqlType::Unknown);
      if actual == expected {
        out.push(value);
        continue;
      }
      let casted = Self::cast_param_datum(&value, expected).ok_or_else(|| {
        Box::new(
          PgDiag::new(
            SQLSTATE_DATATYPE_MISMATCH,
            format!(
              "parameter ${} of type {} cannot be coerced to the expected type {}",
              index + 1,
              actual.name(),
              expected.name()
            ),
          )
          .with_hint("You will need to rewrite or cast the expression."),
        )
      })?;
      out.push(casted);
    }
    Ok(out)
  }

  /// Runs one SQL `EXECUTE` statement with evaluated arguments.
  pub(super) async fn exec_sql_execute(
    &mut self,
    text: &str,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let (name, arg_cnt, arg_sql) = {
      let Stmt::Execute(execute) = parsed.stmt(stmt_id) else {
        return Err(internal("statement is not EXECUTE"));
      };
      let name = dotted_ident_name(&parsed.arena, execute.name)
        .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "invalid prepared statement name"))?;
      let arg_li = parsed.arena.list_slice(execute.arg_li);
      let mut arg_sql = String::new();
      if !arg_li.is_empty() {
        arg_sql.push_str("SELECT ");
        for (index, &node_id) in arg_li.iter().enumerate() {
          let Node::Expr(expr) = parsed.arena.node(node_id) else {
            return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid EXECUTE argument"));
          };
          if index != 0 {
            arg_sql.push_str(", ");
          }
          arg_sql.push_str(expr.span().slice(text));
        }
      }
      (name, arg_li.len(), arg_sql)
    };
    let expected_cnt = self.plan.prepared.get(&name).map_or_else(
      || {
        Err(pg_error(
          SQLSTATE_UNDEFINED_PREPARED,
          format!("prepared statement \"{name}\" does not exist"),
        ))
      },
      |prepared| Ok(prepared.param_oid_li.len()),
    )?;
    if arg_cnt != expected_cnt {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_SYNTAX_ERROR,
          format!("wrong number of parameters for prepared statement \"{name}\""),
        )
        .with_detail(format!(
          "Expected {expected_cnt} parameters but got {arg_cnt}."
        )),
      ));
    }
    let arg_datum_li = if arg_cnt == 0 {
      Vec::new()
    } else {
      let evaluated = Box::pin(self.dispatch(DispatchReq {
        sql: &arg_sql,
        budget,
        abort,
        max_row: None,
        param_li: Vec::new(),
        result_fmt_li: &[],
      }))
      .await;
      if let Err(diag) = evaluated {
        self.reset_output();
        return Err(diag);
      }
      self.take_eval_output()
    };
    let mut catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let mut entry = match self.prepared_entry(&name, &catalog) {
      Ok(entry) => entry,
      Err(diag) if self.stale_bind_retry(&diag) => {
        catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
        self.prepared_entry(&name, &catalog)?
      }
      Err(diag) => return Err(diag),
    };
    self.check_read_only_plan(&entry.plan)?;
    let mut param_li = Self::coerce_execute_params(&entry.plan, arg_datum_li)?;
    if let Err(diag) = pinned(|| self.acquire_sql_table_locks(&entry.trimmed_sql, budget)).await {
      if self.txn.state == TransactionStatus::InTransaction {
        let _ = pinned(|| self.abort_statement()).await;
      }
      return self
        .finish_statement_locks(TimeoutBudget::empty(), Err(diag))
        .await;
    }
    let retry_param_li = param_li.clone();
    let mut outcome = self
      .run_plan_cancellable(PlanRunReq {
        sql: &entry.trimmed_sql,
        plan: Rc::clone(&entry.plan),
        point_fast: entry.point_fast.clone(),
        point_update: entry.point_update.clone(),
        col_name_li: Some(Rc::clone(&entry.col_name_li)),
        col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
        col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
        budget,
        abort,
        max_row: None,
        param_li,
        result_fmt_li: &[],
        catalog: Rc::clone(&catalog),
      })
      .await;
    if outcome.is_err() && self.take_stale_schema_retry() {
      catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
      entry = self.prepared_entry(&name, &catalog)?;
      self.check_read_only_plan(&entry.plan)?;
      param_li = Self::coerce_execute_params(&entry.plan, retry_param_li)?;
      self.reset_output();
      outcome = match pinned(|| self.guard_statement_table_locks(budget)).await {
        Ok(()) => {
          self
            .run_plan_cancellable(PlanRunReq {
              sql: &entry.trimmed_sql,
              plan: Rc::clone(&entry.plan),
              point_fast: entry.point_fast.clone(),
              point_update: entry.point_update.clone(),
              col_name_li: Some(Rc::clone(&entry.col_name_li)),
              col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
              col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
              budget,
              abort,
              max_row: None,
              param_li,
              result_fmt_li: &[],
              catalog,
            })
            .await
        }
        Err(diag) => Err(diag),
      };
    }
    self.finish_statement_locks(budget, outcome).await
  }

  /// Drops the named portal entries and any streaming cursors they hold.
  async fn close_portal_li(&mut self, portal_key_li: Vec<String>) {
    let mut drop_budget = None;
    for key in portal_key_li {
      if let Some(mut removed) = self.plan.portal.remove(&key)
        && let Some(stream) = removed.stream.take()
      {
        if !stream.explicit {
          drop_budget = Some(stream.budget);
        }
        drop(stream);
      }
    }
    if let Some(budget) = drop_budget
      && !self.txn.explicit
      && self.txn.state == TransactionStatus::Idle
    {
      self.discard_idle_txn(budget).await;
    }
  }

  /// Removes one or all SQL `PREPARE` entries from the session.
  pub(super) async fn exec_sql_deallocate(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
  ) -> PgResult<()> {
    let Stmt::Deallocate(deallocate) = parsed.stmt(stmt_id) else {
      return Err(internal("statement is not DEALLOCATE"));
    };
    let portal_key_li = match deallocate.name {
      Some(list) => {
        let name = dotted_ident_name(&parsed.arena, list)
          .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "invalid prepared statement name"))?;
        if !self
          .plan
          .prepared
          .get(&name)
          .is_some_and(|prepared| prepared.from_sql)
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_PREPARED,
            format!("prepared statement \"{name}\" does not exist"),
          ));
        }
        self.plan.prepared.remove(&name);
        self
          .plan
          .portal
          .iter()
          .filter(|(_, portal)| portal.stmt == name)
          .map(|(key, _)| key.clone())
          .collect()
      }
      None => {
        let portal_key_li = self
          .plan
          .portal
          .iter()
          .filter(|(_, portal)| {
            self
              .plan
              .prepared
              .get(&portal.stmt)
              .is_some_and(|prepared| prepared.from_sql)
          })
          .map(|(key, _)| key.clone())
          .collect();
        self.plan.prepared.retain(|_, prepared| !prepared.from_sql);
        portal_key_li
      }
    };
    self.close_portal_li(portal_key_li).await;
    self.output.out_tag = String::from("DEALLOCATE");
    Ok(())
  }
}
