//! Prepared statement parsing and plan cache binding.

use super::{super::plan_cache::param_type_li_from_oid_li, *};

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn parse_inner(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
    }
    if !self.plan.prepared.contains_key(name) && self.plan.prepared.len() >= PREPARED_CAP {
      return Err(pg_error(
        "54000",
        "too many prepared statements in this session",
      ));
    }
    self.sync_plugin_scope();
    let raw_oid_li: Vec<u32> = param_oid_li.iter().map(|oid| oid.get()).collect();
    let param_oid_li = raw_oid_li.as_slice();
    let stripped = strip_comment(sql);
    let text = stripped.trim().trim_end_matches(';').trim();
    // Decide once, at prepare time, whether execution must refresh the cluster
    // view; every later `Execute` reuses the flag instead of rescanning the SQL.
    let needs_cluster_view = Self::needs_cluster_view(text);
    self
      .engine
      .ensure_db_loaded(self.identity.auth.org_id, self.identity.auth.db_id, timeout)
      .await
      .map_err(store_diag)?;
    let normalized = normalize_sql(text);
    let (key_sql, param_type_li) = if normalized.text == text {
      (text, param_type_li_from_oid_li(param_oid_li))
    } else {
      (text, Vec::new())
    };
    cpu::checkpoint().map_err(diag::cpu_diag)?;
    if let Some(entry) = self.lookup_plan_cache(key_sql, &param_type_li) {
      let merged_param_oid_li = merge_param_oid_li(param_oid_li, &entry.inferred_param_li);
      let cached_plan = Some(self.make_cached_plan(Rc::clone(&entry)));
      if let Some(slot) = self.plan.prepared.get_mut(name) {
        slot.trimmed_sql = Rc::clone(&entry.trimmed_sql);
        slot.can_fast_exec = entry.can_fast_exec;
        slot.from_sql = false;
        slot.needs_cluster_view = needs_cluster_view;
        slot.param_oid_li = merged_param_oid_li;
        slot.cache_param_type_li = param_type_li;
        slot.col_name_li = Rc::clone(&entry.col_name_li);
        slot.col_ty_li = Rc::clone(&entry.col_ty_li);
        slot.col_tymod_li = Rc::clone(&entry.col_tymod_li);
        slot.cached_plan = cached_plan;
      } else {
        self.plan.prepared.insert(
          name.to_owned(),
          Prepared {
            trimmed_sql: Rc::clone(&entry.trimmed_sql),
            can_fast_exec: entry.can_fast_exec,
            from_sql: false,
            needs_cluster_view,
            param_oid_li: merged_param_oid_li,
            cache_param_type_li: param_type_li,
            col_name_li: Rc::clone(&entry.col_name_li),
            col_ty_li: Rc::clone(&entry.col_ty_li),
            col_tymod_li: Rc::clone(&entry.col_tymod_li),
            cached_plan,
          },
        );
      }
      return Ok(());
    }

    let parsed_stmt = if text.is_empty() {
      None
    } else {
      Some(parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?)
    };
    let is_query_or_dml = parsed_stmt.as_ref().is_some_and(|parsed| {
      parsed.stmt_li.first().is_some_and(|&stmt_id| {
        matches!(
          parsed.stmt(stmt_id),
          Stmt::Select(_)
            | Stmt::Insert(_)
            | Stmt::Update(_)
            | Stmt::Delete(_)
            | Stmt::Merge(_)
            | Stmt::Copy(_)
        )
      })
    });
    if let Some(parsed) = parsed_stmt.as_ref()
      && let Some(&stmt_id) = parsed.stmt_li.first()
      && let Some(desc) = self.describe_admin_stmt(parsed, stmt_id)?
    {
      let inferred = Rc::new(desc.param_oid_li);
      let tymod_li = Rc::new(vec![-1; desc.col_ty_li.len()]);
      let slot = Prepared {
        trimmed_sql: Rc::from(text),
        can_fast_exec: false,
        from_sql: false,
        needs_cluster_view,
        param_oid_li: merge_param_oid_li(param_oid_li, &inferred),
        cache_param_type_li: Vec::new(),
        col_name_li: Rc::new(desc.col_name_li),
        col_ty_li: Rc::new(desc.col_ty_li),
        col_tymod_li: tymod_li,
        cached_plan: None,
      };
      if let Some(existing) = self.plan.prepared.get_mut(name) {
        *existing = slot;
      } else {
        self.plan.prepared.insert(name.to_owned(), slot);
      }
      return Ok(());
    }
    let mut catalog = self.catalog_snapshot(timeout).await?;
    if let Some(desc) = self.pl_select_describe(text) {
      self.store_pl_select_prepared(name, text, needs_cluster_view, param_oid_li, desc);
      return Ok(());
    }
    let mut bind_res = self.bind_cached_typed(&catalog, key_sql, &param_type_li);
    // A plan cached before a remote DDL can name a dropped or newly created
    // object (including routines). The shared recovery marks the scope stale,
    // reloads it atomically and re-resolves the statement once.
    if let Err(diag) = &bind_res
      && self.stale_bind_retry(diag)
    {
      let undefined_function = diag.sqlstate == SQLSTATE_UNDEFINED_FUNCTION;
      catalog = self.refresh_stale_catalog(timeout).await?;
      if undefined_function && let Some(desc) = self.pl_select_describe(text) {
        self.store_pl_select_prepared(name, text, needs_cluster_view, param_oid_li, desc);
        return Ok(());
      }
      bind_res = self.bind_cached_typed(&catalog, key_sql, &param_type_li);
    }
    let (
      trimmed_sql,
      col_name_li,
      col_ty_li,
      col_tymod_li,
      inferred_param_li,
      can_fast_exec,
      cached_plan,
    ) = match bind_res {
      Ok(entry) => {
        let cached = Some(self.make_cached_plan(Rc::clone(&entry)));
        (
          Rc::clone(&entry.trimmed_sql),
          Rc::clone(&entry.col_name_li),
          Rc::clone(&entry.col_ty_li),
          Rc::clone(&entry.col_tymod_li),
          Rc::clone(&entry.inferred_param_li),
          entry.can_fast_exec,
          cached,
        )
      }
      Err(diag) if is_query_or_dml => return Err(diag),
      Err(_) => (
        Rc::from(text),
        Rc::new(Vec::new()),
        Rc::new(Vec::new()),
        Rc::new(Vec::new()),
        Rc::new(Vec::new()),
        false,
        None,
      ),
    };
    cpu::checkpoint().map_err(diag::cpu_diag)?;
    let merged_param_oid_li = merge_param_oid_li(param_oid_li, &inferred_param_li);
    if let Some(slot) = self.plan.prepared.get_mut(name) {
      slot.trimmed_sql = trimmed_sql;
      slot.can_fast_exec = can_fast_exec;
      slot.from_sql = false;
      slot.needs_cluster_view = needs_cluster_view;
      slot.param_oid_li = merged_param_oid_li;
      slot.cache_param_type_li = param_type_li;
      slot.col_name_li = col_name_li;
      slot.col_ty_li = col_ty_li;
      slot.col_tymod_li = col_tymod_li;
      slot.cached_plan = cached_plan;
    } else {
      self.plan.prepared.insert(
        name.to_owned(),
        Prepared {
          trimmed_sql,
          can_fast_exec,
          from_sql: false,
          needs_cluster_view,
          param_oid_li: merged_param_oid_li,
          cache_param_type_li: param_type_li,
          col_name_li,
          col_ty_li,
          col_tymod_li,
          cached_plan,
        },
      );
    }
    Ok(())
  }
}
