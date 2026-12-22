//! Streaming portal execution helpers.

use super::*;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Stores one pulled streaming batch into `self`'s flat output buffers and `PortalCache`.
  fn build_stream_cache(
    &mut self,
    pull: &mut StreamPull,
    meta: StreamOutMeta<'_>,
  ) -> PgResult<PortalCache> {
    if !meta.ty_li.is_empty() {
      self.encode_flat_chunk_li(
        &mut pull.chunk_li,
        meta.name_li,
        meta.ty_li,
        meta.tymod_li,
        meta.fmt_li,
      )?;
    } else {
      self.output.out_row_li.clear();
      self.output.col_tymod_li = None;
      self.output.col_fmt_li.clear();
    }
    let mut cache = self.take_output_cache();
    cache.tag = meta.tag;
    cache.copy_out = None;
    cache.copy_in = None;
    Ok(cache)
  }

  /// Finishes one portal run after [`Self::run_portal`] completes.
  pub(super) async fn finish_portal_run<'s>(
    &'s mut self,
    portal: &str,
    result: PgResult<(usize, usize, bool)>,
  ) -> PgResult<ExecOutput<'s>> {
    self.note_statement_done();
    let (offset, end, suspended) = match result {
      Ok(range) => range,
      Err(diag) => {
        self.plan.active_portal.replace(None);
        return Err(diag);
      }
    };
    let cache = self
      .plan
      .portal
      .get(portal)
      .filter(|p| p.active)
      .and_then(|p| p.cache.as_ref())
      .ok_or_else(|| internal("portal cache is missing"))?;
    self.plan.active_portal.replace(None);
    Ok(cache.to_output_no_col_desc(offset, end, suspended))
  }

  #[cold]
  pub(super) async fn run_portal_existing_stream(
    &mut self,
    portal: &str,
    mut stream: PortalStream<B>,
    max_row: u32,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    let mut pull = match self
      .pull_portal_stream(&mut stream, max_row, budget, abort, true)
      .await
    {
      Ok(pull) => pull,
      Err(diag) => {
        let explicit = stream.explicit;
        drop(stream);
        if explicit {
          self.txn.state = TransactionStatus::FailedTransaction;
        } else {
          self.discard_idle_txn(budget).await;
        }
        if explicit {
          return Err(diag);
        }
        return self
          .finish_autocommit_locks(TimeoutBudget::empty(), Err(diag))
          .await
          .map(|()| false);
      }
    };
    let (col_name_li, col_ty_li, col_tymod_li) = (
      Rc::clone(&stream.col_name_li),
      Rc::clone(&stream.col_ty_li),
      Rc::clone(&stream.col_tymod_li),
    );
    let result_fmt_li = self
      .plan
      .portal
      .get(portal)
      .map_or_else(Vec::new, |bound| bound.result_format_li.clone());
    self.reset_output();
    let suspended = pull.suspended;
    let (tag, kept_stream) = if pull.suspended {
      (String::new(), Some(stream))
    } else {
      let tag = match self.finish_portal_stream(stream).await {
        Ok(tag) => tag,
        Err(diag) => {
          return self
            .finish_autocommit_locks(TimeoutBudget::empty(), Err(diag))
            .await
            .map(|()| false);
        }
      };
      self.finish_autocommit_locks(budget, Ok(())).await?;
      (tag, None)
    };
    let cache_res = self.build_stream_cache(
      &mut pull,
      StreamOutMeta {
        name_li: col_name_li,
        ty_li: col_ty_li,
        tymod_li: col_tymod_li,
        fmt_li: &result_fmt_li,
        tag,
      },
    );
    let built = self.abort_if_in_txn(cache_res).await?;
    diag::check_deadline(budget)?;
    if let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.row_off = 0;
      bound.stream = kept_stream;
      bound.cache = Some(built);
    }
    Ok(suspended)
  }

  #[cold]
  pub(super) async fn bind_portal_miss(
    &mut self,
    portal: &str,
    catalog: &Rc<EmbedCatalog>,
    trimmed_sql: &Rc<str>,
  ) -> PgResult<(
    Rc<CachedPlanEntry>,
    Rc<Vec<String>>,
    Rc<Vec<SqlType>>,
    Rc<Vec<i32>>,
  )> {
    let (stmt_name, cache_param_type_li) = {
      let bound = self
        .plan
        .portal
        .get(portal)
        .filter(|p| p.active)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
      let prepared = self
        .plan
        .prepared
        .get(&bound.stmt)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
      (bound.stmt.clone(), prepared.cache_param_type_li.clone())
    };
    let entry = {
      let bound = self.bind_cached_typed(catalog, trimmed_sql, &cache_param_type_li);
      self.abort_if_in_txn(bound).await?
    };
    let cached_plan = self.make_cached_plan(Rc::clone(&entry));
    let (col_name_li, col_ty_li, col_tymod_li) = (
      Rc::clone(&entry.col_name_li),
      Rc::clone(&entry.col_ty_li),
      Rc::clone(&entry.col_tymod_li),
    );
    if let Some(prepared) = self.plan.prepared.get_mut(&stmt_name) {
      prepared.cached_plan = Some(cached_plan);
      prepared.can_fast_exec = entry.can_fast_exec;
      prepared.col_name_li = Rc::clone(&col_name_li);
      prepared.col_ty_li = Rc::clone(&col_ty_li);
      prepared.col_tymod_li = Rc::clone(&col_tymod_li);
    }
    Ok((entry, col_name_li, col_ty_li, col_tymod_li))
  }

  #[cold]
  pub(super) async fn run_portal_streamed(
    &mut self,
    portal: &str,
    req: PlanRunReq<'_>,
    max_row: u32,
    param_oid_li: &Rc<Vec<u32>>,
  ) -> PgResult<bool> {
    let (trimmed_sql, budget, abort, result_fmt_li) =
      (req.sql, req.budget, req.abort, req.result_fmt_li);
    let stream_res = async {
      let mut stream = self
        .open_portal_stream(PlanRunReq {
          sql: trimmed_sql,
          plan: Rc::clone(&req.plan),
          point_fast: req.point_fast,
          point_update: req.point_update,
          col_name_li: req.col_name_li,
          col_ty_li: req.col_ty_li,
          col_tymod_li: req.col_tymod_li,
          budget,
          abort,
          max_row: (max_row > 0).then_some(max_row as usize),
          param_li: req.param_li,
          result_fmt_li,
          catalog: req.catalog,
        })
        .await?;
      match self
        .pull_portal_stream(&mut stream, max_row, budget, abort, false)
        .await
      {
        Ok(pull) => Ok((stream, pull)),
        Err(diag) => {
          let explicit = stream.explicit;
          drop(stream);
          if explicit {
            self.txn.state = TransactionStatus::FailedTransaction;
          } else {
            self.discard_idle_txn(budget).await;
          }
          Err(diag)
        }
      }
    }
    .await;
    let (stream, mut pull) = match stream_res {
      Ok(ok) => ok,
      Err(diag) => {
        if !self.take_stale_schema_retry() {
          return Err(diag);
        }
        let StaleRebindOut {
          entry,
          param_li,
          catalog,
        } = self
          .rebind_stale_portal(portal, trimmed_sql, param_oid_li, budget)
          .await?;
        let mut retry_stream = self
          .open_portal_stream(PlanRunReq {
            sql: trimmed_sql,
            plan: Rc::clone(&entry.plan),
            point_fast: entry.point_fast.clone(),
            point_update: entry.point_update.clone(),
            col_name_li: Some(Rc::clone(&entry.col_name_li)),
            col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
            col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
            budget,
            abort,
            max_row: (max_row > 0).then_some(max_row as usize),
            param_li,
            result_fmt_li,
            catalog,
          })
          .await?;
        let pull = match self
          .pull_portal_stream(&mut retry_stream, max_row, budget, abort, false)
          .await
        {
          Ok(pull) => pull,
          Err(err) => {
            drop(retry_stream);
            self.discard_idle_txn(budget).await;
            return Err(err);
          }
        };
        (retry_stream, pull)
      }
    };
    let (out_name_li, out_ty_li, out_mod_li) = (
      Rc::clone(&stream.col_name_li),
      Rc::clone(&stream.col_ty_li),
      Rc::clone(&stream.col_tymod_li),
    );
    let suspended = pull.suspended;
    let (tag, kept_stream) = if pull.suspended {
      (String::new(), Some(stream))
    } else {
      (self.finish_portal_stream(stream).await?, None)
    };
    let cache_res = self.build_stream_cache(
      &mut pull,
      StreamOutMeta {
        name_li: out_name_li,
        ty_li: out_ty_li,
        tymod_li: out_mod_li,
        fmt_li: result_fmt_li,
        tag,
      },
    );
    let built = self.abort_if_in_txn(cache_res).await?;
    diag::check_deadline(budget)?;
    if let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.row_off = 0;
      bound.stream = kept_stream;
      bound.cache = Some(built);
    }
    Ok(suspended)
  }
}
