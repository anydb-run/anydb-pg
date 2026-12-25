//! `RoutineHostSpi` implementation and SET CONSTRAINTS detection.

use anydb_base::cold_pin;

use super::*;

impl<B: KvStore + Clone + 'static> RoutineHostSpi for EmbedRoutineHost<B> {
  type Cursor = EmbedCursor<B>;
  type Plan = EmbedPlanHandle;

  #[inline(never)]
  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    cold_pin(|| self.ensure_live_catalog())
      .await
      .map_err(vm_error)?;
    self.prepare_handle(sql).map_err(vm_error)
  }

  fn plan_valid(&self, plan: &Self::Plan) -> bool {
    self.has_valid_plan(plan)
  }

  #[inline(never)]
  async fn exec_plan(&mut self, plan: &Self::Plan, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    cold_pin(|| self.ensure_live_catalog())
      .await
      .map_err(vm_error)?;
    loop {
      let res = match self.lookup_handle(plan) {
        Some(CachedPlanKind::Bound(bound)) => {
          cold_pin(|| self.execute_bound(bound, arg_li.to_vec())).await
        }
        Some(CachedPlanKind::SqlText(sql)) => cold_pin(|| self.execute_sql(&sql, arg_li)).await,
        None => Err(PlError::raise("XX000", "unknown prepared plan")),
      };
      match res {
        Ok(outcome) => return Ok(u64::try_from(outcome.row_count()).unwrap_or(u64::MAX)),
        Err(PlError::SequenceRefill) => cold_pin(|| self.refill_sequence_pending())
          .await
          .map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  #[inline(never)]
  async fn open_cursor_plan(
    &mut self,
    plan: Self::Plan,
    arg_li: &[OwnedDatum],
  ) -> VmResult<Self::Cursor> {
    cold_pin(|| self.ensure_live_catalog())
      .await
      .map_err(vm_error)?;
    loop {
      let res = match self.lookup_handle(&plan) {
        Some(CachedPlanKind::Bound(bound)) => {
          cold_pin(|| self.open_cursor_for_plan(bound, arg_li.to_vec())).await
        }
        Some(CachedPlanKind::SqlText(sql)) => {
          cold_pin(|| self.open_query_cursor(&sql, arg_li)).await
        }
        None => Err(PlError::raise("XX000", "unknown prepared plan")),
      };
      match res {
        Ok(cursor) => return Ok(cursor),
        Err(PlError::SequenceRefill) => cold_pin(|| self.refill_sequence_pending())
          .await
          .map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  #[inline(never)]
  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    loop {
      match cold_pin(|| self.execute_sql(sql, arg_li)).await {
        Ok(outcome) => return Ok(u64::try_from(outcome.row_count()).unwrap_or(u64::MAX)),
        Err(PlError::SequenceRefill) => cold_pin(|| self.refill_sequence_pending())
          .await
          .map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  #[inline(never)]
  async fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    loop {
      match cold_pin(|| self.open_query_cursor(sql, arg_li)).await {
        Ok(cursor) => return Ok(cursor),
        Err(PlError::SequenceRefill) => cold_pin(|| self.refill_sequence_pending())
          .await
          .map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  #[inline(never)]
  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    loop {
      match cold_pin(|| self.eval_op(op, arg_li)).await {
        Ok(val) => return Ok(val),
        Err(PlError::SequenceRefill) => cold_pin(|| self.refill_sequence_pending())
          .await
          .map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  #[inline(never)]
  async fn push_savepoint(&mut self) -> VmResult<()> {
    cold_pin(|| self.push_live_sp()).await.map_err(vm_error)
  }

  #[inline(never)]
  async fn release_savepoint(&mut self) -> VmResult<()> {
    cold_pin(|| self.release_live_sp()).await.map_err(vm_error)
  }

  #[inline(never)]
  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    cold_pin(|| self.rollback_live_sp()).await.map_err(vm_error)
  }

  fn savepoint_depth(&self) -> usize {
    self.sp_depth()
  }

  #[inline(never)]
  async fn commit(&mut self) -> VmResult<()> {
    cold_pin(|| self.commit_live_txn()).await.map_err(vm_error)
  }

  #[inline(never)]
  async fn rollback(&mut self) -> VmResult<()> {
    cold_pin(|| self.rollback_live_txn())
      .await
      .map_err(vm_error)
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> VmResult<()> {
    let level = anydb_pg_plpgsql::notice_level(diagnostic.sqlstate.to_string().as_str());
    self
      .notice_li
      .borrow_mut()
      .push((level, diagnostic.message.as_str().to_owned()));
    Ok(())
  }

  async fn checkpoint(&mut self) -> VmResult<()> {
    if self.abort.is_aborted() {
      return Err(vm_error(PlError::raise(
        "57014",
        "canceling statement due to user request",
      )));
    }
    if let Some(kind) = self.budget.expired_kind(Instant::now()) {
      return Err(vm_error(PlError::raise(kind.sqlstate(), kind.message())));
    }
    // A long PL loop runs entirely on one core, so hand the scheduler a slice
    // boundary instead of freezing sibling OLTP traffic.
    if hio::need_preempt() {
      hio::maybe_yield().await;
    }
    Ok(())
  }
}

fn skip_leading_sql_comments(mut sql: &str) -> &str {
  loop {
    sql = sql.trim_start();
    if let Some(rest) = sql.strip_prefix("--") {
      sql = match rest.find('\n') {
        Some(pos) => &rest[pos + 1..],
        None => "",
      };
      continue;
    }
    if sql.starts_with("/*") {
      let bytes = sql.as_bytes();
      let (mut pos, mut depth) = (2_usize, 1_usize);
      while pos < bytes.len() && depth > 0 {
        if bytes[pos] == b'/' && bytes.get(pos + 1) == Some(&b'*') {
          depth += 1;
          pos += 2;
        } else if bytes[pos] == b'*' && bytes.get(pos + 1) == Some(&b'/') {
          depth -= 1;
          pos += 2;
        } else {
          pos += 1;
        }
      }
      sql = &sql[pos..];
      continue;
    }
    return sql;
  }
}

pub(super) fn is_set_constraints_sql(sql: &str) -> bool {
  let trimmed = skip_leading_sql_comments(sql);
  let Some(prefix) = trimmed.get(..3) else {
    return false;
  };
  if !prefix.eq_ignore_ascii_case("set")
    || !trimmed
      .as_bytes()
      .get(3)
      .is_some_and(u8::is_ascii_whitespace)
  {
    return false;
  }
  let after_set = skip_leading_sql_comments(&trimmed[3..]);
  if !after_set
    .get(..11)
    .is_some_and(|kw| kw.eq_ignore_ascii_case("constraints"))
    || !after_set
      .as_bytes()
      .get(11)
      .is_some_and(u8::is_ascii_whitespace)
  {
    return false;
  }
  matches!(
    parse_pg(sql),
    Ok(parsed) if parsed
      .stmt_li
      .first()
      .is_some_and(|&id| matches!(parsed.stmt(id), PgStmt::SetConstraints(_)))
  )
}
