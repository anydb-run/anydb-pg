//! `RoutineHostSpi` implementation and SET CONSTRAINTS detection.

use super::*;

impl<B: KvClient> RoutineHostSpi for EmbedRoutineHost<B> {
  type Cursor = EmbedCursor<B>;
  type Plan = usize;

  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    self.prepare_sql(sql).map_err(vm_error)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan) -> VmResult<u64> {
    loop {
      match self.execute_plan(*plan, Vec::new()).await {
        Ok(outcome) => return Ok(u64::try_from(outcome.row_count()).unwrap_or(u64::MAX)),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn open_cursor_plan(&mut self, plan: Self::Plan) -> VmResult<Self::Cursor> {
    let Some(bound) = self.plan_li.borrow().get(plan).cloned() else {
      return Err(vm_error(PlError::raise("XX000", "unknown prepared plan")));
    };
    loop {
      match self.execute_bound(bound.clone(), Vec::new()).await {
        Ok(outcome) => return Ok(EmbedCursor::rows(outcome)),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    loop {
      match self.execute_sql(sql, arg_li).await {
        Ok(outcome) => return Ok(u64::try_from(outcome.row_count()).unwrap_or(u64::MAX)),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    loop {
      match self.open_query_cursor(sql, arg_li).await {
        Ok(cursor) => return Ok(cursor),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    loop {
      match self.eval_op(op, arg_li).await {
        Ok(val) => return Ok(val),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn push_savepoint(&mut self) -> VmResult<()> {
    self.push_live_sp().await.map_err(vm_error)
  }

  async fn release_savepoint(&mut self) -> VmResult<()> {
    self.release_live_sp().await.map_err(vm_error)
  }

  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    self.rollback_live_sp().await.map_err(vm_error)
  }

  fn savepoint_depth(&self) -> usize {
    self.sp_depth()
  }

  async fn commit(&mut self) -> VmResult<()> {
    self.commit_live_txn().await.map_err(vm_error)
  }

  async fn rollback(&mut self) -> VmResult<()> {
    self.rollback_live_txn().await.map_err(vm_error)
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
    cpu::checkpoint().map_err(|err| vm_error(PlError::raise(err.sqlstate(), err.to_string())))?;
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

pub(super) fn is_set_constraints_sql(sql: &str) -> bool {
  matches!(
    parse_pg(sql),
    Ok(parsed) if parsed
      .stmt_li
      .first()
      .is_some_and(|&id| matches!(parsed.stmt(id), PgStmt::SetConstraints(_)))
  ) || {
    let trimmed = sql.trim_start();
    trimmed.len() >= 15
      && trimmed[..3].eq_ignore_ascii_case("set")
      && trimmed[3..]
        .trim_start()
        .get(..11)
        .is_some_and(|kw| kw.eq_ignore_ascii_case("constraints"))
  }
}
