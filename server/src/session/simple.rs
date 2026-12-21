//! query portion of the active session state machine.

use anydb_pg_proto::{SimpleStreamChunk, SimpleStreamStart};

use super::*;

/// Outcome of opening the implicit transaction of a simple batch.
enum BatchStart {
  /// The transaction was opened and the batch may run.
  Started,
  /// The failure was reported and the simple query must stop.
  Stop,
  /// A fatal timeout requires closing the connection.
  Close,
}

impl<S: SqlSessionSpi + WireCpuSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Executes one `SimpleQuery` message.
  pub(super) async fn simple_query(&mut self, sql: &str) -> Result<Control> {
    let sync = self.mode.take_sync();
    if sync.batch {
      if let Err(diag) = self.session.sync(sync.commit).await {
        encode::send_error(&mut self.conn, &diag)?;
      }
      self.sync_txn();
    }
    let mut split = query::SimpleSplitter::new(sql);
    let first = match split.next_fragment() {
      Ok(frag) => frag,
      Err(diag) => return self.split_error(diag).await,
    };
    let Some(first) = first else {
      encode::send_be(&mut self.conn, &BeMessage::EmptyQueryResponse)?;
      self.sync_txn();
      encode::send_ready(&mut self.conn, self.txn)?;
      return Ok(Control::StopBatch);
    };
    // One lookahead distinguishes a lone replication command without parsing
    // the rest of a long multi-statement batch up front.
    let second = match split.next_fragment() {
      Ok(frag) => frag,
      Err(diag) => return self.split_error(diag).await,
    };
    if second.is_none() && self.repl.is_some() && R::is_repl_cmd(first.text) {
      let control = pinned(|| self.repl_query(first.text)).await?;
      if matches!(control, Control::Close) {
        return Ok(Control::Close);
      }
      self.sync_txn();
      encode::send_ready(&mut self.conn, self.txn)?;
      return Ok(Control::StopBatch);
    }
    let multi = second.is_some();
    let mut batch_possible = multi && self.txn == TransactionStatus::Idle;
    let mut batch_open = false;
    let mut commit = true;
    let mut pending = Some(first);
    let mut lookahead = second;
    while let Some(frag) = pending.take() {
      let eligible = self.batch_eligible(frag);
      if batch_open && !eligible {
        // A later transaction-control, COPY or GUC statement ends the implicit
        // prefix transaction before it runs, matching a non-batched query.
        if let Err(diag) = self.session.end_simple_batch(true).await {
          encode::send_error(&mut self.conn, &diag)?;
          self.sync_txn();
          encode::send_ready(&mut self.conn, self.txn)?;
          return Ok(Control::StopBatch);
        }
        batch_open = false;
        batch_possible = false;
      } else if !batch_open && batch_possible {
        if !eligible {
          batch_possible = false;
        } else {
          match self.open_simple_batch().await? {
            BatchStart::Started => batch_open = true,
            BatchStart::Stop => return Ok(Control::StopBatch),
            BatchStart::Close => return Ok(Control::Close),
          }
        }
      }
      match self.run_fragment(frag.text, frag.char_base).await? {
        Control::Continue => {}
        Control::StopBatch => {
          commit = false;
          break;
        }
        Control::Close => {
          if batch_open && let Err(diag) = self.session.end_simple_batch(false).await {
            log::debug!("anydb_pg_server: simple batch rollback failed: {diag:?}");
          }
          return Ok(Control::Close);
        }
      }
      if self.mode.copy_in_extended().is_some() {
        return Ok(Control::StopBatch);
      }
      pending = match lookahead.take() {
        Some(frag) => Some(frag),
        None => match split.next_fragment() {
          Ok(frag) => frag,
          Err(diag) => {
            if batch_open && let Err(err) = self.session.end_simple_batch(false).await {
              log::debug!("anydb_pg_server: simple batch rollback failed: {err:?}");
            }
            return self.split_error(diag).await;
          }
        },
      };
      if pending.is_none() {
        break;
      }
    }
    if self.mode.copy_in_extended().is_some() {
      return Ok(Control::StopBatch);
    }
    if batch_open && let Err(diag) = self.session.end_simple_batch(commit).await {
      encode::send_error(&mut self.conn, &diag)?;
    }
    self.sync_txn();
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Whether a fragment may share the implicit transaction of a simple batch.
  fn batch_eligible(&self, frag: query::Fragment<'_>) -> bool {
    sql_is_batchable(frag.text)
      && !(self.repl.is_some() && R::is_repl_cmd(frag.text))
      && guc::detect_guc_cmd(frag.text).is_none()
  }

  /// Reports a splitting failure before any fragment of the query ran.
  async fn split_error(&mut self, diag: Box<PgDiag>) -> Result<Control> {
    if self.txn != TransactionStatus::Idle {
      self.mark_failed().await;
    }
    encode::send_error(&mut self.conn, &diag)?;
    self.sync_txn();
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Opens the implicit transaction that carries a multi-statement batch.
  async fn open_simple_batch(&mut self) -> Result<BatchStart> {
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    match timeout::race(
      self.session.begin_simple_batch(budget, &abort),
      budget,
      &abort,
    )
    .await
    {
      timeout::Race::Done(Ok(())) => Ok(BatchStart::Started),
      timeout::Race::Done(Err(diag)) => {
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        encode::send_ready(&mut self.conn, self.txn)?;
        Ok(BatchStart::Stop)
      }
      timeout::Race::Abort => {
        if self.shutdown_terminate().await? {
          return Ok(BatchStart::Close);
        }
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.sync_txn();
        encode::send_ready(&mut self.conn, self.txn)?;
        Ok(BatchStart::Stop)
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        if kind.is_fatal() {
          self.rollback().await;
          encode::send_diag(
            &mut self.conn,
            &timeout::timeout_diag(kind),
            timeout::timeout_severity(kind),
          )?;
          return Ok(BatchStart::Close);
        }
        self.mark_failed().await;
        encode::send_diag(
          &mut self.conn,
          &timeout::timeout_diag(kind),
          timeout::timeout_severity(kind),
        )?;
        self.rearm_cancel();
        self.sync_txn();
        encode::send_ready(&mut self.conn, self.txn)?;
        Ok(BatchStart::Stop)
      }
    }
  }

  /// Runs one fragment of a simple query.
  pub(super) async fn run_fragment(&mut self, sql: &str, char_base: u32) -> Result<Control> {
    // A failed transaction must reach the executor so it answers `25P02`
    // instead of the front end silently applying a server-owned GUC.
    if self.txn != TransactionStatus::FailedTransaction
      && let Some(cmd) = guc::detect_guc_cmd(sql)
    {
      return self.apply_guc(cmd).await;
    }
    if let Some(_snapshot) = query::set_transaction_snapshot(sql)
      && self.txn == TransactionStatus::Idle
    {
      let diag = PgDiag::new(
        SQLSTATE_ACTIVE_SQL_TXN,
        "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
      )
      .with_hint("Start a transaction block with BEGIN first.");
      encode::send_error(&mut self.conn, &diag)?;
      self.sync_txn();
      return Ok(Control::StopBatch);
    }
    if self.repl.is_some() && R::is_repl_cmd(sql) {
      return pinned(|| self.repl_query(sql)).await;
    }
    // PostgreSQL warns when `SET LOCAL` runs outside a transaction block. The
    // executor still treats it as a no-op.
    if is_set_local(sql) && self.session.txn_status() == TransactionStatus::Idle {
      encode::send_diag(
        &mut self.conn,
        &PgDiag::new("25P01", "SET LOCAL can only be used in transaction blocks"),
        Severity::Warning,
      )?;
    }
    self.run_statement(sql, char_base).await
  }

  /// Runs one SQL statement through the executor, streaming large row sets chunk by chunk.
  pub(super) async fn run_statement(&mut self, sql: &str, char_base: u32) -> Result<Control> {
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      self.session.execute_simple_stream(sql, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(SimpleStreamStart::Buffered(out_li))) => {
        let mut copy_out = false;
        let mut syncs_guc = false;
        for out in &out_li {
          syncs_guc |= output_syncs_guc(out);
          encode::send_output(&mut self.conn, out).await?;
          match out {
            ExecOutput::CopyIn { .. } => {
              self.mode.enter_copy_in(false);
              self.copy_budget = Some(budget);
              self.conn.flush().await?;
              self.refresh_timeout();
              self.sync_txn();
              return Ok(Control::StopBatch);
            }
            ExecOutput::CopyOut(_) => copy_out = true,
            ExecOutput::RowSet(_) | ExecOutput::Command { .. } => {}
          }
        }
        drop(out_li);
        if syncs_guc {
          self.sync_guc_from_session()?;
        }
        if copy_out {
          let control = self.stream_copy_out(budget, &abort, false).await?;
          self.refresh_timeout();
          self.sync_txn();
          return Ok(control);
        }
        self.refresh_timeout();
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Done(Ok(SimpleStreamStart::Streaming {
        col_li,
        first_row_li,
      })) => {
        let sent_head = encode::send_row_description(&mut self.conn, &col_li);
        drop(col_li);
        if let Err(err) = sent_head {
          drop(first_row_li);
          self.session.abort_simple_stream().await;
          return Err(err);
        }
        let sent_first = encode::send_row_stream(&mut self.conn, &first_row_li).await;
        drop(first_row_li);
        if let Err(err) = sent_first {
          self.session.abort_simple_stream().await;
          return Err(err);
        }
        self.stream_simple_tail(budget, &abort, char_base).await
      }
      timeout::Race::Done(Err(diag)) => {
        // During shutdown the executor's cooperative cancellation is reported
        // as the administrator FATAL, not as an ordinary query error.
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        // The executor may surface a cancel as an ordinary error instead of
        // the raced abort; disarm the token so the next read is not mistaken
        // for a terminate and the connection stays open.
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &query::offset_diag(*diag, char_base))?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Abort => {
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        if kind.is_fatal() {
          self.rollback().await;
        } else {
          self.mark_failed().await;
        }
        encode::send_diag(
          &mut self.conn,
          &timeout::timeout_diag(kind),
          timeout::timeout_severity(kind),
        )?;
        if kind.is_fatal() {
          return Ok(Control::Close);
        }
        self.rearm_cancel();
        self.sync_txn();
        Ok(Control::StopBatch)
      }
    }
  }

  /// Drains remaining chunks of an active simple-query stream.
  ///
  /// Any mid-stream failure aborts the server-side stream and emits a PG v3
  /// `ErrorResponse` after the already transmitted `DataRow` frames.
  async fn stream_simple_tail(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
    char_base: u32,
  ) -> Result<Control> {
    loop {
      let raced = timeout::race(
        self.session.next_simple_chunk(budget, abort),
        budget,
        abort,
      )
      .await;
      match raced {
        timeout::Race::Done(Ok(SimpleStreamChunk::Rows(row_li))) => {
          let sent = encode::send_row_stream(&mut self.conn, &row_li).await;
          drop(row_li);
          if let Err(err) = sent {
            self.session.abort_simple_stream().await;
            return Err(err);
          }
        }
        timeout::Race::Done(Ok(SimpleStreamChunk::End { row_li, cmd_tag })) => {
          let sent_rows = encode::send_row_stream(&mut self.conn, &row_li).await;
          let sent_cmd = sent_rows.and_then(|()| encode::send_command(&mut self.conn, &cmd_tag));
          drop(row_li);
          drop(cmd_tag);
          sent_cmd?;
          self.sync_guc_from_session()?;
          self.refresh_timeout();
          self.sync_txn();
          return Ok(Control::Continue);
        }
        timeout::Race::Done(Err(diag)) => {
          self.session.abort_simple_stream().await;
          if self.shutdown_terminate().await? {
            return Ok(Control::Close);
          }
          self.rearm_cancel();
          encode::send_error(&mut self.conn, &query::offset_diag(*diag, char_base))?;
          self.sync_txn();
          return Ok(Control::StopBatch);
        }
        timeout::Race::Abort => {
          self.session.abort_simple_stream().await;
          if self.shutdown_terminate().await? {
            return Ok(Control::Close);
          }
          self.mark_failed().await;
          self.rearm_cancel();
          encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
          self.sync_txn();
          return Ok(Control::StopBatch);
        }
        timeout::Race::Timeout(kind) => {
          self.session.abort_simple_stream().await;
          self.registry.abort(self.pid);
          if kind.is_fatal() {
            self.rollback().await;
          } else {
            self.mark_failed().await;
          }
          encode::send_diag(
            &mut self.conn,
            &timeout::timeout_diag(kind),
            timeout::timeout_severity(kind),
          )?;
          if kind.is_fatal() {
            return Ok(Control::Close);
          }
          self.rearm_cancel();
          self.sync_txn();
          return Ok(Control::StopBatch);
        }
      }
    }
  }

  /// Applies a server-owned GUC command.
  pub(super) async fn apply_guc(&mut self, cmd: GucCmd) -> Result<Control> {
    match cmd {
      GucCmd::Show => self.send_show_guc()?,
      GucCmd::Set(value) => {
        let text = if value { GUC_ON } else { GUC_OFF };
        if let Err(diag) = self.session.set_guc(ON_CONFLICT_DEFER_AUTOID, text).await {
          if self.txn != TransactionStatus::Idle {
            self.mark_failed().await;
            self.sync_txn();
          }
          encode::send_error(&mut self.conn, &diag)?;
          return Ok(Control::StopBatch);
        }
        guc::set_defer_autoid(&mut self.guc, value);
        self.refresh_timeout();
        encode::send_command(&mut self.conn, cmd.tag())?;
      }
      GucCmd::Reset => {
        if let Err(diag) = self.session.set_guc(ON_CONFLICT_DEFER_AUTOID, GUC_ON).await {
          if self.txn != TransactionStatus::Idle {
            self.mark_failed().await;
            self.sync_txn();
          }
          encode::send_error(&mut self.conn, &diag)?;
          return Ok(Control::StopBatch);
        }
        guc::reset_defer_autoid(&mut self.guc);
        self.refresh_timeout();
        encode::send_command(&mut self.conn, cmd.tag())?;
      }
    }
    Ok(Control::Continue)
  }

  /// Replies to `SHOW anydb.on_conflict_defer_autoid`.
  pub(super) fn send_show_guc(&mut self) -> Result<()> {
    let field = FieldDescription::new(ON_CONFLICT_DEFER_AUTOID, SqlType::Text, FormatCode::Text);
    encode::send_row_description(&mut self.conn, slice::from_ref(&field))?;
    let value = guc::defer_autoid_text(&self.guc);
    let field_li = [Some(value.as_bytes())];
    let row: DataRowFieldList<'_> = Cow::Borrowed(&field_li);
    encode::send_row_list(&mut self.conn, slice::from_ref(&row))?;
    encode::send_command(&mut self.conn, GucCmd::Show.tag())
  }
}
