//! copy portion of the active session state machine.

use anydb_pg_proto::CopyOutStep;

use super::*;

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Discards the open `COPY FROM STDIN` stream before clearing its state.
  ///
  /// A cancelled or expired copy must reach the executor, otherwise the open
  /// copy cursor and its staging buffer outlive the front-end state.
  pub(super) async fn abort_copy_in(&mut self) {
    if self.mode.copy_in_extended().is_some() {
      let _ = self.session.copy_in_abort().await;
      self.copy_budget = None;
    }
  }

  /// Handles one frontend frame of an open `COPY FROM STDIN` stream.
  pub(super) async fn handle_copy_in_frame(&mut self, message: FeMessage<'_>) -> Result<Control> {
    let extended = self.mode.copy_in_extended().unwrap_or(false);
    match message {
      FeMessage::CopyData(data) => {
        // The statement budget is frozen when COPY starts. Recomputing it per
        // frame would let a client stream data forever and never time out.
        let budget = self
          .copy_budget
          .unwrap_or_else(|| self.timeout.statement_budget_now());
        let abort = self.cancel.token.clone();
        match timeout::race(
          self.session.copy_in_data(data, budget, &abort),
          budget,
          &abort,
        )
        .await
        {
          timeout::Race::Done(Ok(())) => Ok(Control::Continue),
          timeout::Race::Done(Err(diag)) => self.copy_in_failed(diag, extended).await,
          timeout::Race::Abort => {
            self.abort_copy_in().await;
            if self.shutdown_terminate().await? {
              return Ok(Control::Close);
            }
            self.mark_failed().await;
            self.rearm_cancel();
            encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
            self.sync_txn();
            self.finish_copy_in_error(extended)
          }
          timeout::Race::Timeout(kind) => {
            self.abort_copy_in().await;
            self.registry.abort(self.pid);
            if kind.is_fatal() {
              self.rollback().await;
            } else {
              self.mark_failed().await;
            }
            let diag = timeout::timeout_diag(kind);
            encode::send_diag(&mut self.conn, &diag, timeout::timeout_severity(kind))?;
            if kind.is_fatal() {
              return Ok(Control::Close);
            }
            self.rearm_cancel();
            self.sync_txn();
            self.finish_copy_in_error(extended)
          }
        }
      }
      FeMessage::CopyDone => {
        let budget = self
          .copy_budget
          .unwrap_or_else(|| self.timeout.statement_budget_now());
        let abort = self.cancel.token.clone();
        let raced =
          timeout::race(self.session.copy_in_finish(budget, &abort), budget, &abort).await;
        match raced {
          timeout::Race::Done(Ok(row_cnt)) => {
            self.mode.leave_copy_in(false);
            self.copy_budget = None;
            let tag = format!("COPY {row_cnt}");
            encode::send_command(&mut self.conn, &tag)?;
            self.refresh_timeout();
            self.sync_txn();
            if extended {
              Ok(Control::Continue)
            } else {
              encode::send_ready(&mut self.conn, self.txn)?;
              Ok(Control::StopBatch)
            }
          }
          timeout::Race::Done(Err(diag)) => self.copy_in_failed(diag, extended).await,
          timeout::Race::Abort => {
            self.abort_copy_in().await;
            if self.shutdown_terminate().await? {
              return Ok(Control::Close);
            }
            self.mark_failed().await;
            self.rearm_cancel();
            encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
            self.sync_txn();
            self.finish_copy_in_error(extended)
          }
          timeout::Race::Timeout(kind) => {
            self.abort_copy_in().await;
            self.registry.abort(self.pid);
            if kind.is_fatal() {
              self.rollback().await;
            } else {
              self.mark_failed().await;
            }
            let diag = timeout::timeout_diag(kind);
            encode::send_diag(&mut self.conn, &diag, timeout::timeout_severity(kind))?;
            if kind.is_fatal() {
              return Ok(Control::Close);
            }
            self.rearm_cancel();
            self.sync_txn();
            self.finish_copy_in_error(extended)
          }
        }
      }
      FeMessage::CopyFail { message } => {
        let _ = self.session.copy_in_abort().await;
        self.copy_budget = None;
        self.mark_failed().await;
        let diag = PgDiag::new(
          SQLSTATE_QUERY_CANCELED,
          format!("COPY from stdin failed: {message}"),
        );
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        self.finish_copy_in_error(extended)
      }
      FeMessage::Flush => {
        self.conn.flush().await?;
        Ok(Control::Continue)
      }
      FeMessage::Sync => Ok(Control::Continue),
      FeMessage::Terminate => Ok(Control::Close),
      _ => {
        let diag = PgDiag::new(
          SQLSTATE_PROTOCOL_VIOLATION,
          "unexpected frontend message during COPY FROM STDIN",
        );
        let _ = self.session.copy_in_abort().await;
        self.copy_budget = None;
        if self.txn != TransactionStatus::Idle {
          self.mark_failed().await;
        }
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        self.finish_copy_in_error(extended)
      }
    }
  }

  /// Reports one `COPY FROM STDIN` failure and restores the protocol state.
  pub(super) async fn copy_in_failed(
    &mut self,
    diag: Box<PgDiag>,
    extended: bool,
  ) -> Result<Control> {
    self.copy_budget = None;
    if self.txn == TransactionStatus::InTransaction {
      self.mark_failed().await;
    }
    encode::send_error(&mut self.conn, &diag)?;
    self.sync_txn();
    self.finish_copy_in_error(extended)
  }

  /// Emits `ReadyForQuery` for a simple query or waits for `Sync` otherwise.
  pub(super) fn finish_copy_in_error(&mut self, extended: bool) -> Result<Control> {
    if extended {
      self.mode.leave_copy_in(true);
      Ok(Control::Continue)
    } else {
      self.mode.leave_copy_in(false);
      encode::send_ready(&mut self.conn, self.txn)?;
      Ok(Control::StopBatch)
    }
  }

  /// Streams the active `COPY TO STDOUT` chunks and emits its terminator.
  pub(super) async fn stream_copy_out(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
    extended: bool,
  ) -> Result<Control> {
    loop {
      match timeout::race(self.session.next_copy_out(budget, abort), budget, abort).await {
        timeout::Race::Done(Ok(CopyOutStep::Chunk(chunk))) => {
          encode::send_be(&mut self.conn, &BeMessage::CopyData(&chunk))?;
          // A `COPY ... TO STDOUT` consumer expects each chunk promptly; the
          // generic 64 KiB batch threshold would stall small streams.
          self.conn.flush().await?;
        }
        timeout::Race::Done(Ok(CopyOutStep::Done(tag))) => {
          encode::send_copy_out_end(&mut self.conn, &tag)?;
          return Ok(Control::Continue);
        }
        timeout::Race::Done(Err(diag)) => {
          encode::send_error(&mut self.conn, &diag)?;
          self.sync_txn();
          return self.copy_out_failed(extended);
        }
        timeout::Race::Abort => {
          if self.shutdown_terminate().await? {
            return Ok(Control::Close);
          }
          self.mark_failed().await;
          self.rearm_cancel();
          encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
          self.sync_txn();
          return self.copy_out_failed(extended);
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
          return self.copy_out_failed(extended);
        }
      }
    }
  }

  /// Ends a failed `COPY TO STDOUT` with the recovery of its protocol.
  ///
  /// A simple query sends `ReadyForQuery` itself; an extended pipeline must
  /// discard every later frame until the client sends `Sync`.
  pub(super) fn copy_out_failed(&mut self, extended: bool) -> Result<Control> {
    if extended {
      self.mode.arm_skip();
      Ok(Control::Continue)
    } else {
      Ok(Control::StopBatch)
    }
  }
}
