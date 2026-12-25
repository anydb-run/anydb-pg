//! repl portion of the active session state machine.

use core::{future::poll_fn, task::Poll};

use super::*;

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Runs one replication command.
  pub(super) async fn repl_query(&mut self, sql: &str) -> Result<Control> {
    let Some(mut repl) = self.repl.take() else {
      let diag = PgDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "replication handler is not available",
      );
      encode::send_error(&mut self.conn, &diag)?;
      return Ok(Control::StopBatch);
    };
    match self.repl_command(&mut repl, sql).await {
      Ok(control) => {
        self.repl = Some(repl);
        Ok(control)
      }
      Err(err) => {
        // An early transport or encoding failure must still release the
        // temporary slots owned by this connection instead of leaking them
        // until their cluster-wide lease TTL expires.
        repl.cleanup().await;
        Err(err)
      }
    }
  }

  /// Runs the command against one detached replication handler.
  async fn repl_command(&mut self, repl: &mut R, sql: &str) -> Result<Control> {
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      pinned(|| repl.handle_command(&self.auth, sql, budget, &abort)),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(outcome)) => self.repl_outcome(outcome, &abort).await,
      timeout::Race::Done(Err(diag)) => {
        encode::send_error(&mut self.conn, &diag)?;
        Ok(Control::StopBatch)
      }
      timeout::Race::Abort => {
        let _ = self.session.abort_and_rollback().await;
        if self.shutdown_terminate().await? {
          self.sync_txn();
          return Ok(Control::Close);
        }
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        let _ = self.session.abort_and_rollback().await;
        encode::send_diag(
          &mut self.conn,
          &timeout::timeout_diag(kind),
          timeout::timeout_severity(kind),
        )?;
        self.sync_txn();
        if kind.is_fatal() {
          Ok(Control::Close)
        } else {
          self.rearm_cancel();
          Ok(Control::StopBatch)
        }
      }
    }
  }

  /// Encodes one replication command result.
  pub(super) async fn repl_outcome<'s>(
    &mut self,
    outcome: ReplOutcome<'s, R::Stream>,
    abort: &AbortToken,
  ) -> Result<Control> {
    match outcome {
      ReplOutcome::Done { tag } => {
        encode::send_command(&mut self.conn, tag)?;
        Ok(Control::Continue)
      }
      ReplOutcome::RowSet {
        col_li,
        row_li,
        tag,
      } => {
        encode::send_row_description(&mut self.conn, &col_li)?;
        encode::send_row_list(&mut self.conn, &row_li)?;
        encode::send_command(&mut self.conn, tag)?;
        Ok(Control::Continue)
      }
      ReplOutcome::Stream(mut stream) => {
        if abort.is_aborted() {
          // The stream acquired its replication slot lease together with the
          // outcome; a session cancelled before the copy loop starts must
          // release that lease instead of dropping it until its TTL expires.
          let _ = stream.finish(abort).await;
          self.sync_txn();
          return Ok(Control::Close);
        }
        pinned(|| self.stream_loop(&mut stream, abort)).await
      }
    }
  }

  /// Drains one `CopyBoth` replication stream while reading subscriber feedback.
  ///
  /// Outbound frames are flushed before the loop waits for more input, so a
  /// subscriber receives `CopyBothResponse` and small `CopyData` frames without
  /// waiting for the 64 KiB batch threshold.
  ///
  /// The inbound path uses the same receive path as the command loop; mixing
  /// read styles would leave the readiness cache
  /// and the driver window out of step. A frame that is already partially
  /// buffered is drained before the outbound stream is polled again, so a
  /// cancelled read can only have been parked in the readiness wait, never in
  /// the middle of a transfer that `TransferGuard` would poison.
  pub(super) async fn stream_loop(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Control> {
    let result = self.stream_loop_inner(stream, abort).await;
    if result.is_err() {
      // Any transport failure must still release the CDC stream, slot lease and
      // PD safe point.
      let _ = stream.finish(abort).await;
    }
    result
  }

  /// Body of `stream_loop`, split out so every exit runs the `finish` guard.
  pub(super) async fn stream_loop_inner(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Control> {
    let threshold = self.conn.stream.cfg().flush_threshold;
    loop {
      if self.conn.stream.has_buffered_input() {
        if let Some(control) = self.drain_repl_inbound(stream, abort).await? {
          return Ok(control);
        }
        continue;
      }
      enum LoopStep {
        Inbound,
        OutQueued { flush_now: bool },
        OutEnd,
        OutErr(Box<PgDiag>),
        Abort,
      }
      // Probe `stream.next_frame` once without cancelling it on `Pending` so ready
      // `CopyData` frames coalesce up to `flush_threshold`, flushing queued bytes
      // as soon as the outbound stream suspends or the loop waits on the socket.
      let step = {
        let mut next_fut = pin!(stream.next_frame(abort));
        let immediate = poll_fn(|cx| match next_fut.as_mut().poll(cx) {
          Poll::Ready(out) => Poll::Ready(Some(out)),
          Poll::Pending => Poll::Ready(None),
        })
        .await;
        let outcome = match immediate {
          Some(out) => Either::Right(Either::Left(out)),
          None => {
            if self.conn.stream.pending_out() > 0 {
              self.conn.flush().await?;
            }
            let driver_abort = self.driver_abort.clone();
            select(
              self.conn.wait_readable(),
              select(next_fut, select(abort.aborted(), driver_abort.aborted())),
            )
            .await
          }
        };
        match outcome {
          Either::Left(res) => {
            res?;
            LoopStep::Inbound
          }
          Either::Right(Either::Left(Ok(Some(frame)))) => {
            let flush_now = matches!(frame, ReplFrame::CopyBothStart);
            self.send_repl_frame(frame)?;
            LoopStep::OutQueued { flush_now }
          }
          Either::Right(Either::Left(Ok(None))) => LoopStep::OutEnd,
          Either::Right(Either::Left(Err(diag))) => LoopStep::OutErr(diag),
          Either::Right(Either::Right(_)) => LoopStep::Abort,
        }
      };
      match step {
        LoopStep::Inbound => {
          if let Some(control) = self.drain_repl_inbound(stream, abort).await? {
            return Ok(control);
          }
        }
        LoopStep::OutQueued { flush_now } => {
          if flush_now || self.conn.stream.pending_out() >= threshold {
            self.conn.flush().await?;
          }
        }
        LoopStep::OutEnd => {
          if abort.is_aborted() {
            let _ = stream.finish(abort).await;
            return Ok(Control::Close);
          }
          self.finish_copy(stream, abort).await?;
          self.conn.flush().await?;
          return Ok(Control::Continue);
        }
        LoopStep::OutErr(diag) => {
          encode::send_error(&mut self.conn, &diag)?;
          self.conn.flush().await?;
          let _ = stream.finish(abort).await;
          return Ok(Control::StopBatch);
        }
        LoopStep::Abort => {
          let _ = stream.finish(abort).await;
          return Ok(Control::Close);
        }
      }
    }
  }

  /// Drains one inbound frontend frame through the bounded reader and applies it.
  async fn drain_repl_inbound(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Option<Control>> {
    let inbound = match self.read_body_bounded(None, false).await? {
      ReadWait::Frame(true) => self.conn.try_read_buffered_frame()?.map(|frame| {
        self.read_buf.clear();
        self.read_buf.extend_from_slice(frame.body);
        frame.tag
      }),
      ReadWait::Frame(false) => None,
      ReadWait::Deadline | ReadWait::Abort => {
        let _ = stream.finish(abort).await;
        return Ok(Some(Control::Close));
      }
    };
    self.handle_repl_inbound(inbound, stream, abort).await
  }

  /// Applies one inbound frontend frame of a replication stream.
  ///
  /// Returns `Some(control)` when the copy session ends; `None` continues.
  pub(super) async fn handle_repl_inbound(
    &mut self,
    inbound: Option<u8>,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Option<Control>> {
    match inbound {
      Some(b'd') => {
        if let Err(diag) = stream.on_standby_status(&self.read_buf, abort).await {
          encode::send_error(&mut self.conn, &diag)?;
          let _ = stream.finish(abort).await;
          return Ok(Some(Control::StopBatch));
        }
      }
      Some(b'X') => {
        let _ = stream.finish(abort).await;
        return Ok(Some(Control::Close));
      }
      Some(b'c' | b'f') => {
        self.finish_copy(stream, abort).await?;
        return Ok(Some(Control::Continue));
      }
      Some(_) => {}
      None => {
        let _ = stream.finish(abort).await;
        return Ok(Some(Control::Close));
      }
    }
    Ok(None)
  }

  /// Ends the copy session with `CopyDone` and the `COPY 0` tag.
  pub(super) async fn finish_copy(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<()> {
    let _ = stream.finish(abort).await;
    encode::send_be(&mut self.conn, &BeMessage::CopyDone)?;
    encode::send_command(&mut self.conn, "COPY 0")?;
    Ok(())
  }

  /// Encodes one outbound replication frame into the pending write segment.
  pub(super) fn send_repl_frame(&mut self, frame: ReplFrame<'_>) -> Result<()> {
    match frame {
      ReplFrame::CopyBothStart => encode::send_be(
        &mut self.conn,
        &BeMessage::CopyBothResponse(CopyResponse {
          binary: false,
          column_format_li: Cow::Borrowed(&[]),
        }),
      ),
      ReplFrame::CopyData(data) => encode::send_be(&mut self.conn, &BeMessage::CopyData(data)),
    }
  }
}
