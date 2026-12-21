//! Frame dispatch portion of the active session state machine.

use anydb_base::{Error as BaseError, cpu};

use super::*;

/// Outcome of serving one frame or a coalesced extended-protocol batch.
pub(super) enum BatchEnd {
  /// Finished cleanly with the last frame's control directive.
  Done(Control),
  /// A buffered `Terminate` frame ended the batch.
  Terminate,
  /// Peer closed the stream while draining buffered batch frames.
  Eof,
  /// Cancel or shutdown fired while draining buffered batch frames.
  Abort,
  /// Session timeout expired while draining buffered batch frames.
  Deadline(TimeoutKind),
}

/// Whether `tag` belongs to a pipelined extended-query batch that may coalesce
/// subsequent already-buffered frames into the same metering cycle.
#[inline]
fn is_extended_batch_tag(tag: u8) -> bool {
  matches!(tag, b'P' | b'B' | b'D' | b'E' | b'C')
}

impl<S: SqlSessionSpi + WireCpuSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Serves one frame and coalesces already-buffered extended-protocol frames
  /// (`Parse` / `Bind` / `Describe` / `Execute` / `Close` through `Sync` / `Flush`)
  /// under one wire metering cycle.
  pub(super) async fn serve_wire_batch(
    &mut self,
    first_tag: u8,
    meter: &mut CpuMeter,
  ) -> Result<BatchEnd> {
    let mut cur_tag = first_tag;
    loop {
      let control = self.serve_frame(cur_tag, meter).await?;
      if !matches!(control, Control::Continue)
        || !is_extended_batch_tag(cur_tag)
        || !self.mode.is_coalescing()
        || meter.check().is_err()
        || !self.conn.stream.has_buffered_input()
      {
        return Ok(BatchEnd::Done(control));
      }
      match self.read_frame().await? {
        ReadOut::Frame(next_tag) => {
          if next_tag == b'X' {
            return Ok(BatchEnd::Terminate);
          }
          cur_tag = next_tag;
        }
        ReadOut::Eof => return Ok(BatchEnd::Eof),
        ReadOut::Abort => return Ok(BatchEnd::Abort),
        ReadOut::Deadline(kind) => return Ok(BatchEnd::Deadline(kind)),
      }
    }
  }

  /// Handles one decoded frame plus its notification flush under one meter segment.
  pub(super) async fn serve_frame(&mut self, tag: u8, meter: &mut CpuMeter) -> Result<Control> {
    let over = meter.check().is_err();
    let payload = take(&mut self.read_buf);
    let outcome = if over {
      pinned(|| self.serve_payload_bytes(tag, &payload, true)).await
    } else {
      match meter.track(self.serve_payload_bytes(tag, &payload, false)).await {
        Ok(res) => res,
        Err(_) => Err(Error::State("thread CPU clock failed")),
      }
    };
    self.read_buf = payload;
    outcome
  }

  /// Parses, dispatches, emits notifications, and flushes one frame inside a
  /// single metering segment to avoid redundant clock samples per frame.
  async fn serve_payload_bytes(
    &mut self,
    tag: u8,
    payload: &[u8],
    over: bool,
  ) -> Result<Control> {
    let control = self.dispatch_frame_bytes(tag, payload, over).await?;
    let notified = self.send_notification_li()?;
    // A pipeline accumulates every response until `Sync`, `Flush` or the
    // write threshold, so a multi-statement batch leaves in one write. Sync
    // boundaries, error windows, copy transitions and a buffered-in fragment
    // too short to hold a frame header must flush unconditionally.
    let coalesce = self.mode.is_coalescing()
      && self.conn.stream.pending_out() < RESULT_FLUSH_BYTES
      && self.conn.stream.buffered_in() >= 5;
    if notified || !coalesce {
      self.conn.flush().await?;
    }
    Ok(control)
  }

  /// Parses and dispatches one frontend frame without reallocating `read_buf`.
  pub(super) async fn handle_frame_bytes(
    &mut self,
    tag: u8,
    payload: &[u8],
    meter: &mut CpuMeter,
  ) -> Result<Control> {
    let over = meter.check().is_err();
    if over {
      pinned(|| self.dispatch_frame_bytes(tag, payload, true)).await
    } else {
      match meter.track(self.dispatch_frame_bytes(tag, payload, false)).await {
        Ok(res) => res,
        Err(_) => Err(Error::State("thread CPU clock failed")),
      }
    }
  }

  /// Parses and dispatches one frontend frame inside the caller's active meter.
  async fn dispatch_frame_bytes(
    &mut self,
    tag: u8,
    payload: &[u8],
    over: bool,
  ) -> Result<Control> {
    let message = match encode::parse_fe_body(tag, payload, AuthKind::Password) {
      Ok(message) => message,
      Err(err) => return pinned(|| self.fail_frame(tag, err.diag())).await,
    };
    let cpu_over = if over {
      true
    } else {
      match cpu::checkpoint() {
        Ok(()) => false,
        Err(BaseError::CpuLimit) => true,
        Err(_) => return Err(Error::State("thread CPU clock failed")),
      }
    };
    if cpu_over {
      let diag = PgDiag::new(SQLSTATE_QUERY_CANCELED, "query CPU time limit exceeded");
      return pinned(|| self.fail_frame(tag, diag)).await;
    }
    self.dispatch_fe_message(message).await
  }

  /// Dispatches one decoded frontend message to its handler.
  async fn dispatch_fe_message<'a>(&mut self, message: FeMessage<'a>) -> Result<Control> {
    if self.mode.copy_in_extended().is_some() {
      return pinned(|| self.handle_copy_in_frame(message)).await;
    }
    if self.mode.skip_until_sync() {
      return match message {
        FeMessage::Sync => self.do_sync().await,
        FeMessage::Terminate => Ok(Control::Close),
        FeMessage::Flush => pinned(|| self.flush_frame()).await,
        _ => Ok(Control::Continue),
      };
    }
    match message {
      // Cold arms are boxed out of `dispatch_fe_message` so the steady-state
      // extended-query pipeline keeps both zero allocations and a minimal frame.
      FeMessage::Query { query } => pinned(|| self.simple_query(query)).await,
      FeMessage::Parse(parse) => {
        if let Control::Close = self.begin_pipeline().await? {
          return Ok(Control::Close);
        }
        self.mode.enter_pipeline();
        self
          .do_parse(parse.statement(), parse.query(), parse.param_oid_li())
          .await
      }
      FeMessage::Bind(bind) => {
        if let Control::Close = self.begin_pipeline().await? {
          return Ok(Control::Close);
        }
        self.mode.enter_pipeline();
        let parts = bind.parts();
        self
          .do_bind(
            parts.portal,
            parts.statement,
            parts.param_format_li,
            parts.param_li,
            parts.result_format_li,
          )
          .await
      }
      FeMessage::Describe(describe) => {
        if let Control::Close = self.begin_pipeline().await? {
          return Ok(Control::Close);
        }
        self.mode.enter_pipeline();
        self.do_describe(describe.target, describe.name).await
      }
      FeMessage::Execute(execute) => {
        if let Control::Close = self.begin_pipeline().await? {
          return Ok(Control::Close);
        }
        self.mode.enter_pipeline();
        self.do_execute(execute.portal, execute.max_row).await
      }
      FeMessage::Close(close) => pinned(|| self.do_close_frame(close.target, close.name)).await,
      FeMessage::Sync => self.do_sync().await,
      FeMessage::Flush => pinned(|| self.flush_frame()).await,
      FeMessage::Terminate => Ok(Control::Close),
      FeMessage::CopyData(_)
      | FeMessage::CopyDone
      | FeMessage::CopyFail { .. }
      | FeMessage::PasswordMessage(_)
      | FeMessage::SaslInitialResponse(_)
      | FeMessage::SaslResponse(_) => pinned(|| self.fail_unexpected_frame()).await,
    }
  }

  /// Flushes queued outbound frames off the hot dispatch future.
  #[cold]
  async fn flush_frame(&mut self) -> Result<Control> {
    self.conn.flush().await?;
    Ok(Control::Continue)
  }

  /// Reports an unexpected frontend frame off the hot dispatch future.
  #[cold]
  async fn fail_unexpected_frame(&mut self) -> Result<Control> {
    let diag = PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, "unexpected frontend message");
    self.fail_to_sync(diag).await
  }

  /// Opens the pipeline if needed and dispatches `Close`.
  #[cold]
  async fn do_close_frame(&mut self, target: StatementOrPortal, name: &str) -> Result<Control> {
    if let Control::Close = self.begin_pipeline().await? {
      return Ok(Control::Close);
    }
    self.mode.enter_pipeline();
    self.do_close(target, name).await
  }

  /// Reports a frame failure with the recovery its protocol mode requires.
  ///
  /// A simple query is a standalone request, so its failure must end with
  /// `ReadyForQuery` and leave the wire mode idle. Extended-protocol frames
  /// discard input until the next `Sync`.
  pub(super) async fn fail_frame(&mut self, tag: u8, diag: PgDiag) -> Result<Control> {
    if self.mode.is_idle() && tag == b'Q' {
      if self.txn != TransactionStatus::Idle {
        self.mark_failed().await;
      }
      encode::send_error(&mut self.conn, &diag)?;
      self.sync_txn();
      encode::send_ready(&mut self.conn, self.txn)?;
      Ok(Control::StopBatch)
    } else {
      self.fail_to_sync(diag).await
    }
  }

  /// Sends a protocol error, marks any active transaction block failed, and skips until `Sync`.
  async fn fail_to_sync(&mut self, diag: PgDiag) -> Result<Control> {
    encode::send_error(&mut self.conn, &diag)?;
    if self.txn != TransactionStatus::Idle {
      self.mark_failed().await;
    }
    self.mode.arm_skip();
    Ok(Control::StopBatch)
  }
}
