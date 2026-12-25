//! Frame dispatch portion of the active session state machine.

use super::*;

/// Outcome of serving one frame or a coalesced extended-protocol batch.
pub(super) enum BatchEnd {
  /// Finished cleanly with the last frame's control directive.
  Done(Control),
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

/// Outcome of a zero-copy `Bind` borrow before sending the reply.
enum BindAction {
  Complete,
  Fallback(u8),
  Error(Box<PgDiag>),
}

/// Extracted non-`Bind` frame metadata released before async dispatch.
enum FastFrame {
  Execute {
    portal: LocalHipStr<'static>,
    max_row: u32,
  },
  Describe {
    target: StatementOrPortal,
    name: LocalHipStr<'static>,
  },
  Close {
    target: StatementOrPortal,
    name: LocalHipStr<'static>,
  },
  Sync,
  Flush,
  Terminate,
  Fallback(u8),
  ParseErr(u8, PgDiag),
}

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Serves one frame and coalesces already-buffered extended-protocol frames
  /// (`Parse` / `Bind` / `Describe` / `Execute` / `Close` through `Sync` / `Flush`)
  /// under one wire metering cycle without copying buffered frames.
  pub(super) async fn serve_wire_batch(&mut self) -> Result<BatchEnd> {
    loop {
      let (cur_tag, control) = self.serve_buffered_frame().await?;
      if !matches!(control, Control::Continue)
        || !is_extended_batch_tag(cur_tag)
        || !self.mode.is_coalescing()
        || !self.conn.stream.has_buffered_input()
      {
        return Ok(BatchEnd::Done(control));
      }
      if self.conn.stream.has_complete_buffered_frame()? {
        continue;
      }
      match self.read_frame(false).await? {
        ReadOut::Frame => {}
        ReadOut::Eof => return Ok(BatchEnd::Eof),
        ReadOut::Abort => return Ok(BatchEnd::Abort),
        ReadOut::Deadline(kind) => return Ok(BatchEnd::Deadline(kind)),
      }
    }
  }

  /// Serves one already-buffered frame directly from the transport receive window
  /// on extended-protocol hot paths, copying only cold/complex frames into `read_buf`.
  async fn serve_buffered_frame(&mut self) -> Result<(u8, Control)> {
    if self.mode.skip_until_sync() {
      let next = {
        let Some(frame) = self.conn.try_read_buffered_frame()? else {
          return Ok((0, Control::Continue));
        };
        let tag = frame.tag;
        match tag {
          b'S' | b'H' | b'X' => match encode::parse_fe_body(tag, frame.body, AuthKind::Password) {
            Ok(FeMessage::Sync) => (tag, FastFrame::Sync),
            Ok(FeMessage::Flush) => (tag, FastFrame::Flush),
            Ok(FeMessage::Terminate) => (tag, FastFrame::Terminate),
            Ok(_) => (
              tag,
              FastFrame::ParseErr(
                tag,
                PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, "unexpected frontend message"),
              ),
            ),
            Err(err) => (tag, FastFrame::ParseErr(tag, err.diag())),
          },
          _ => return Ok((tag, Control::Continue)),
        }
      };
      let (tag, fast) = next;
      let control = match fast {
        FastFrame::Sync => self.do_sync().await?,
        FastFrame::Flush => pinned(|| self.flush_frame()).await?,
        FastFrame::Terminate => Control::Close,
        FastFrame::ParseErr(t, diag) => pinned(|| self.fail_frame(t, diag)).await?,
        _ => Control::Continue,
      };
      return Ok((tag, self.finish_frame(control).await?));
    }

    if self.mode.copy_in_extended().is_none() && self.conn.stream.peek_buffered_tag() == Some(b'B')
    {
      if let Control::Close = self.begin_pipeline().await? {
        let _ = self.conn.try_read_buffered_frame()?;
        return Ok((b'B', self.finish_frame(Control::Close).await?));
      }
      self.mode.enter_pipeline();
      if self.mode.skip_until_sync() {
        let _ = self.conn.try_read_buffered_frame()?;
        return Ok((b'B', self.finish_frame(Control::Continue).await?));
      }
      let action = self.bind_buffered_frame().await?;
      let control = match action {
        BindAction::Complete => {
          encode::send_be(&mut self.conn, &BeMessage::BindComplete)?;
          Control::Continue
        }
        BindAction::Fallback(tag) => self.serve_frame(tag).await?,
        BindAction::Error(diag) => pinned(|| self.pipeline_error(diag)).await?,
      };
      return Ok((b'B', self.finish_frame(control).await?));
    }

    let (tag, fast) = {
      let Self { conn, read_buf, .. } = self;
      let Some(frame) = conn.try_read_buffered_frame()? else {
        return Ok((0, Control::Continue));
      };
      let tag = frame.tag;
      let parsed = if self.mode.copy_in_extended().is_some() {
        read_buf.clear();
        read_buf.extend_from_slice(frame.body);
        FastFrame::Fallback(tag)
      } else {
        match tag {
          b'E' | b'S' | b'D' | b'C' | b'H' | b'X' => {
            match encode::parse_fe_body(tag, frame.body, AuthKind::Password) {
              Ok(FeMessage::Execute(execute)) => FastFrame::Execute {
                portal: LocalHipStr::from(execute.portal),
                max_row: execute.max_row,
              },
              Ok(FeMessage::Sync) => FastFrame::Sync,
              Ok(FeMessage::Describe(describe)) => FastFrame::Describe {
                target: describe.target,
                name: LocalHipStr::from(describe.name),
              },
              Ok(FeMessage::Close(close)) => FastFrame::Close {
                target: close.target,
                name: LocalHipStr::from(close.name),
              },
              Ok(FeMessage::Flush) => FastFrame::Flush,
              Ok(FeMessage::Terminate) => FastFrame::Terminate,
              Ok(_) => {
                read_buf.clear();
                read_buf.extend_from_slice(frame.body);
                FastFrame::Fallback(tag)
              }
              Err(err) => FastFrame::ParseErr(tag, err.diag()),
            }
          }
          _ => {
            read_buf.clear();
            read_buf.extend_from_slice(frame.body);
            FastFrame::Fallback(tag)
          }
        }
      };
      (tag, parsed)
    };

    let control = match fast {
      FastFrame::Execute { portal, max_row } => {
        if let Control::Close = self.begin_pipeline().await? {
          Control::Close
        } else {
          self.mode.enter_pipeline();
          self.do_execute(portal.as_str(), max_row).await?
        }
      }
      FastFrame::Sync => self.do_sync().await?,
      FastFrame::Describe { target, name } => {
        if let Control::Close = self.begin_pipeline().await? {
          Control::Close
        } else {
          self.mode.enter_pipeline();
          self.do_describe(target, name.as_str()).await?
        }
      }
      FastFrame::Close { target, name } => {
        pinned(|| self.do_close_frame(target, name.as_str())).await?
      }
      FastFrame::Flush => pinned(|| self.flush_frame()).await?,
      FastFrame::Terminate => Control::Close,
      FastFrame::ParseErr(t, diag) => pinned(|| self.fail_frame(t, diag)).await?,
      FastFrame::Fallback(t) => self.serve_frame(t).await?,
    };
    Ok((tag, self.finish_frame(control).await?))
  }

  /// Borrows a buffered `Bind` frame straight from the transport window and runs `session.bind`.
  async fn bind_buffered_frame(&mut self) -> Result<BindAction> {
    let Self {
      conn,
      session,
      portals,
      pending_parse,
      read_buf,
      ..
    } = self;
    let Some(frame) = conn.try_read_buffered_frame()? else {
      return Ok(BindAction::Error(Box::new(PgDiag::new(
        SQLSTATE_PROTOCOL_VIOLATION,
        "missing buffered bind frame",
      ))));
    };
    if frame.tag != b'B' {
      return Ok(BindAction::Error(Box::new(PgDiag::new(
        SQLSTATE_PROTOCOL_VIOLATION,
        "unexpected frontend message",
      ))));
    }
    let mut bind = BindMessage::default();
    if let Err(err) = encode::decode_bind_into(&mut bind, frame.body) {
      return Ok(BindAction::Error(Box::new(err.diag())));
    }
    if !pending_parse.is_empty() && pending_parse.contains(bind.statement) {
      read_buf.clear();
      read_buf.extend_from_slice(frame.body);
      return Ok(BindAction::Fallback(frame.tag));
    }
    if let Err(diag) = portals.check_capacity(bind.portal) {
      return Ok(BindAction::Error(diag));
    }
    let req = BindReq {
      portal: bind.portal,
      stmt: bind.statement,
      param_format_li: &bind.param_format_li,
      param_val_li: &bind.param_li,
      result_format_li: &bind.result_format_li,
    };
    match session.bind(req).await {
      Ok(()) => {
        portals.set(bind.portal, bind.statement);
        Ok(BindAction::Complete)
      }
      Err(diag) => Ok(BindAction::Error(diag)),
    }
  }

  /// Dispatches one copied frame currently stored in `read_buf` without outer `Box::pin`.
  pub(super) async fn serve_frame(&mut self, tag: u8) -> Result<Control> {
    let payload = take(&mut self.read_buf);
    let outcome = self.dispatch_frame_bytes(tag, &payload).await;
    self.read_buf = payload;
    outcome
  }

  /// Emits pending notifications and flushes according to pipeline coalescing.
  async fn finish_frame(&mut self, control: Control) -> Result<Control> {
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
  pub(super) async fn handle_frame_bytes(&mut self, tag: u8, payload: &[u8]) -> Result<Control> {
    self.dispatch_frame_bytes(tag, payload).await
  }

  /// Parses and dispatches one frontend frame.
  async fn dispatch_frame_bytes(&mut self, tag: u8, payload: &[u8]) -> Result<Control> {
    if self.mode.copy_in_extended().is_none() && !self.mode.skip_until_sync() {
      match tag {
        b'P' => {
          let mut parse = ParseMessage::default();
          if let Err(err) = encode::decode_parse_into(&mut parse, payload) {
            return pinned(|| self.fail_frame(tag, err.diag())).await;
          }
          if let Control::Close = self.begin_pipeline().await? {
            return Ok(Control::Close);
          }
          self.mode.enter_pipeline();
          return self
            .do_parse(parse.statement, parse.query, &parse.param_oid_li)
            .await;
        }
        b'B' => {
          let mut bind = BindMessage::default();
          if let Err(err) = encode::decode_bind_into(&mut bind, payload) {
            return pinned(|| self.fail_frame(tag, err.diag())).await;
          }
          if let Control::Close = self.begin_pipeline().await? {
            return Ok(Control::Close);
          }
          self.mode.enter_pipeline();
          return self
            .do_bind(
              bind.portal,
              bind.statement,
              &bind.param_format_li,
              &bind.param_li,
              &bind.result_format_li,
            )
            .await;
        }
        _ => {}
      }
    }
    let message = match encode::parse_fe_body(tag, payload, AuthKind::Password) {
      Ok(message) => message,
      Err(err) => return pinned(|| self.fail_frame(tag, err.diag())).await,
    };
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
