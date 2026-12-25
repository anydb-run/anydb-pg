//! extended portion of the active session state machine.

use super::{wire_mode::WireMode, *};

/// Result of lazily re-parsing one restored prepared statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParseOutcome {
  /// The statement is parsed and may run.
  Ready,
  /// The error is already reported; skip until the next `Sync`.
  ErrorSkip,
  /// A fatal shutdown or timeout ends the connection.
  Close,
}

/// Streams remaining rows after a mid-batch flush threshold crossing.
#[cold]
async fn send_row_tail(
  conn: &mut Conn,
  rest_li: &[DataRowFieldList<'_>],
  suspended: bool,
  cmd_tag: &str,
) -> Result<()> {
  let threshold = conn.stream.cfg().flush_threshold;
  conn.flush().await?;
  for row in rest_li {
    encode::send_be(conn, &BeMessage::DataRow(Cow::Borrowed(row.as_ref())))?;
    if conn.stream.pending_out() >= threshold {
      conn.flush().await?;
    }
  }
  if suspended {
    encode::send_be(conn, &BeMessage::PortalSuspended)?;
  } else {
    encode::send_command(conn, cmd_tag)?;
  }
  Ok(())
}

/// Tracks portal-to-statement bindings, keeping the unnamed portal out of the map.
#[derive(Default)]
pub(super) struct PortalTable {
  named: HashMap<LocalHipStr<'static>, LocalHipStr<'static>>,
  unnamed: Option<LocalHipStr<'static>>,
}

impl PortalTable {
  #[inline]
  pub(super) fn stmt_name(&self, portal: &str) -> Option<&str> {
    if portal.is_empty() {
      self.unnamed.as_deref()
    } else {
      self.named.get(portal).map(LocalHipStr::as_str)
    }
  }

  #[inline]
  pub(super) fn set(&mut self, portal: &str, stmt: &str) {
    if portal.is_empty() {
      self.unnamed = Some(LocalHipStr::from(stmt));
      return;
    }
    match self.named.get_mut(portal) {
      Some(bound) => *bound = LocalHipStr::from(stmt),
      None => {
        self
          .named
          .insert(LocalHipStr::from(portal), LocalHipStr::from(stmt));
      }
    }
  }

  #[inline]
  pub(super) fn check_capacity(&self, portal: &str) -> PgResult<()> {
    let has_slot = if portal.is_empty() {
      self.unnamed.is_some()
    } else {
      self.named.contains_key(portal)
    };
    let active_cnt = self.named.len() + usize::from(self.unnamed.is_some());
    if active_cnt >= PORTAL_LIMIT && !has_slot {
      return Err(Box::new(PgDiag::new(
        "54000",
        "too many portals in this session",
      )));
    }
    Ok(())
  }

  #[inline]
  fn remove(&mut self, portal: &str) {
    if portal.is_empty() {
      self.unnamed = None;
    } else {
      self.named.remove(portal);
    }
  }

  #[inline]
  fn remove_stmt(&mut self, stmt: &str) {
    if self.unnamed.as_deref() == Some(stmt) {
      self.unnamed = None;
    }
    if !self.named.is_empty() {
      self.named.retain(|_, bound| bound.as_str() != stmt);
    }
  }

  #[inline]
  fn clear(&mut self) {
    self.unnamed = None;
    if !self.named.is_empty() {
      self.named.clear();
    }
  }
}

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Opens the implicit transaction of a new extended-query pipeline.
  ///
  /// PostgreSQL wraps one extended-query series ending in `Sync` in a single
  /// implicit transaction. The first command of the series opens it; `Sync`
  /// commits or rolls it back. An explicit transaction block is left alone.
  pub(super) async fn begin_pipeline(&mut self) -> Result<Control> {
    if self.txn != TransactionStatus::Idle
      || self.mode.skip_until_sync()
      || self.mode.batch_open()
      || matches!(self.mode, WireMode::CopyIn(_))
    {
      return Ok(Control::Continue);
    }
    // The series starts even when the implicit transaction fails to open, so
    // later frames stay inside the extended protocol until `Sync`.
    self.mode.enter_pipeline();
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    match timeout::race(
      self.session.begin_simple_batch(budget, &abort),
      budget,
      &abort,
    )
    .await
    {
      timeout::Race::Done(Ok(())) => self.mode.begin_batch(),
      timeout::Race::Done(Err(diag)) => {
        encode::send_error(&mut self.conn, &diag)?;
        self.mode.arm_skip();
        self.sync_txn();
      }
      timeout::Race::Abort => return pinned(|| self.finish_execute_abort()).await,
      timeout::Race::Timeout(kind) => return pinned(|| self.finish_execute_timeout(kind)).await,
    }
    Ok(Control::Continue)
  }

  /// Re-parses one restored statement before its first use in this run.
  ///
  /// A fatal shutdown or timeout must still close the connection even though
  /// the caller is inside an extended-query pipeline, so the outcome is
  /// three-valued instead of a boolean that conflates "skip until Sync" with
  /// "close".
  async fn ensure_stmt_parsed(&mut self, stmt: &str) -> Result<ParseOutcome> {
    if self.pending_parse.is_empty() || !self.pending_parse.contains(stmt) {
      return Ok(ParseOutcome::Ready);
    }
    let Some((sql, param_oid_li)) = self
      .prep
      .get(stmt)
      .map(|entry| (entry.sql.clone(), entry.param_oid_li.clone()))
    else {
      self.pending_parse.remove(stmt);
      return Ok(ParseOutcome::Ready);
    };
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    match timeout::race(
      pinned(|| {
        self
          .session
          .parse(stmt, &sql, &param_oid_li, budget, &abort)
      }),
      budget,
      &abort,
    )
    .await
    {
      timeout::Race::Done(Ok(())) => {
        self.pending_parse.remove(stmt);
        Ok(ParseOutcome::Ready)
      }
      timeout::Race::Done(Err(diag)) => {
        self.pending_parse.remove(stmt);
        self.prep.remove(stmt);
        self.pipeline_error(diag).await?;
        Ok(ParseOutcome::ErrorSkip)
      }
      timeout::Race::Abort => {
        if self.shutdown_terminate().await? {
          return Ok(ParseOutcome::Close);
        }
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.mode.arm_skip();
        self.sync_txn();
        Ok(ParseOutcome::ErrorSkip)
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
          return Ok(ParseOutcome::Close);
        }
        self.rearm_cancel();
        self.mode.arm_skip();
        self.sync_txn();
        Ok(ParseOutcome::ErrorSkip)
      }
    }
  }

  /// Handles `Parse`.
  pub(super) async fn do_parse(
    &mut self,
    stmt: &str,
    sql: &str,
    param_oid_li: &[Oid],
  ) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    if !self.prep.contains_key(stmt) && self.prep.len() >= PREP_CAP {
      encode::send_error(
        &mut self.conn,
        &PgDiag::new("54000", "too many prepared statements in this session"),
      )?;
      self.mode.arm_skip();
      return Ok(Control::Continue);
    }
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      self.session.parse(stmt, sql, param_oid_li, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(())) => {
        prep_upsert(&mut self.prep, stmt, sql, param_oid_li);
        self.pending_parse.remove(stmt);
        encode::send_be(&mut self.conn, &BeMessage::ParseComplete)?;
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => pinned(|| self.finish_execute_err(diag)).await,
      timeout::Race::Abort => pinned(|| self.finish_execute_abort()).await,
      timeout::Race::Timeout(kind) => pinned(|| self.finish_execute_timeout(kind)).await,
    }
  }

  /// Handles `Bind`.
  pub(super) async fn do_bind(
    &mut self,
    portal: &str,
    stmt: &str,
    param_format_li: &[FormatCode],
    param_li: &[Option<&[u8]>],
    result_format_li: &[FormatCode],
  ) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    if !self.pending_parse.is_empty() && self.pending_parse.contains(stmt) {
      match pinned(|| self.ensure_stmt_parsed(stmt)).await? {
        ParseOutcome::Ready => {}
        ParseOutcome::ErrorSkip => return Ok(Control::Continue),
        ParseOutcome::Close => return Ok(Control::Close),
      }
    }
    // Reject an over-limit portal before the executor inserts it, so the
    // reported error leaves no half-bound portal behind.
    if let Err(diag) = self.portals.check_capacity(portal) {
      return pinned(|| self.pipeline_error(diag)).await;
    }
    let req = BindReq {
      portal,
      stmt,
      param_format_li,
      param_val_li: param_li,
      result_format_li,
    };
    match self.session.bind(req).await {
      Ok(()) => {
        self.portals.set(portal, stmt);
        encode::send_be(&mut self.conn, &BeMessage::BindComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => pinned(|| self.pipeline_error(diag)).await,
    }
  }

  /// Handles `Describe`.
  pub(super) async fn do_describe(
    &mut self,
    target: StatementOrPortal,
    name: &str,
  ) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    match target {
      StatementOrPortal::Statement => {
        if !self.pending_parse.is_empty() && self.pending_parse.contains(name) {
          match pinned(|| self.ensure_stmt_parsed(name)).await? {
            ParseOutcome::Ready => {}
            ParseOutcome::ErrorSkip => return Ok(Control::Continue),
            ParseOutcome::Close => return Ok(Control::Close),
          }
        }
        match self.session.describe_stmt(name).await {
          Ok(desc) => {
            let field_li = desc.field_li;
            let show_key = if field_li.is_empty() {
              self.show_key_for(name, false)
            } else {
              None
            };
            encode::send_be(
              &mut self.conn,
              &BeMessage::ParameterDescription(Cow::Borrowed(&desc.param_oid_li)),
            )?;
            if let Some(key) = show_key {
              send_show_description(&mut self.conn, &key)
            } else {
              send_field_list(&mut self.conn, &field_li)
            }
          }
          Err(diag) => pinned(|| self.pipeline_error(diag)).await,
        }
      }
      StatementOrPortal::Portal => match self.session.describe_portal(name).await {
        Ok(field_li) => {
          let show_key = if field_li.is_empty() {
            self.show_key_for(name, true)
          } else {
            None
          };
          if let Some(key) = show_key {
            send_show_description(&mut self.conn, &key)
          } else {
            send_field_list(&mut self.conn, &field_li)
          }
        }
        Err(diag) => pinned(|| self.pipeline_error(diag)).await,
      },
    }
  }

  /// Returns the setting name when `name` refers to a `SHOW` statement.
  ///
  /// Utility statements are not planned by the executor, so the embedded
  /// session cannot describe them at `Parse` time. The wire front end supplies
  /// the single text column PostgreSQL promises for `SHOW`, keeping the
  /// extended-query flow valid for drivers that bind before describing.
  pub(super) fn show_key_for(&self, name: &str, portal: bool) -> Option<String> {
    let stmt = if portal {
      self.portals.stmt_name(name)?
    } else {
      name
    };
    let entry = self.prep.get(stmt)?;
    show_setting_key(&entry.sql)
  }

  /// Handles `Execute`.
  pub(super) async fn do_execute(&mut self, portal: &str, max_row: u32) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    if !self.pending_parse.is_empty()
      && let Some(stmt) = self
        .portals
        .stmt_name(portal)
        .filter(|stmt| self.pending_parse.contains(*stmt))
        .map(LocalHipStr::from)
    {
      match pinned(|| self.ensure_stmt_parsed(stmt.as_str())).await? {
        ParseOutcome::Ready => {}
        ParseOutcome::ErrorSkip => return Ok(Control::Continue),
        ParseOutcome::Close => return Ok(Control::Close),
      }
    }
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    // Single portal+prepared lookup reusing flags precomputed at `Parse`.
    let (maybe_guc, set_local) = self
      .portals
      .stmt_name(portal)
      .and_then(|stmt| self.prep.get(stmt))
      .map_or((false, false), |entry| {
        (entry.syncs_guc, entry.is_set_local)
      });
    if set_local && self.session.txn_status() == TransactionStatus::Idle {
      encode::send_diag(
        &mut self.conn,
        &PgDiag::new("25P01", "SET LOCAL can only be used in transaction blocks"),
        Severity::Warning,
      )?;
    }
    let raced = timeout::race(
      self.session.execute_portal(portal, max_row, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(out)) => {
        match &out {
          ExecOutput::RowSet(batch)
            if self.conn.stream.pending_out() < self.conn.stream.cfg().flush_threshold =>
          {
            let threshold = self.conn.stream.cfg().flush_threshold;
            let mut flushed = false;
            for (idx, row) in batch.row_li.iter().enumerate() {
              encode::send_be(
                &mut self.conn,
                &BeMessage::DataRow(Cow::Borrowed(row.as_ref())),
              )?;
              if self.conn.stream.pending_out() >= threshold {
                pinned(|| {
                  send_row_tail(
                    &mut self.conn,
                    &batch.row_li[idx + 1..],
                    batch.suspended,
                    &batch.cmd_tag,
                  )
                })
                .await?;
                flushed = true;
                break;
              }
            }
            if !flushed {
              if batch.suspended {
                encode::send_be(&mut self.conn, &BeMessage::PortalSuspended)?;
              } else {
                encode::send_command(&mut self.conn, &batch.cmd_tag)?;
              }
            }
          }
          _ => {
            pinned(|| encode::send_extended_output(&mut self.conn, &out)).await?;
          }
        }
        let copy_out = match &out {
          ExecOutput::CopyIn { .. } => {
            self.mode.enter_copy_in(true);
            self.copy_budget = Some(budget);
            self.conn.flush().await?;
            false
          }
          ExecOutput::CopyOut(_) => true,
          ExecOutput::RowSet(_) | ExecOutput::Command { .. } => false,
        };
        let syncs_guc = maybe_guc || output_syncs_guc(&out);
        drop(out);
        if copy_out {
          let control = match pinned(|| self.stream_copy_out(budget, &abort, true)).await {
            Ok(control) => control,
            Err(err) => {
              // An extended-protocol COPY failure must discard every later
              // frame until the client sends `Sync`.
              self.mode.arm_skip();
              return Err(err);
            }
          };
          self.sync_guc_from_session()?;
          self.refresh_timeout();
          self.sync_txn();
          return Ok(control);
        }
        // An extended-protocol `SET`/`RESET`/`DISCARD`/`ROLLBACK` bypasses
        // `apply_guc`, so mirror the executor value into the front-end state
        // used by `SHOW`.
        if syncs_guc {
          self.sync_guc_from_session()?;
          self.refresh_timeout();
        }
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => pinned(|| self.finish_execute_err(diag)).await,
      timeout::Race::Abort => pinned(|| self.finish_execute_abort()).await,
      timeout::Race::Timeout(kind) => pinned(|| self.finish_execute_timeout(kind)).await,
    }
  }

  #[cold]
  async fn finish_execute_err(&mut self, diag: Box<PgDiag>) -> Result<Control> {
    // An administrator terminate ends the connection with the
    // administrator FATAL instead of an ordinary extended-query error.
    if self.shutdown_terminate().await? {
      return Ok(Control::Close);
    }
    // Disarm a cancel the executor reported as a plain execution error so
    // the session does not look terminated on the next read.
    self.rearm_cancel();
    self.pipeline_error(diag).await
  }

  #[cold]
  async fn finish_execute_abort(&mut self) -> Result<Control> {
    if self.shutdown_terminate().await? {
      return Ok(Control::Close);
    }
    self.mark_failed().await;
    self.rearm_cancel();
    encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
    self.mode.arm_skip();
    self.sync_txn();
    Ok(Control::Continue)
  }

  #[cold]
  async fn finish_execute_timeout(&mut self, kind: TimeoutKind) -> Result<Control> {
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
    self.mode.arm_skip();
    self.sync_txn();
    Ok(Control::Continue)
  }

  /// Handles `Close`.
  pub(super) async fn do_close(
    &mut self,
    target: StatementOrPortal,
    name: &str,
  ) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    let result = match target {
      StatementOrPortal::Statement => {
        self.prep.remove(name);
        self.portals.remove_stmt(name);
        self.session.close_stmt(name).await
      }
      StatementOrPortal::Portal => {
        self.portals.remove(name);
        self.session.close_portal(name).await
      }
    };
    match result {
      Ok(()) => {
        encode::send_be(&mut self.conn, &BeMessage::CloseComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => self.pipeline_error(diag).await,
    }
  }

  /// Handles `Sync`.
  ///
  /// A series that ends cleanly commits its implicit transaction; a series that
  /// reported an error rolls it back before the next `ReadyForQuery`.
  pub(super) async fn do_sync(&mut self) -> Result<Control> {
    let sync = self.mode.take_sync();
    if sync.batch
      && let Err(diag) = self.session.sync(sync.commit).await
    {
      encode::send_error(&mut self.conn, &diag)?;
    }
    self.sync_txn();
    if self.txn == TransactionStatus::Idle {
      // Named portals end with their transaction, so the binding hints go too.
      self.portals.clear();
    }
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Reports an extended-protocol failure and skips until `Sync`.
  ///
  /// An error inside an explicit transaction block moves the executor to
  /// `FailedTransaction ('E')`, so later statements are rejected until `Sync`
  /// rolls the block back.
  pub(super) async fn pipeline_error(&mut self, diag: Box<PgDiag>) -> Result<Control> {
    encode::send_error(&mut self.conn, &diag)?;
    if self.txn != TransactionStatus::Idle {
      self.mark_failed().await;
    }
    self.mode.arm_skip();
    self.sync_txn();
    Ok(Control::Continue)
  }
}
