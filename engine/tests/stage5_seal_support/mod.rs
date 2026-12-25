//! Shared hosts of the Stage 5 routine and trigger seal test.

use std::{cell::RefCell, rc::Rc, str, time::Instant};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_catalog::TableMeta;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, tier2::Tier2Error};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_sql_vm::{
  AssignStmt, DeclareStmt, Diagnostic, Error as VmError, ExceptionHandler, ExceptionWhen,
  ExecuteStmt, HandlerKind, HostExpr, HostOp, RaiseStmt, Result as VmResult, RoutineBlock,
  RoutineCursorSpi, RoutineExpr, RoutineHostSpi, RoutineOutput, RoutinePlace, RoutineStmt,
  RoutineVm, SqlClass, SqlSource, SqlState, VarKind,
};
use anydb_trigger::{
  Event, HostFailure, RowImage, RowView, TransitionSpill, TransitionTable, TriggerHost, TriggerMeta,
};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use super::EncodedRow;

/// One cursor over already decoded routine rows.
pub struct SessionCursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl RoutineCursorSpi for SessionCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &[]
  }

  async fn next_row(&mut self) -> VmResult<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }

  fn row_count(&self) -> u64 {
    u64::try_from(self.index).unwrap_or(u64::MAX)
  }
}

/// Routine host that executes every SQL operation through the embedded engine.
pub struct SessionRoutineHost {
  pub session: SharedSession,
  pub savepoint_li: Vec<String>,
  pub abort: AbortToken,
  pub budget: TimeoutBudget,
  pub notice_li: Vec<String>,
  pub plan_li: Vec<String>,
}

impl SessionRoutineHost {
  async fn run_sql(&mut self, sql: &str) -> VmResult<(String, Vec<EncodedRow>)> {
    // The session is moved out so no `RefCell` borrow is held across the
    // await; the VM may call back into the host while the statement runs.
    let mut session = self.session.borrow_mut().take().ok_or_else(|| {
      VmError::host(Diagnostic::new(
        SqlState::UNKNOWN,
        "session is already in use",
      ))
    })?;
    let out = session_exec(&mut session, sql, self.budget, &self.abort).await;
    *self.session.borrow_mut() = Some(session);
    out.map_err(vm_diag_err)
  }

  async fn open_row_li(&mut self, sql: &str) -> VmResult<SessionCursor> {
    let (_tag, row_li) = self.run_sql(sql).await?;
    Ok(SessionCursor {
      row_li: row_li
        .into_iter()
        .map(|row| {
          row
            .into_iter()
            .map(|cell| cell.map_or(OwnedDatum::Null, |raw| datum_from_text(&raw)))
            .collect()
        })
        .collect(),
      index: 0,
    })
  }
}

impl RoutineHostSpi for SessionRoutineHost {
  type Cursor = SessionCursor;
  type Plan = u32;

  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    let id = u32::try_from(self.plan_li.len()).map_err(|_| VmError::ValueOutOfRange)?;
    self.plan_li.push(sql.to_owned());
    Ok(id)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan, _arg_li: &[OwnedDatum]) -> VmResult<u64> {
    let sql = self
      .plan_li
      .get(*plan as usize)
      .cloned()
      .ok_or(VmError::ValueOutOfRange)?;
    let (tag, _) = self.run_sql(&sql).await?;
    Ok(affected(&tag))
  }

  async fn open_cursor_plan(
    &mut self,
    plan: Self::Plan,
    _arg_li: &[OwnedDatum],
  ) -> VmResult<Self::Cursor> {
    let sql = self
      .plan_li
      .get(plan as usize)
      .cloned()
      .ok_or(VmError::ValueOutOfRange)?;
    self.open_row_li(&sql).await
  }

  async fn exec_sql(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<u64> {
    let (tag, _) = self.run_sql(sql).await?;
    Ok(affected(&tag))
  }

  async fn open_cursor(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    self.open_row_li(sql).await
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, op: &HostOp, _arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    let HostOp::Sql(sql) = op else {
      return Err(VmError::raised(Diagnostic::new(
        SqlState::UNKNOWN,
        "unsupported host operation",
      )));
    };
    let sql = format!("SELECT {sql}");
    let (_tag, row_li) = self.run_sql(&sql).await?;
    Ok(
      row_li
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref())
        .map_or(OwnedDatum::Null, datum_from_text),
    )
  }

  async fn push_savepoint(&mut self) -> VmResult<()> {
    let name = format!("anydb_vm_sp_{}", self.savepoint_li.len());
    self.run_sql(&format!("SAVEPOINT {name}")).await?;
    self.savepoint_li.push(name);
    Ok(())
  }

  async fn release_savepoint(&mut self) -> VmResult<()> {
    let Some(name) = self.savepoint_li.pop() else {
      return Err(VmError::BadPlace);
    };
    self.run_sql(&format!("RELEASE SAVEPOINT {name}")).await?;
    Ok(())
  }

  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    let Some(name) = self.savepoint_li.pop() else {
      return Err(VmError::BadPlace);
    };
    self
      .run_sql(&format!("ROLLBACK TO SAVEPOINT {name}"))
      .await?;
    self.run_sql(&format!("RELEASE SAVEPOINT {name}")).await?;
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    self.savepoint_li.len()
  }

  async fn commit(&mut self) -> VmResult<()> {
    self.run_sql("COMMIT").await.map(|_| ())
  }

  async fn rollback(&mut self) -> VmResult<()> {
    self.run_sql("ROLLBACK").await.map(|_| ())
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> VmResult<()> {
    self.notice_li.push(diagnostic.message.to_string());
    Ok(())
  }

  async fn checkpoint(&mut self) -> VmResult<()> {
    if self.abort.is_aborted() {
      return Err(VmError::Canceled);
    }
    if let Some(kind) = self.budget.expired_kind(Instant::now()) {
      return Err(VmError::host(Diagnostic::new(
        SqlState::QUERY_CANCELED,
        kind.message(),
      )));
    }
    Ok(())
  }
}

/// Session slot shared by the trigger and routine hosts.
pub type SharedSession = Rc<RefCell<Option<EmbedSqlSession<ScopedMemKvStore>>>>;

/// Trigger host that drains the captured transition table.
pub struct SpillTriggerHost {
  pub counted: usize,
  /// Session used to run a routine from inside the trigger dispatch.
  pub session: Option<SharedSession>,
  /// Scalar returned by the routine run inside the trigger.
  pub vm_out: Option<OwnedDatum>,
  pub abort: AbortToken,
  pub budget: TimeoutBudget,
}

impl TriggerHost for SpillTriggerHost {
  type Error = Tier2Error;

  async fn eval_when(
    &mut self,
    _expr: &str,
    _old: Option<&RowImage>,
    _new: Option<&RowImage>,
  ) -> Result<bool, Tier2Error> {
    Ok(true)
  }

  async fn invoke_row<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    _trigger: &TriggerMeta,
    _event: Event,
    row: RowView<'_>,
    _transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<Option<RowImage>, Tier2Error>
  where
    S::Error: HostFailure,
  {
    Ok(row.new.cloned())
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    _trigger: &TriggerMeta,
    _event: Event,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), Tier2Error>
  where
    S::Error: HostFailure,
  {
    if let Some(table) = transition
      && let Some(mut iter) = table.new_row_iter()
    {
      loop {
        match iter.next_row().await {
          Some(Ok(_)) => self.counted = self.counted.saturating_add(1),
          Some(Err(err)) => return Err(Tier2Error::Message(err.to_string())),
          None => break,
        }
      }
    }
    if let Some(session) = self.session.as_ref() {
      let host = SessionRoutineHost {
        session: Rc::clone(session),
        savepoint_li: Vec::new(),
        abort: self.abort.clone(),
        budget: self.budget,
        notice_li: Vec::new(),
        plan_li: Vec::new(),
      };
      let mut vm = RoutineVm::new(host);
      match vm.run(&trigger_routine_block()).await {
        Ok(RoutineOutput::Scalar(value)) => self.vm_out = Some(value),
        Ok(
          RoutineOutput::Void
          | RoutineOutput::Record(_)
          | RoutineOutput::Set(_)
          | RoutineOutput::TriggerNew
          | RoutineOutput::TriggerOld,
        ) => {}
        Err(err) => return Err(Tier2Error::Message(err.to_string())),
      }
    }
    Ok(())
  }

  async fn checkpoint(&mut self) -> Result<(), Tier2Error> {
    if self.abort.is_aborted() {
      return Err(Tier2Error::Message(
        "canceling statement due to user request".to_owned(),
      ));
    }
    if let Some(kind) = self.budget.expired_kind(Instant::now()) {
      return Err(Tier2Error::Message(kind.message().to_owned()));
    }
    Ok(())
  }
}

/// Executes one simple-protocol statement and copies its rows out.
async fn session_exec(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<(String, Vec<EncodedRow>), Box<anydb_base::PgDiag>> {
  let out = session.execute_simple(sql, budget, abort).await?;
  let mut tag = String::new();
  let mut row_li = Vec::new();
  for entry in out {
    match entry {
      ExecOutput::RowSet(batch) => {
        row_li.extend(
          batch
            .row_li
            .iter()
            .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect()),
        );
        if !batch.cmd_tag.is_empty() {
          tag = batch.cmd_tag.into_owned();
        }
      }
      ExecOutput::Command { cmd_tag } => tag = cmd_tag.into_owned(),
      ExecOutput::CopyIn { .. } | ExecOutput::CopyOut(_) => {}
    }
  }
  Ok((tag, row_li))
}

/// Maps one embedded diagnostic into the routine error type.
fn vm_diag_err(diag: Box<anydb_base::PgDiag>) -> VmError {
  VmError::host(
    Diagnostic::from_code(diag.sqlstate, diag.message.clone())
      .expect("valid SQLSTATE from an embedded diagnostic"),
  )
}

/// Decodes one text-format simple-protocol cell.
fn datum_from_text(raw: &[u8]) -> OwnedDatum {
  match str::from_utf8(raw) {
    Ok(text) => text.parse::<i64>().map_or_else(
      |_| OwnedDatum::Text(text.to_owned().into()),
      OwnedDatum::Int8,
    ),
    Err(_) => OwnedDatum::Bytea(raw.to_vec().into()),
  }
}

/// Affected-row count carried by a completion tag.
fn affected(tag: &str) -> u64 {
  tag
    .split_whitespace()
    .last()
    .and_then(|word| word.parse().ok())
    .unwrap_or(0)
}

/// One `EXECUTE` statement of the routine test.
fn exec_stmt(sql: &str) -> RoutineStmt {
  RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static(sql.into()),
    arg_li: Vec::new(),
    into_li: Vec::new(),
    strict: false,
  }))
}

/// Routine block with a host expression and an inner savepoint rollback.
pub fn routine_block() -> RoutineBlock {
  let inner = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![
      exec_stmt("INSERT INTO pl_log VALUES (20)"),
      RoutineStmt::Raise(Box::new(RaiseStmt::exception(Diagnostic::new(
        SqlState::DIVISION_BY_ZERO,
        "inner rollback",
      )))),
    ],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::Class(SqlClass::new("22").expect("valid SQLSTATE class")),
      body: Box::new(RoutineBlock {
        label: None,
        decl_li: Vec::new(),
        body_li: vec![exec_stmt("INSERT INTO pl_log VALUES (30)")],
        handler_li: Vec::new(),
      }),
    }],
  };
  RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "v".into(),
      kind: VarKind::Scalar,
      value: Some(RoutineExpr::Constant(OwnedDatum::Int8(0))),
      constant: false,
      not_null: false,
    }],
    body_li: vec![
      exec_stmt("INSERT INTO pl_log VALUES (10)"),
      RoutineStmt::Block(Box::new(inner)),
      RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Variable("v".into()),
        value: RoutineExpr::HostExpr(Box::new(HostExpr {
          op: HostOp::Sql("40 + 2".into()),
          arg_li: Vec::new(),
        })),
      })),
      RoutineStmt::Return(Some(Box::new(RoutineExpr::Variable("v".into())))),
    ],
    handler_li: Vec::new(),
  }
}

/// Routine block run from inside a statement trigger.
///
/// It evaluates an asynchronous host expression and records the value, so the
/// trigger path exercises the VM and its host callback together.
pub fn trigger_routine_block() -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "v".into(),
      kind: VarKind::Scalar,
      value: Some(RoutineExpr::Constant(OwnedDatum::Int8(0))),
      constant: false,
      not_null: false,
    }],
    body_li: vec![
      RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Variable("v".into()),
        value: RoutineExpr::HostExpr(Box::new(HostExpr {
          op: HostOp::Sql("40 + 2".into()),
          arg_li: Vec::new(),
        })),
      })),
      exec_stmt("INSERT INTO pl_log VALUES (42)"),
      RoutineStmt::Return(Some(Box::new(RoutineExpr::Variable("v".into())))),
    ],
    handler_li: Vec::new(),
  }
}
