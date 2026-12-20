//! Executor mock covering the statements the integration tests drive.

use core::{cell::Cell, mem::take, num::NonZeroU32, time::Duration};
use std::{borrow::Cow, cell::RefCell, rc::Rc};

use anydb_base::{
  Oid, Result as BaseResult, SqlType, TimeoutBudget, TimeoutCfg, Tso,
  cpu::{CpuClock, CpuMeter},
};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{
  BindReq, CopyOutStep, ExecOutput, FieldDescription, FormatCode, GucDelta, GucSetting,
  NotificationItem, PgResult, RowBatch, SqlSessionSpi, StmtDescription, TransactionStatus,
  pg_error,
};
use anydb_pg_server::WireCpuSpi;
use hio::{
  Either, select,
  sync::{AbortToken, Notify},
  time::sleep,
};
use ihash::HashMap;

use super::{BIG_ROW_CNT, MANY_ROW_LI, big_row};

/// Observations recorded by the executor mock.
#[derive(Debug, Default)]
pub struct Probe {
  /// Whether the cancellation token was aborted before `abort_and_rollback`.
  pub abort_before_rollback: bool,
  /// Number of rollbacks observed.
  pub rollback_cnt: usize,
  /// Number of aborted `COPY FROM STDIN` streams.
  pub copy_in_abort_cnt: usize,
  /// Number of implicit batches opened.
  pub begin_batch_cnt: usize,
  /// Commit flag of every finished pipeline, in order.
  pub sync_li: Vec<bool>,
  /// Number of `Parse` calls.
  pub parse_cnt: usize,
  /// Number of times an extended-protocol failure marked the transaction failed.
  pub failed_cnt: usize,
  /// Group limit in milliseconds of a controlled-clock wire meter.
  pub wire_limit_ms: Option<u32>,
  /// CPU nanoseconds settled by every finished frontend frame.
  pub wire_cpu_li: Vec<u64>,
  /// Frames whose wire budget was exhausted.
  pub wire_overrun_cnt: usize,
  /// Optional 1-based `begin_wire_meter` call that fails after rolling back.
  pub wire_meter_fail_at: Option<usize>,
  /// Total `begin_wire_meter` calls observed.
  pub wire_meter_call_cnt: usize,
}

thread_local! {
  static WIRE_NOW: Cell<u64> = const { Cell::new(0) };
  static WIRE_STEP: Cell<u64> = const { Cell::new(0) };
}

/// Resets the controlled wire clock that advances `step_ns` per sample.
pub fn set_wire_clock(step_ns: u64) {
  WIRE_NOW.with(|now| now.set(0));
  WIRE_STEP.with(|step| step.set(step_ns));
}

struct WireStepClock;

impl CpuClock for WireStepClock {
  fn thread_ns() -> BaseResult<u64> {
    WIRE_NOW.with(|now| {
      let next = now.get().saturating_add(WIRE_STEP.with(Cell::get));
      now.set(next);
      Ok(next)
    })
  }
}

/// Executor mock covering the statements the tests drive.
pub struct MockSession {
  /// Organization admission snapshot.
  pub admitted: Tso,
  /// The wire backend must own the cancel registration before startup awaits.
  backend_pid: Option<u32>,
  /// Current transaction state.
  pub txn: TransactionStatus,
  /// Session GUC values.
  pub guc: ihash::HashMap<String, String>,
  /// Number of rollbacks performed.
  pub rollback_cnt: usize,
  /// Requested statement timeout.
  pub statement_ms: u64,
  /// Requested lock timeout.
  pub lock_ms: u64,
  /// Requested transaction timeout.
  pub transaction_ms: u64,
  /// Requested idle-in-transaction timeout.
  pub idle_in_txn_ms: u64,
  /// Requested idle-session timeout.
  pub idle_session_ms: u64,
  /// Delay held by one `CopyData` frame, to let a cancel or deadline win.
  pub copy_in_sleep_ms: u64,
  /// Prepared statements.
  parse_li: ihash::HashMap<String, (String, Vec<Oid>)>,
  /// Portal to statement mapping.
  bind_li: ihash::HashMap<String, String>,
  /// Rows already returned by each suspended portal.
  portal_pos: ihash::HashMap<String, usize>,
  /// Cancellation token of the last statement.
  last_abort: Option<AbortToken>,
  /// Wake handle that resolves `wait_notification` without a cancellation.
  pub notify: Option<Rc<Notify>>,
  /// Report an administrator terminate once the last statement's token fires.
  pub terminate_on_abort: bool,
  /// Notification frames waiting to be drained.
  pub notification_li: Vec<NotificationItem>,
  /// Owned payloads of the wide `SELECT BIGROWS` result.
  big_row_buf: Vec<Vec<u8>>,
  /// Optional observation sink shared with the test.
  probe: Option<Rc<RefCell<Probe>>>,
}

impl MockSession {
  /// Creates an idle session.
  pub fn new() -> Self {
    Self {
      admitted: Tso::ZERO,
      backend_pid: None,
      txn: TransactionStatus::Idle,
      guc: HashMap::default(),
      rollback_cnt: 0,
      statement_ms: 0,
      lock_ms: 0,
      transaction_ms: 0,
      idle_in_txn_ms: 0,
      idle_session_ms: 0,
      copy_in_sleep_ms: 0,
      parse_li: HashMap::default(),
      bind_li: HashMap::default(),
      portal_pos: HashMap::default(),
      last_abort: None,
      notify: None,
      terminate_on_abort: false,
      notification_li: Vec::new(),
      big_row_buf: Vec::new(),
      probe: None,
    }
  }

  /// Creates an idle session that records observations into `probe`.
  pub fn with_probe(probe: Rc<RefCell<Probe>>) -> Self {
    let mut session = Self::new();
    session.probe = Some(probe);
    session
  }

  /// Applies one `SET name = value` to the mock session.
  fn apply_set(&mut self, sql: &str) {
    let rest = sql[3..].trim();
    let Some((key, value)) = rest.split_once('=') else {
      return;
    };
    let key = key.trim().to_ascii_lowercase();
    let value = value.trim().trim_matches('\'').to_owned();
    self.guc.insert(key.clone(), value.clone());
    let Ok(parsed) = value.parse::<u64>() else {
      return;
    };
    match key.as_str() {
      "statement_timeout" => self.statement_ms = parsed,
      "lock_timeout" => self.lock_ms = parsed,
      "transaction_timeout" => self.transaction_ms = parsed,
      "idle_in_transaction_session_timeout" => self.idle_in_txn_ms = parsed,
      "idle_session_timeout" => self.idle_session_ms = parsed,
      _ => {}
    }
  }

  /// Builds the one-column row set used by `SELECT 1`.
  fn select_one<'a>() -> ExecOutput<'a> {
    ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new(
        "?column?",
        SqlType::Text,
        FormatCode::Text,
      )],
      row_li: vec![Cow::Owned(vec![Some(b"1".as_slice())])],
      cmd_tag: "SELECT 1".into(),
      suspended: false,
    })
  }
}

impl SqlSessionSpi for MockSession {
  fn admitted_at(&self) -> Tso {
    self.admitted
  }

  fn restore_admission(&mut self, admitted: Tso) {
    self.admitted = admitted;
  }

  fn txn_status(&self) -> TransactionStatus {
    self.txn
  }

  fn is_terminated(&self) -> bool {
    self.terminate_on_abort && self.last_abort.as_ref().is_some_and(AbortToken::is_aborted)
  }

  async fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    self.last_abort = Some(abort.clone());
    let head = sql.trim();
    let upper = head.to_ascii_uppercase();
    // PostgreSQL rejects every command but the transaction terminator once the
    // block is in the failed state.
    if self.txn == TransactionStatus::FailedTransaction
      && !matches!(upper.as_str(), "ROLLBACK" | "ABORT" | "COMMIT" | "END")
    {
      return Err(pg_error(
        "25P02",
        "current transaction is aborted, commands ignored until end of transaction block",
      ));
    }
    if upper.starts_with("SLEEP ") || upper.starts_with("SELECT PG_SLEEP") {
      let ms = head
        .split_whitespace()
        .last()
        .and_then(|value| value.trim_end_matches(')').parse::<u64>().ok())
        .unwrap_or(0);
      sleep(Duration::from_millis(ms)).await;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "SELECT".into(),
      }]);
    }
    if upper.starts_with("SLEEPABORT ") {
      let ms = head
        .split_whitespace()
        .last()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
      return match select(sleep(Duration::from_millis(ms)), abort.aborted()).await {
        Either::Left(()) => Ok(vec![ExecOutput::Command {
          cmd_tag: "SELECT".into(),
        }]),
        Either::Right(()) => Err(pg_error("57014", "canceling statement")),
      };
    }
    if upper.starts_with("SET TRANSACTION SNAPSHOT") {
      if self.txn == TransactionStatus::Idle {
        return Err(pg_error(
          "25001",
          "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
        ));
      }
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "SET".into(),
      }]);
    }
    if let Some(rest) = upper.strip_prefix("RESET ") {
      let key = rest
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_ascii_lowercase();
      if key == "all" {
        self.guc.retain(|name, _| name == "session_authorization");
      } else {
        self.guc.remove(&key);
      }
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "RESET".into(),
      }]);
    }
    if upper.starts_with("SET ") {
      self.apply_set(head);
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "SET".into(),
      }]);
    }
    if upper == "BEGIN" || upper == "START TRANSACTION" {
      self.txn = TransactionStatus::InTransaction;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "BEGIN".into(),
      }]);
    }
    if upper == "COMMIT" || upper == "END" {
      self.txn = TransactionStatus::Idle;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "COMMIT".into(),
      }]);
    }
    if upper == "ROLLBACK" || upper == "ABORT" {
      self.txn = TransactionStatus::Idle;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "ROLLBACK".into(),
      }]);
    }
    if upper == "SELECT FAIL" {
      self.txn = TransactionStatus::FailedTransaction;
      return Err(pg_error("42P01", "simulated failure"));
    }
    if upper == "SHOW SESSION_REPLICATION_ROLE" {
      let value = self
        .guc
        .get("session_replication_role")
        .map_or("origin", String::as_str);
      return Ok(vec![ExecOutput::RowSet(RowBatch {
        col_li: vec![FieldDescription::new(
          "session_replication_role",
          SqlType::Text,
          FormatCode::Text,
        )],
        row_li: vec![Cow::Owned(vec![Some(value.as_bytes())])],
        cmd_tag: "SHOW".into(),
        suspended: false,
      })]);
    }
    if upper == "SELECT ERROR_FIELDS" {
      return Err(Box::new(
        PgDiag::new("42P01", "relation \"missing\" does not exist")
          .with_detail("the table was dropped")
          .with_hint("create the table first")
          .with_position(8)
          .with_schema("public")
          .with_table("missing")
          .with_column("id")
          .with_datatype("int4")
          .with_constraint("missing_pkey"),
      ));
    }
    if upper.starts_with("SELECT BIGROWS") {
      if self.big_row_buf.is_empty() {
        self.big_row_buf = (0..BIG_ROW_CNT)
          .map(|idx| big_row(idx).into_bytes())
          .collect();
      }
      let row_li = self
        .big_row_buf
        .iter()
        .map(|row| Cow::Owned(vec![Some(row.as_slice())]))
        .collect();
      return Ok(vec![ExecOutput::RowSet(RowBatch {
        col_li: vec![FieldDescription::new(
          "?column?",
          SqlType::Text,
          FormatCode::Text,
        )],
        row_li,
        cmd_tag: format!("SELECT {BIG_ROW_CNT}").into(),
        suspended: false,
      })]);
    }
    if upper.starts_with("COPY") && upper.contains("FROM STDIN") {
      return Ok(vec![ExecOutput::CopyIn {
        binary: false,
        col_format_li: Cow::Owned(Vec::new()),
      }]);
    }
    if upper.starts_with("SELECT") {
      return Ok(vec![Self::select_one()]);
    }
    Ok(vec![ExecOutput::Command {
      cmd_tag: "OK".into(),
    }])
  }

  async fn begin_simple_batch(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().begin_batch_cnt += 1;
    }
    Ok(())
  }

  async fn sync(&mut self, commit: bool) -> PgResult<()> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().sync_li.push(commit);
    }
    Ok(())
  }

  async fn end_simple_batch(&mut self, _commit: bool) -> PgResult<()> {
    self.txn = TransactionStatus::Idle;
    Ok(())
  }

  fn set_backend_pid(&mut self, pid: u32) {
    self.backend_pid = Some(pid);
  }

  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    if sql.contains("bad") {
      return Err(pg_error("42601", "syntax error at or near \"bad\""));
    }
    if let Some(probe) = &self.probe {
      probe.borrow_mut().parse_cnt += 1;
    }
    self
      .parse_li
      .insert(name.to_owned(), (sql.to_owned(), param_oid_li.to_vec()));
    Ok(())
  }

  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let BindReq { portal, stmt, .. } = req;
    if !self.parse_li.contains_key(stmt) {
      return Err(pg_error("26000", "prepared statement does not exist"));
    }
    self.bind_li.insert(portal.to_owned(), stmt.to_owned());
    self.portal_pos.insert(portal.to_owned(), 0);
    Ok(())
  }

  async fn describe_stmt<'s>(&'s self, stmt: &str) -> PgResult<StmtDescription<'s>> {
    let Some((_, oid_li)) = self.parse_li.get(stmt) else {
      return Err(pg_error("26000", "prepared statement does not exist"));
    };
    Ok(StmtDescription {
      param_oid_li: oid_li.clone(),
      field_li: vec![FieldDescription::new(
        "?column?",
        SqlType::Text,
        FormatCode::Text,
      )],
    })
  }

  async fn describe_portal<'s>(&'s self, portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    if !self.bind_li.contains_key(portal) {
      return Err(pg_error("34000", "portal does not exist"));
    }
    Ok(vec![FieldDescription::new(
      "?column?",
      SqlType::Text,
      FormatCode::Text,
    )])
  }

  async fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    self.last_abort = Some(abort.clone());
    let Some(stmt) = self.bind_li.get(portal).cloned() else {
      return Err(pg_error("34000", "portal does not exist"));
    };
    let Some((sql, _)) = self.parse_li.get(&stmt).cloned() else {
      return Err(pg_error("26000", "prepared statement does not exist"));
    };
    if sql.trim().to_ascii_uppercase().starts_with("SET ") {
      self.apply_set(sql.trim());
    }
    let many = sql.contains("many");
    let pos = *self.portal_pos.get(portal).unwrap_or(&0);
    let total: usize = if many { 3 } else { 1 };
    let remain = total.saturating_sub(pos);
    let take = if max_row == 0 {
      remain
    } else {
      remain.min(max_row as usize)
    };
    let mut row_li = Vec::with_capacity(take);
    for idx in pos..pos + take {
      let text: &'static [u8] = if many {
        MANY_ROW_LI[idx.min(MANY_ROW_LI.len() - 1)].as_bytes()
      } else {
        b"1"
      };
      row_li.push(Cow::Owned(vec![Some(text)]));
    }
    let next = pos + take;
    self.portal_pos.insert(portal.to_owned(), next);
    let suspended = next < total;
    Ok(ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new(
        "?column?",
        SqlType::Text,
        FormatCode::Text,
      )],
      row_li,
      cmd_tag: if suspended {
        String::new().into()
      } else {
        format!("SELECT {total}").into()
      },
      suspended,
    }))
  }

  async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
    self.parse_li.remove(stmt);
    Ok(())
  }

  async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
    self.bind_li.remove(portal);
    Ok(())
  }

  async fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()> {
    assert!(self.backend_pid.is_some(), "startup GUC before PID binding");
    self.guc.insert(key.to_ascii_lowercase(), val.to_owned());
    Ok(())
  }

  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
    self
      .guc
      .get(&key.to_ascii_lowercase())
      .map(|val| Cow::Borrowed(val.as_str()))
  }

  fn timeout_cfg(&self) -> TimeoutCfg {
    TimeoutCfg {
      statement_ms: self.statement_ms,
      transaction_ms: self.transaction_ms,
      idle_in_txn_ms: self.idle_in_txn_ms,
      lock_ms: self.lock_ms,
      idle_session_ms: self.idle_session_ms,
    }
  }

  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    self.rollback_cnt += 1;
    if let Some(probe) = &self.probe {
      let aborted = self
        .last_abort
        .as_ref()
        .is_some_and(|token| token.is_aborted());
      let mut probe = probe.borrow_mut();
      probe.rollback_cnt += 1;
      probe.abort_before_rollback = aborted;
    }
    self.txn = TransactionStatus::Idle;
    Ok(())
  }

  fn guc_delta(&self) -> GucDelta {
    GucDelta {
      setting_li: self
        .guc
        .iter()
        .map(|(key, val)| GucSetting {
          key: key.clone().into(),
          val: val.clone().into(),
        })
        .collect(),
    }
  }

  async fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
    for setting in &delta.setting_li {
      self.guc.insert(
        setting.key.as_str().to_owned(),
        setting.val.as_str().to_owned(),
      );
      if let Ok(value) = setting.val.as_str().parse::<u64>() {
        match setting.key.as_str() {
          "statement_timeout" => self.statement_ms = value,
          "lock_timeout" => self.lock_ms = value,
          "transaction_timeout" => self.transaction_ms = value,
          "idle_in_transaction_session_timeout" => self.idle_in_txn_ms = value,
          "idle_session_timeout" => self.idle_session_ms = value,
          _ => {}
        }
      }
    }
    Ok(())
  }

  fn can_dehydrate(&self) -> bool {
    self.txn == TransactionStatus::Idle
  }

  async fn next_copy_out(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<CopyOutStep> {
    Ok(CopyOutStep::Done(String::from("COPY 0")))
  }

  async fn copy_in_data(
    &mut self,
    _data: &[u8],
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    if self.copy_in_sleep_ms > 0 {
      sleep(Duration::from_millis(self.copy_in_sleep_ms)).await;
    }
    Ok(())
  }

  async fn copy_in_finish(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<u64> {
    Ok(0)
  }

  async fn copy_in_abort(&mut self) -> PgResult<()> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().copy_in_abort_cnt += 1;
    }
    Ok(())
  }

  async fn wait_notification(&mut self, abort: &AbortToken) {
    let Some(notify) = self.notify.as_ref() else {
      abort.aborted().await;
      return;
    };
    let notify = Rc::clone(notify);
    select(abort.aborted(), notify.notified()).await;
    if abort.is_aborted() {
      return;
    }
    self.notification_li.push(NotificationItem {
      process_id: 4_242,
      channel: "anydb_chan".into(),
      payload: "hello".into(),
    });
  }

  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    take(&mut self.notification_li)
  }

  fn has_listen(&self) -> bool {
    self.notify.is_some()
  }

  async fn mark_failed(&mut self) -> PgResult<()> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().failed_cnt += 1;
    }
    // An implicit statement transaction rolls back to idle; only an explicit
    // block keeps its savepoints and becomes failed.
    if self.txn == TransactionStatus::InTransaction {
      self.txn = TransactionStatus::FailedTransaction;
      Ok(())
    } else {
      self.abort_and_rollback().await
    }
  }
}

impl WireCpuSpi for MockSession {
  async fn begin_wire_meter(&mut self) -> PgResult<CpuMeter> {
    let fail = if let Some(probe) = &self.probe {
      let mut probe = probe.borrow_mut();
      probe.wire_meter_call_cnt += 1;
      probe.wire_meter_fail_at == Some(probe.wire_meter_call_cnt)
    } else {
      false
    };
    if fail {
      // Mirror `EmbedSqlSession::resolve_cpu_limit`, which rolls back and clears
      // portals before returning the outage diagnostic.
      self.abort_and_rollback().await?;
      return Err(pg_error("53300", "usage queue full"));
    }
    let limit = self
      .probe
      .as_ref()
      .and_then(|probe| probe.borrow().wire_limit_ms)
      .and_then(NonZeroU32::new);
    if limit.is_some() {
      Ok(CpuMeter::with_clock::<WireStepClock>(limit))
    } else {
      Ok(CpuMeter::new(None))
    }
  }

  fn finish_wire_meter(&mut self, meter: CpuMeter) -> bool {
    let overrun = meter.check().is_err();
    if let Some(probe) = &self.probe {
      let mut probe = probe.borrow_mut();
      probe.wire_cpu_li.push(meter.used_ns());
      if overrun {
        probe.wire_overrun_cnt += 1;
      }
    }
    overrun
  }
}
