use super::*;

/// CPU meter and shared publication counter of one `COPY FROM` worker.
pub(crate) struct CopyInCpu {
  meter: CpuMeter,
  used: Rc<Cell<u64>>,
}

impl CopyInCpu {
  /// Wraps the worker meter and its cumulative publication counter.
  pub(crate) fn new(meter: CpuMeter, used: Rc<Cell<u64>>) -> Self {
    Self { meter, used }
  }

  /// Wraps one worker request with observed CPU metering without an extra `async fn` frame.
  pub(crate) fn track_raw<'a, F, T>(
    &'a mut self,
    future: F,
  ) -> impl Future<Output = anydb_base::Result<PgResult<T>>> + 'a
  where
    F: Future<Output = PgResult<T>> + 'a,
  {
    self.meter.track_observed(Rc::clone(&self.used), future)
  }

  /// Checks whether the worker's CPU budget was exhausted.
  pub(crate) fn check(&self) -> PgResult<()> {
    self.meter.check().map_err(cpu_diag)
  }
}

/// Column types and parse options of one `COPY FROM STDIN` stream.
#[derive(Debug, Clone)]
pub(crate) struct CopyInSpec {
  /// Types of the target columns in input order.
  pub col_ty_li: Vec<SqlType>,
  /// Normalized options parsed from the statement.
  pub config: CopyConfig,
}

/// One request handed from the session to the `COPY FROM` insert worker.
pub(crate) enum CopyInRequest {
  /// One decoded batch waiting for insertion.
  Batch {
    /// Decoded rows of this batch.
    row_li: Vec<DataRow>,
    /// Whether more input can still arrive after this batch.
    intermediate: bool,
  },
  /// The stream ended; flush triggers and report the inserted row count.
  Finish,
}

/// Shared mailbox driving the `COPY FROM` insert worker future.
pub(crate) struct CopyInMailbox {
  request: RefCell<Option<CopyInRequest>>,
  ack: RefCell<Option<PgResult<()>>>,
  finish: RefCell<Option<PgResult<CopyInOutcome>>>,
  request_notify: Notify,
  ack_notify: Notify,
}

impl CopyInMailbox {
  /// Creates an empty mailbox.
  pub(crate) fn new() -> Self {
    Self {
      request: RefCell::new(None),
      ack: RefCell::new(None),
      finish: RefCell::new(None),
      request_notify: Notify::new(),
      ack_notify: Notify::new(),
    }
  }

  /// Publishes one request for the worker.
  pub(crate) fn set_request(&self, request: CopyInRequest) {
    self.request.replace(Some(request));
    self.request_notify.notify_one();
  }

  /// Takes the pending request, if any.
  fn take_request(&self) -> Option<CopyInRequest> {
    self.request.borrow_mut().take()
  }

  /// Publishes the result of the current batch and wakes the waiting session.
  pub(crate) fn set_ack(&self, result: PgResult<()>) {
    self.ack.replace(Some(result));
    self.ack_notify.notify_one();
  }

  /// Consumes one completion signal.
  fn take_ack(&self) -> Option<PgResult<()>> {
    self.ack.borrow_mut().take()
  }

  /// Publishes the stream outcome and wakes the waiting session.
  pub(crate) fn set_finish(&self, result: PgResult<CopyInOutcome>) {
    self.finish.replace(Some(result));
    self.ack_notify.notify_one();
  }

  /// Consumes the stream outcome, if the worker already produced one.
  fn take_finish(&self) -> Option<PgResult<CopyInOutcome>> {
    self.finish.borrow_mut().take()
  }
}

/// Waits until the worker has processed the current request.
pub(crate) async fn recv_copy_in_request(mailbox: Rc<CopyInMailbox>) -> CopyInRequest {
  loop {
    if let Some(request) = mailbox.take_request() {
      return request;
    }
    mailbox.request_notify.notified().await;
  }
}

/// Waits until the worker acknowledges the current batch.
async fn wait_ack(mailbox: Rc<CopyInMailbox>) -> PgResult<()> {
  loop {
    if let Some(result) = mailbox.take_ack() {
      return result;
    }
    mailbox.ack_notify.notified().await;
  }
}

/// Waits until the worker produces the stream outcome.
async fn wait_finish(mailbox: Rc<CopyInMailbox>) -> PgResult<CopyInOutcome> {
  loop {
    if let Some(result) = mailbox.take_finish() {
      return result;
    }
    mailbox.ack_notify.notified().await;
  }
}

/// Live `COPY FROM STDIN` insert worker and its mailbox.
pub(crate) struct CopyInStream {
  mailbox: Rc<CopyInMailbox>,
  /// Spawned worker task; aborted when the stream is dropped early.
  worker: Option<JoinHandle<PgResult<()>>>,
  /// Cancellation source shared with the worker for this stream.
  abort: AbortSource,
}

/// Completion state of one `COPY FROM` worker.
pub(crate) struct CopyInOutcome {
  /// Rows accepted by the target.
  pub row_cnt: u64,
  /// Whether any GIN mutation was flushed inside the transaction.
  pub gin_flushed: bool,
  /// Notifications staged during the stream.
  pub notify_li: Vec<(String, String)>,
  /// Total sleep seconds requested by the stream.
  pub sleep_sec: f64,
  /// Session GUC writes staged during the stream.
  pub guc_write_li: Vec<GucWrite>,
}

impl CopyInStream {
  /// Wraps one worker future, its mailbox and its cancellation source.
  pub(crate) fn new(
    mailbox: Rc<CopyInMailbox>,
    worker: JoinHandle<PgResult<()>>,
    abort: AbortSource,
  ) -> Self {
    Self {
      mailbox,
      worker: Some(worker),
      abort,
    }
  }

  /// Inserts one decoded batch through the worker.
  ///
  /// The caller's timeout budget and abort token apply to this request, so a
  /// later cancellation or tighter deadline still interrupts the worker.
  pub(crate) async fn send_batch(
    &mut self,
    row_li: Vec<DataRow>,
    intermediate: bool,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if row_li.is_empty() {
      return Ok(());
    }
    self.mailbox.set_request(CopyInRequest::Batch {
      row_li,
      intermediate,
    });
    let mailbox = Rc::clone(&self.mailbox);
    let source = &self.abort;
    let wait = wait_ack(mailbox);
    race_copy_in(wait, timeout, abort, source).await
  }

  /// Ends the stream and returns its outcome.
  pub(crate) async fn finish(
    mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<CopyInOutcome> {
    self.mailbox.set_request(CopyInRequest::Finish);
    let wait = wait_finish(Rc::clone(&self.mailbox));
    let outcome = race_copy_in(wait, timeout, abort, &self.abort).await;
    if outcome.is_err()
      && let Some(worker) = self.worker.take()
    {
      self.abort.abort();
      worker.abort();
    }
    outcome
  }
}

impl Drop for CopyInStream {
  fn drop(&mut self) {
    self.abort.abort();
    if let Some(worker) = self.worker.take() {
      worker.abort();
    }
  }
}

/// Returns the diagnostic of an already-aborted stream request.
fn copy_in_cancel_diag(timeout: TimeoutBudget, abort: &AbortToken) -> Option<Box<PgDiag>> {
  if abort.is_aborted() {
    return Some(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
  }
  timeout
    .expired_kind(Instant::now())
    .map(|kind| pg_error(kind.sqlstate(), kind.message()))
}

/// Polls one worker exchange under the caller's abort token and deadline.
async fn race_copy_in<F, T>(
  future: F,
  timeout: TimeoutBudget,
  abort: &AbortToken,
  source: &AbortSource,
) -> PgResult<T>
where
  F: Future<Output = PgResult<T>>,
{
  if let Some(diag) = copy_in_cancel_diag(timeout, abort) {
    source.abort();
    return Err(diag);
  }
  let raced = select(future, abort.aborted());
  let outcome = match timeout.effective_deadline() {
    Some(deadline) => {
      let until = deadline.saturating_duration_since(Instant::now());
      match select(raced, sleep(until)).await {
        Either::Left(outcome) => outcome,
        Either::Right(()) => {
          source.abort();
          let kind = timeout.expired_kind(Instant::now());
          return Err(kind.map_or_else(
            || pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"),
            |kind| pg_error(kind.sqlstate(), kind.message()),
          ));
        }
      }
    }
    None => raced.await,
  };
  match outcome {
    Either::Left(result) => result,
    Either::Right(()) => {
      source.abort();
      Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"))
    }
  }
}
