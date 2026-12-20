//! Simple-query statement batch execution.

use anydb_kv::KvClient;

use super::{prelude::*, *};

impl<B: KvClient> EmbedSqlSession<B> {
  /// Runs the statement batch after [`Self::begin_execution`] marked it active.
  pub(super) async fn execute_simple_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    first_meter: CpuMeter,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      // The splitter may parse the whole input. Charge this work once to the first
      // statement, including when parsing itself exhausts the request budget.
      let mut first = first_meter;
      let stmt_li = match first.run(async { split_statement(sql) }).await {
        Ok(items) => items,
        Err(err) => return self.finish_cpu(&first, 0, Err(err)),
      };
      let mut first = Some(first);
      self.output.multi_out.clear();
      if self.output.multi_out.capacity() > 16 {
        self.output.multi_out.shrink_to(16);
      }
      self.output.multi_out.reserve(stmt_li.len().max(1));
      for text in stmt_li {
        let mut meter = match first.take() {
          Some(meter) => meter,
          None => self.cpu_meter().await?,
        };
        self.reset_output();
        if abort.is_aborted() || self.cancel_token().is_some_and(|token| token.is_aborted()) {
          let _ = pinned(|| self.abort_statement()).await;
          return self.finish_cpu(&meter, 0, Ok(Err(self.remote_cancel_diag())));
        }
        let budget = self.statement_budget(timeout);
        let result = meter
          .track(async {
            let cancel = self.cancel_token();
            let dispatch = Box::pin(self.dispatch(DispatchReq {
              sql: text,
              budget,
              abort,
              max_row: None,
              param_li: Vec::new(),
              result_fmt_li: &[],
            }));
            if let Some(token) = cancel {
              match select(dispatch, token.aborted()).await {
                Either::Left(outcome) => outcome,
                Either::Right(()) => {
                  let _ = pinned(|| self.abort_statement()).await;
                  Err(self.remote_cancel_diag())
                }
              }
            } else {
              dispatch.await
            }
          })
          .await;
        self.finish_cpu(&meter, 0, result)?;
        let out = MultiOut {
          col_name_li: take(&mut self.output.col_name_li),
          col_ty_li: take(&mut self.output.col_ty_li),
          col_tymod_li: take(&mut self.output.col_tymod_li),
          col_fmt_li: take(&mut self.output.col_fmt_li),
          row_li: take(&mut self.output.out_row_li),
          flat_buf: take(&mut self.output.out_flat_buf),
          flat_span_li: take(&mut self.output.out_flat_span_li),
          flat_row_cnt: take(&mut self.output.out_flat_row_cnt),
          flat_col_cnt: take(&mut self.output.out_flat_col_cnt),
          tag: take(&mut self.output.out_tag),
          copy_out: take(&mut self.output.out_copy),
          copy_in: take(&mut self.output.out_copy_in),
        };
        let copy_pending = out.copy_out.is_some() || out.copy_in.is_some();
        self.output.multi_out.push(out);
        if copy_pending {
          // The COPY stream continues across later protocol frames under the
          // statement's existing CPU budget instead of issuing a fresh one.
          self.store_copy_meter(meter);
        }
      }
      Ok(
        self
          .output
          .multi_out
          .iter()
          .map(|out| out.to_output(0, out.row_cnt(), false))
          .collect(),
      )
    })
    .await
  }
}

thread_local! {
  /// Statement CPU meter of each session's open COPY stream.
  ///
  /// COPY spans several protocol frames, so the meter travels with the session
  /// rather than with the portal or the statement's local stack frame.
  static COPY_METER: RefCell<HashMap<u64, CpuMeter>> = RefCell::new(HashMap::default());
}

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) fn take_copy_meter(&self) -> Option<CpuMeter> {
    COPY_METER.with(|map| map.borrow_mut().remove(&self.advisory_session()))
  }

  pub(super) fn store_copy_meter(&self, meter: CpuMeter) {
    COPY_METER.with(|map| {
      map.borrow_mut().insert(self.advisory_session(), meter);
    });
  }

  pub(super) fn drop_copy_meter(&self) {
    COPY_METER.with(|map| {
      map.borrow_mut().remove(&self.advisory_session());
    });
  }
}
