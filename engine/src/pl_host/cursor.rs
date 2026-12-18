//! Forward-only cursors over live executor streams.

use std::{collections::VecDeque, rc::Rc};

use anydb_base::OwnedDatum;
use anydb_exec::{DataChunk, DataRow, Error as ExecError};
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_vm::{Diagnostic, Error, Result as VmResult, RoutineCursorSpi, SqlState};
use hipstr::LocalHipStr;

use super::SqlOutcome;
use crate::sql::exec_bridge::{PortalStream, exec_diag, pull_portal_fut};

/// Forward-only cursor returned by [`super::EmbedRoutineHost<B>`].
pub(crate) enum EmbedCursor<B: KvClient = TiKvClient> {
  /// Rows materialized by a non-query statement or a closed stream.
  Rows {
    /// Column names of the result set.
    col_li: Vec<LocalHipStr<'static>>,
    /// Remaining rows.
    row_li: VecDeque<DataRow>,
    /// Rows fetched so far.
    fetched: u64,
  },
  /// Incremental `PhysExec` stream.
  Stream {
    /// Executor and its context owned by the portal.
    stream: Box<PortalStream<B>>,
    /// Column names of the result set.
    col_li: Vec<LocalHipStr<'static>>,
    /// Rows pulled but not yet handed to the VM.
    buf: VecDeque<DataRow>,
    /// Rows fetched so far.
    fetched: u64,
    /// Whether the stream reached its end.
    done: bool,
    /// Monotonic row and column materialization step.
    tick_step: usize,
  },
}

impl<B: KvClient> EmbedCursor<B> {
  /// Builds a cursor over materialized rows.
  pub(crate) fn rows(outcome: SqlOutcome) -> Self {
    let col_li = outcome
      .column_li
      .iter()
      .map(|col| LocalHipStr::from(col.name.clone()))
      .collect();
    Self::Rows {
      col_li,
      row_li: outcome.row_li.into_iter().collect(),
      fetched: 0,
    }
  }

  /// Builds a cursor over one incremental portal stream.
  pub(crate) fn stream(stream: PortalStream<B>, col_name_li: Rc<Vec<String>>) -> Self {
    let col_li = col_name_li
      .iter()
      .map(|name| LocalHipStr::from(name.clone()))
      .collect();
    Self::Stream {
      stream: Box::new(stream),
      col_li,
      buf: VecDeque::new(),
      fetched: 0,
      done: false,
      tick_step: 0,
    }
  }
}

impl<B: KvClient> RoutineCursorSpi for EmbedCursor<B> {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    match self {
      Self::Rows { col_li, .. } | Self::Stream { col_li, .. } => col_li,
    }
  }

  async fn next_row(&mut self) -> VmResult<Option<Vec<OwnedDatum>>> {
    match self {
      Self::Rows {
        row_li, fetched, ..
      } => {
        let row = row_li.pop_front();
        if row.is_some() {
          *fetched = fetched.saturating_add(1);
        }
        Ok(row)
      }
      Self::Stream {
        stream,
        buf,
        fetched,
        done,
        tick_step,
        ..
      } => loop {
        if let Some(row) = buf.pop_front() {
          *fetched = fetched.saturating_add(1);
          return Ok(Some(row));
        }
        if *done {
          return Ok(None);
        }
        match pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx).await {
          Ok(Some(chunk)) => {
            let mut tick = |step: usize| stream.exec_ctx.tick(step).map_err(cursor_exec_err);
            push_chunk_row_li(&chunk, buf, tick_step, &mut tick)?;
          }
          Ok(None) => *done = true,
          Err(err) => return Err(cursor_exec_err(err)),
        }
      },
    }
  }

  fn row_count(&self) -> u64 {
    match self {
      Self::Rows { fetched, .. } | Self::Stream { fetched, .. } => *fetched,
    }
  }
}

/// Materializes one pulled chunk into cursor rows with a monotonic tick.
fn push_chunk_row_li(
  chunk: &DataChunk,
  buf: &mut VecDeque<DataRow>,
  tick_step: &mut usize,
  tick: &mut impl FnMut(usize) -> VmResult<()>,
) -> VmResult<()> {
  for row in 0..chunk.row_len() {
    tick(*tick_step)?;
    *tick_step = (*tick_step).saturating_add(1);
    let mut value_li = Vec::with_capacity(chunk.col_len());
    for col in 0..chunk.col_len() {
      tick(*tick_step)?;
      *tick_step = (*tick_step).saturating_add(1);
      let value = match chunk.owned(row, col) {
        Some(value) => value,
        None => OwnedDatum::Null,
      };
      value_li.push(value);
    }
    buf.push_back(value_li);
  }
  Ok(())
}

/// Maps an executor failure from the portal stream onto a routine VM error.
fn cursor_exec_err(err: ExecError) -> Error {
  if matches!(err, ExecError::SequenceRefill) {
    return Error::Raised(Box::new(Diagnostic::new(
      SqlState::TRANSACTION_TIMEOUT,
      LocalHipStr::from("sequence refill required"),
    )));
  }
  let diag = exec_diag(err);
  let Some(state) = SqlState::new(diag.sqlstate) else {
    return Error::InvalidSqlState(LocalHipStr::from(diag.sqlstate.to_owned()));
  };
  Error::Raised(Box::new(Diagnostic::new(
    state,
    LocalHipStr::from(diag.message),
  )))
}

#[cfg(test)]
mod tests {
  use std::error::Error as StdError;

  use anydb_base::{SqlType, TimeoutBudget};
  use anydb_exec::ExecContext;
  use anydb_sql_dialect::{NoSysView, PgDialect};
  use hio_sync::AbortSource;

  use super::*;

  #[test]
  fn small_chunk_column_ticks_accumulate_across_pulls() -> Result<(), Box<dyn StdError>> {
    let source = AbortSource::new();
    source.abort();
    let ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty())
      .with_abort(source.token());
    let chunk = DataChunk::from_column(
      vec![SqlType::Int8; 10],
      vec![vec![OwnedDatum::Int8(1); 10]; 10],
    )?;
    let mut buf = VecDeque::new();
    let mut tick_step = 0usize;
    let mut tick = |step: usize| ctx.tick(step).map_err(cursor_exec_err);
    let mut outcome = Ok(());
    for _ in 0..12 {
      if let Err(err) = push_chunk_row_li(&chunk, &mut buf, &mut tick_step, &mut tick) {
        outcome = Err(err);
        break;
      }
    }
    match outcome {
      Err(Error::Raised(diag)) if diag.sqlstate == SqlState::QUERY_CANCELED => Ok(()),
      Err(err) => Err(format!("unexpected cursor error: {err:?}").into()),
      Ok(()) => Err("small chunk pulls never reached the accumulated checkpoint".into()),
    }
  }
}
