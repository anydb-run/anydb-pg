#![allow(dead_code)]
//! Raw result cells for tests that inspect the wire representation.

use std::error;

use anydb_base::TimeoutBudget;
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio_sync::AbortSource;

/// One decoded result row: one optional encoded cell per column.
pub(super) type EncodedRow = Vec<Option<Vec<u8>>>;

pub(super) fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

pub(super) async fn run_row_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<EncodedRow>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    ExecOutput::Command { .. } | ExecOutput::CopyIn { .. } | ExecOutput::CopyOut { .. } => {
      Ok(Vec::new())
    }
  }
}
