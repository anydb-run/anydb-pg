//! Red-before / green-after regression tests for PG2_01, PG2_02, and PG4_01.

use std::error;

use anydb_pg_proto::{ExecOutput, PgResult};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

#[path = "pg2_pg4_p0/pg2_01.rs"]
mod pg2_01;
#[path = "pg2_pg4_p0/pg2_02.rs"]
mod pg2_02;
#[path = "pg2_pg4_p0/pg4_01.rs"]
mod pg4_01;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(res: PgResult<T>) -> Result<T, String> {
  res.map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))
}

fn first_cell_text(out: ExecOutput<'_>) -> Option<String> {
  match out {
    ExecOutput::RowSet(batch) => batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map(|raw| String::from_utf8_lossy(raw).into_owned()),
    _ => None,
  }
}
