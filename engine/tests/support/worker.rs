use std::error;

use anydb_pg_err::PgDiag;

/// Runs one engine scenario directly on the calling test thread.
pub(super) fn on_worker<F>(f: F) -> Result<(), Box<dyn error::Error>>
where
  F: FnOnce() -> Result<(), String>,
{
  f().map_err(|err| -> Box<dyn error::Error> { err.into() })
}

pub(super) fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}
