use std::error;

use anydb_pg_engine::QueryOutcome;
use hio::MockRuntime;

pub(super) fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

pub(super) fn scalar(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}
