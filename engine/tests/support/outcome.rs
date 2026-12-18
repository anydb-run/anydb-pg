use anydb_pg_engine::QueryOutcome;
use anydb_pg_proto::PgResult;
use anydb_runtime::AnyDbConfig;

use crate::support::{self, MockInstance};

pub(super) fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

pub(super) async fn instance() -> Result<MockInstance, String> {
  support::new_instance(AnyDbConfig::default())
    .await
    .map_err(|error| error.to_string())
}

pub(super) fn row_li(out: &QueryOutcome) -> Vec<Vec<String>> {
  out
    .row_li
    .iter()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell.as_ref().map_or_else(
            || String::from("NULL"),
            |raw| String::from_utf8_lossy(raw).into_owned(),
          )
        })
        .collect()
    })
    .collect()
}
