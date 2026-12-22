//! Default simulated session and SQL diagnostics for the compatibility tests.

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::SessionHandle;
use anydb_pg_proto::PgResult;
use anydb_runtime::AnyDbConfig;

use crate::support::{MockInstance, new_instance};

/// Keep the instance alive until its session has been dropped.
pub(super) async fn new_session() -> Result<(MockInstance, SessionHandle<ScopedMemKvStore>), String> {
  let instance = new_instance(AnyDbConfig::default())
    .await
    .map_err(|error| error.to_string())?;
  let session = instance.session().map_err(|error| error.to_string())?;
  Ok((instance, session))
}

pub(super) fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}
