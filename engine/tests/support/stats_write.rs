//! Table-level statistics writes for tests without a background CDC consumer.

use std::error;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, Tso};
use anydb_cdc::InvalidationKey;
use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EngineCtx, RuntimeInvalidation};

pub async fn publish(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  phys_table_id: i64,
  payload: &[u8],
) -> Result<(), Box<dyn error::Error>> {
  let key = stats_key(org_id, db_id, phys_table_id, TABLE_STAT_COL);
  let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
  txn.put(&key, payload)?;
  let outcome = txn.commit().await?;
  engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
    InvalidationKey::Stats {
      org_id,
      db_id,
      phys_table_id,
    },
    Tso::new(outcome.commit_ts),
  ));
  Ok(())
}
