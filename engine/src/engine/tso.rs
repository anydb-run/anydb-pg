//! Timestamp source wrapper over `KvStore::begin`.

use anydb_base::Tso;
use anydb_spi_kv::{KvErr, KvResult, KvStore, KvTxn};

use super::PendingKvStore;

/// Timestamp source of one embedded engine.
///
/// Allocates monotonically ordered timestamps through short-lived read-only
/// transactions on `KvStore::begin`.
#[derive(Clone)]
pub struct EmbedTso<B: KvStore = PendingKvStore>(B);

impl<B: KvStore> EmbedTso<B> {
  /// Wraps one backend as this core's timestamp source.
  #[must_use]
  pub const fn new(client: B) -> Self {
    Self(client)
  }

  /// Allocates one timestamp from the active source.
  ///
  /// # Errors
  ///
  /// Forwards backend or HLC-to-TSO conversion failures.
  pub async fn tso(&self) -> KvResult<u64> {
    let txn = self.0.begin(None).await?;
    let ts = txn.start_ts();
    let _ = txn.rollback().await;
    Tso::compose(ts.physical_ms, u64::from(ts.logical))
      .map(Tso::get)
      .map_err(|err| KvErr::Internal(err.to_string().into_boxed_str()))
  }
}
