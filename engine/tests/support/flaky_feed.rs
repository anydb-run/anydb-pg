//! One-shot CDC failure injection shared by listener and cache recovery tests.

use core::cell::Cell;

use anydb_cdc::{CdcChangeBatch, Error};
use anydb_base::KeyspaceCodec;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_runtime::runtime::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed};
use anydb_runtime_mock::MockCdcFeed;

thread_local! {
  /// One-shot terminal failure request of the next `next` call.
  static FAIL_ONCE: Cell<bool> = const { Cell::new(false) };
  /// Number of feeds opened on this test thread.
  static OPEN_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Ordered feed that reports one terminal failure before serving the simulator.
pub struct FlakyFeed {
  /// Simulator body serving every successful poll.
  inner: MockCdcFeed,
}

impl CdcFeedSpi for FlakyFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if FAIL_ONCE.replace(false) {
      return Err(Error::Aborted);
    }
    self.inner.next().await
  }

  fn abort(&mut self) {
    self.inner.abort();
  }
}

impl CdcOpen<ScopedMemKvStore> for FlakyFeed {
  fn open(
    store: &ScopedMemKvStore,
    keyspace: &KeyspaceCodec,
    cfg: anydb_cdc::PipelineCfg,
  ) -> anydb_runtime::Result<RuntimeCdcFeed<Self>> {
    OPEN_CNT.set(OPEN_CNT.get() + 1);
    Ok(RuntimeCdcFeed::new(Self {
      inner: MockCdcFeed::new(store.clone(), keyspace.clone(), cfg),
    }))
  }
}

impl FlakyFeed {
  pub fn fail_next() {
    FAIL_ONCE.set(true);
  }

  pub fn open_count() -> usize {
    OPEN_CNT.get()
  }
}
