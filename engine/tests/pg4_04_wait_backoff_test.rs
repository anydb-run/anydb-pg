//! Regression tests for PG4_04 CDC exponential backoff and immediate wakeup.

use core::{cell::Cell, time::Duration};
use std::{error, rc::Rc};

use anydb_base::Tso;
use anydb_cdc::{CdcPipeline, Error as CdcError, PipelineCfg};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::cdc_feed::{BackgroundCdcFeed, CdcFeedSpi};
use anydb_spi_kv::{CdcCursor, CdcPage, CdcSource, KvResult, KvStore, KvTxn};
use anydb_spi_type::{DeadlineMs, KeyspaceCodec, KeyspaceId, KeyspaceSlot};
use hio::MockRuntime;
use hio_exec::sleep;
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn error::Error>>;
type StorePair = (ScopedMemKvStore, KeyspaceCodec);

#[derive(Clone)]
struct CountingCdcStore {
  inner: ScopedMemKvStore,
  poll_cnt: Rc<Cell<usize>>,
}

impl CdcSource for CountingCdcStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn store_with_keyspace() -> Result<StorePair, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let keyspace = cluster.register_keyspace("pg4_04_cdc")?;
  Ok((cluster.scoped(keyspace.clone()), keyspace))
}

#[test]
fn silent_cdc_ready_only_backs_off_exponentially_instead_of_1ms_spin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (inner, keyspace) = store_with_keyspace()?;
    let poll_cnt = Rc::new(Cell::new(0));
    let source = CountingCdcStore {
      inner,
      poll_cnt: Rc::clone(&poll_cnt),
    };
    let pipeline = CdcPipeline::new(
      source,
      keyspace,
      PipelineCfg::for_slot(KeyspaceSlot::Sys, Tso::new(1)),
    );
    let wake = Rc::new(Notify::new());
    let mut feed = BackgroundCdcFeed::from_pipeline_ready_only(pipeline, wake);

    sleep(Duration::from_millis(120)).await;
    let count = poll_cnt.get();
    assert!(
      count < 45,
      "idle ready_only CDC feed must back off exponentially instead of spinning every 1ms; got {count} polls in 120ms"
    );

    feed.abort();
    assert!(matches!(feed.next().await, Err(CdcError::Aborted)));
    let _ = KeyspaceId::new(1);
    Ok(())
  })
}

#[test]
fn cdc_ready_only_wakes_caller_immediately_on_change() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (inner, keyspace) = store_with_keyspace()?;
    let fence = inner.shard_fence(b"k")?;
    let mut txn = inner.begin(None).await?;
    txn.put(b"k".to_vec(), b"v".to_vec())?;
    let _commit = txn.commit(&[fence], None).await?;

    let poll_cnt = Rc::new(Cell::new(0));
    let source = CountingCdcStore { inner, poll_cnt };
    let pipeline = CdcPipeline::new(
      source,
      keyspace,
      PipelineCfg::for_slot(KeyspaceSlot::Sys, Tso::ZERO),
    );
    let wake = Rc::new(Notify::new());
    let mut feed = BackgroundCdcFeed::from_pipeline_ready_only(pipeline, Rc::clone(&wake));

    wake.notified().await;
    let batch = feed.next().await?.expect("change batch");
    assert_eq!(batch.change_li.len(), 1);
    assert_eq!(batch.change_li[0].key, b"k");
    assert_eq!(batch.change_li[0].value(), Some(b"v".as_slice()));

    feed.abort();
    Ok(())
  })
}
