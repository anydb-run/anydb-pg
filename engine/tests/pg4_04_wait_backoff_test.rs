//! Regression tests for PG4_04 CDC exponential backoff and immediate wakeup.

use core::{cell::Cell, time::Duration};
use std::{error, rc::Rc};

use anydb_base::{OrgId, Tso};
use anydb_catalog::{SYS_DDL_JOB, SYS_NODE_LEASE, SYS_STATS, table_boundary};
use anydb_cdc::{CdcChange, CdcPipeline, Error as CdcError, InvalidationKey, PipelineCfg};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::cdc_feed::{
  BackgroundCdcFeed, CdcFeedSpi, coalesce_batch_invalidation_li, sys_control_cfg, sys_meta_cfg,
};
use anydb_spi_kv::{CdcCursor, CdcPage, CdcSource, KvResult, KvStore, KvTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId, KeyspaceSlot};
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

#[test]
fn sy1_12_control_ranges_skip_sys_noise_and_corrupt_rows_fail_closed() -> TestResult {
  let meta_cfg = sys_meta_cfg(Tso::ZERO);
  assert!(
    !meta_cfg
      .key_range_li
      .iter()
      .any(|(start, end)| start.as_slice() == b"s" && end.as_slice() == b"u"),
    "sys_meta_cfg must never subscribe to the unbounded [s, u) wildcard"
  );

  let sys_cfg = sys_control_cfg(Tso::ZERO);
  assert!(
    !sys_cfg
      .key_range_li
      .iter()
      .any(|(start, end)| start.as_slice() == b"s" && end.as_slice() == b"u"),
    "sys_control_cfg must never subscribe to the unbounded [s, u) wildcard"
  );
  let noise_lease = table_boundary(SYS_NODE_LEASE);
  let noise_job = table_boundary(SYS_DDL_JOB);
  let noise_stats = table_boundary(SYS_STATS);
  for noisy_key in [noise_lease, noise_job, noise_stats] {
    assert!(
      !sys_cfg
        .key_range_li
        .iter()
        .any(|(start, end)| noisy_key >= *start && noisy_key < *end),
      "dedicated sys control subscription must skip noise table key {noisy_key:?}"
    );
  }

  let mut tenant_key = vec![b's', 8];
  tenant_key.extend_from_slice(&42_u64.to_be_bytes());
  tenant_key.extend_from_slice(&sys_table_id::TENANT.get().to_be_bytes());
  tenant_key.push(b'r');
  tenant_key.extend_from_slice(&42_u64.to_be_bytes());

  let bad_r03_key = vec![b's', 0xff, 0x01];
  let ts1 = Tso::new(10);
  let ts2 = Tso::new(20);
  let batch = [
    CdcChange::put(tenant_key, b"corrupt-srow".to_vec(), Tso::ZERO, ts1),
    CdcChange::put(bad_r03_key, vec![1], Tso::ZERO, ts2),
  ];
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(&batch, &mut out);
  for engine in EngineId::CORE {
    assert!(out.contains(&(
      InvalidationKey::OrgRevoked {
        org_id: OrgId::new(42),
        engine,
      },
      ts1
    )));
  }
  assert!(out.contains(&(InvalidationKey::All, ts2)));
  Ok(())
}
