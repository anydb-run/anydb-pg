//! Ready-batch draining and shared readiness wake of the catalog feeds.

use core::{cell::RefCell, error};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{OrgId, Tso};
use anydb_cdc::{CdcChange, CdcChangeBatch, PipelineCfg};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_rel_sys::{TenantRow, TenantRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelKey, RelRow};
use anydb_spi_type::{KeyspaceCodec, KeyspaceSlot};
use hio_sync::Notify;

use crate::{cdc::rt, support};

type TestResult = Result<(), Box<dyn error::Error>>;

thread_local! {
  /// Batches handed to the next `next` calls of any feed on this test thread.
  static BATCH_QUEUE: RefCell<VecDeque<CdcChangeBatch>> = const { RefCell::new(VecDeque::new()) };
  /// Wake handles supplied by every opened catalog feed.
  static OPENED_WAKE: RefCell<Vec<Rc<Notify>>> = const { RefCell::new(Vec::new()) };
}

/// Feed that returns queued batches and then reports an empty feed.
struct BurstFeed;

impl CdcFeedSpi for BurstFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(BATCH_QUEUE.with(|queue| queue.borrow_mut().pop_front()))
  }

  fn abort(&mut self) {}
}

impl<B: KvStore + Clone + 'static> CdcOpen<B> for BurstFeed {
  fn open(
    _store: &B,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> anydb_pg_engine::Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }

  fn open_with_wake(
    _store: &B,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
    wake: Rc<Notify>,
  ) -> anydb_pg_engine::Result<RuntimeCdcFeed<Self>> {
    OPENED_WAKE.with(|wake_li| wake_li.borrow_mut().push(wake));
    Ok(RuntimeCdcFeed::new(Self))
  }
}

fn tenant_put_key(org: u64) -> Vec<u8> {
  let key = TenantRowKey { tenant_id: org };
  let shard = key.shard_key();
  let handle = key.to_handle();
  let mut out = Vec::with_capacity(2 + shard.len() + 9 + handle.len());
  out.push(b's');
  out.push(u8::try_from(shard.len()).unwrap_or(0));
  out.extend_from_slice(shard.as_slice());
  out.extend_from_slice(&TenantRow::TABLE.get().to_be_bytes());
  out.push(b'r');
  out.extend_from_slice(&handle);
  out
}

fn org_batch(org: u64, ts: Tso) -> CdcChangeBatch {
  CdcChangeBatch {
    slot: KeyspaceSlot::Sys,
    resolved_ts: ts,
    change_li: vec![CdcChange::put(
      tenant_put_key(org),
      vec![b'x'],
      Tso::ZERO,
      ts,
    )],
  }
}

#[test]
fn one_tick_drains_every_ready_batch_and_shares_the_wake() -> TestResult {
  BATCH_QUEUE.with(|queue| queue.borrow_mut().clear());
  OPENED_WAKE.with(|wake_li| wake_li.borrow_mut().clear());
  rt()?.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let pg = cluster.scoped(support::resolve_keyspace(&cluster, &cfg)?);
    let sys_cfg = AnyDbConfig {
      keyspace: format!("{}_sys", cfg.keyspace_prefix()),
      ..cfg.clone()
    };
    let sys = cluster.scoped(support::resolve_keyspace(&cluster, &sys_cfg)?);
    let engine = support::MockEngine::from_backends(pg, sys, &cfg)?;
    let mut instance: AnyDbInstance<ScopedMemKvStore, BurstFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let wake = instance.infra_wake();
    let opened_li = OPENED_WAKE.with(|wake_li| wake_li.borrow().clone());
    assert!(
      opened_li.len() >= 2,
      "both the catalog and system feeds must open with a wake"
    );
    assert!(
      opened_li.iter().all(|opened| Rc::ptr_eq(opened, &wake)),
      "all opened feeds must share the instance readiness wake"
    );

    let first_ts = Tso::new(100);
    let second_ts = Tso::new(200);
    BATCH_QUEUE.with(|queue| {
      let mut queue = queue.borrow_mut();
      queue.push_back(org_batch(11, first_ts));
      queue.push_back(org_batch(12, second_ts));
    });
    instance.infra_tick().await?;
    let engine = instance.engine_handle();
    assert_eq!(
      engine.revoke_status(OrgId::new(11)).committed_ts,
      first_ts,
      "the first ready batch must be consumed"
    );
    assert_eq!(
      engine.revoke_status(OrgId::new(12)).committed_ts,
      second_ts,
      "the same tick must consume every remaining ready batch"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
