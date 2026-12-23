//! Infra-core wakeup latency and clean shutdown of a closed invalidation source.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EngineCtx, instance::InvalidationRx};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use hio_chan::mpmc;
use hio_exec::sleep;

use crate::topology as support_topology;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_msg() -> CatalogInvalidation {
  CatalogInvalidation::Table {
    org_id: 3,
    db_id: 4,
    schema_id: 5,
    table_id: 6,
    new_epoch: 7,
  }
}

fn expected_key() -> InvalidationKey {
  InvalidationKey::Table {
    org_id: OrgId::new(3),
    db_id: DatabaseId::new(4),
    schema_id: SchemaId::new(5),
    table_id: TableId::new(6),
    new_epoch: 7,
  }
}

#[test]
fn local_invalidation_wakes_the_infra_core_without_sleep_latency() -> TestResult {
  // A round trip through the old drain-then-sleep loop costs one full 10ms
  // timer; a select on the source wakes on the send itself.
  const ROUND_CNT: usize = 30;
  const MEDIAN_ROUND_BUDGET: Duration = Duration::from_millis(5);
  const TOTAL_BUDGET: Duration = Duration::from_millis(2_000);

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_close, stop) = mpmc::null_async();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    let (round_tx, round_rx) = mpmc::bounded_async::<Vec<Duration>>(1);
    let cfg = AnyDbConfig {
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let worker =
      move |_worker: usize, engine: Rc<EngineCtx<ScopedMemKvStore>>, mut inv: InvalidationRx| {
        let src_tx = src_tx.clone();
        let round_tx = round_tx.clone();
        async move {
          engine
            .ensure_org_dbs_loaded(OrgId::new(3), TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?;
          let mut round_dur_li = Vec::with_capacity(ROUND_CNT - 1);
          for round in 0..ROUND_CNT {
            let start = Instant::now();
            src_tx
              .send(sample_msg())
              .await
              .map_err(|_| String::from("source closed"))?;
            let (event, elapsed) = loop {
              let event = inv.recv().await.map_err(|err| err.to_string())?;
              let elapsed = start.elapsed();
              let key = event.invalidation().ok_or("invalidation payload")?;
              if key == InvalidationKey::NodeLease {
                continue;
              }
              break (key, elapsed);
            };
            if event != expected_key() {
              return Err(format!("unexpected key: {event:?}"));
            }
            // Exclude the cold first round that still publishes the node lease.
            if round > 0 {
              round_dur_li.push(elapsed);
            }
          }
          round_tx
            .send(round_dur_li)
            .await
            .map_err(|_| String::from("round channel closed"))?;
          Ok(())
        }
      };
    let boot_li = support_topology::run_mock_topology(cfg, &stop, &src_rx, worker)?;
    assert_eq!(boot_li.len(), 2);
    let mut round_dur_li = round_rx.try_recv()?;
    let total: Duration = round_dur_li.iter().copied().sum();
    round_dur_li.sort_unstable();
    let median = round_dur_li[round_dur_li.len() / 2];
    assert!(
      median < MEDIAN_ROUND_BUDGET && total < TOTAL_BUDGET,
      "infra wakeups lagged: median={median:?}, total={total:?} for {} rounds",
      round_dur_li.len()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dropped_source_shuts_the_infra_core_down_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_close, stop) = mpmc::null_async();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    // The receiver sees a permanently closed source; the loop must park on the
    // periodic timer instead of spinning on the ready closed receiver.
    drop(src_tx);
    let cfg = AnyDbConfig {
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let worker =
      |_worker: usize, _engine: Rc<EngineCtx<ScopedMemKvStore>>, _inv: InvalidationRx| async move {
        sleep(Duration::from_millis(30)).await;
        Ok::<(), String>(())
      };
    let boot_li = support_topology::run_mock_topology(cfg, &stop, &src_rx, worker)?;
    assert_eq!(boot_li.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
