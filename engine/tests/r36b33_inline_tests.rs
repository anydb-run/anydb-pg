//! Embedded engine usage metering tests over real SQL execution.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_rel_sys::UsageDeltaRow;
use anydb_spi_rel::RelRow;
use anydb_spi_type::EngineId;
use anydb_usage::{
  HOUR_MS, UsageStore, UsageTarget, all_colocated_range, channel_pair, decode_usage_delta_row,
  parse_colocated_usage_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn statement_writes_and_bytes_bucket_by_commit_hour() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let sys_codec = cluster.register_keyspace("anydb")?;
    let pg_codec = cluster.register_keyspace("anydb_pg")?;
    let sys_client = cluster.scoped(sys_codec.clone());
    let pg_client = cluster.scoped(pg_codec.clone());
    let cfg = AnyDbConfig {
      keyspace: String::from("anydb_pg"),
      ..AnyDbConfig::default()
    };
    let engine = Rc::new(EngineCtx::from_backends_with_keyspace(
      pg_client, pg_codec, sys_client, sys_codec, &cfg,
    )?);
    let (sender, receiver) = channel_pair(8);
    engine.set_usage_sink(sender.sink());
    let mut collector = receiver.into_collector_with_id(1, 1, EngineId::PG);
    let (org, db, root) = engine
      .seed(
        "usage_org",
        "usage_db",
        "usage_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, root)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let budget = TimeoutBudget::empty();
    let hour_a = 1_000_u64;
    let hour_b = 1_001_u64;

    cluster.store().set_clock(HlcTs::new(999 * HOUR_MS, 0));
    sess
      .execute_simple(
        "CREATE TABLE metered (id bigint PRIMARY KEY, pad text)",
        budget,
        &abort,
      )
      .await
      .map_err(|d| d.message.to_string())?;

    cluster.store().set_clock(HlcTs::new(hour_a * HOUR_MS, 0));
    sess
      .execute_simple(
        "INSERT INTO metered VALUES (1, repeat('a', 128))",
        budget,
        &abort,
      )
      .await
      .map_err(|d| d.message.to_string())?;

    cluster.store().set_clock(HlcTs::new(hour_b * HOUR_MS, 0));
    sess
      .execute_simple(
        "INSERT INTO metered VALUES (2, repeat('b', 256))",
        budget,
        &abort,
      )
      .await
      .map_err(|d| d.message.to_string())?;

    engine.flush_local_usage();
    let store = engine.usage_store()?;
    assert!(collector.flush(&store, budget, &abort).await? >= 2);
    let target = UsageTarget::Engine(EngineId::PG);
    let rows = store
      .scan_range(target, &all_colocated_range(), budget, &abort)
      .await?;
    let mut saw_a = false;
    let mut saw_b = false;
    for row in rows {
      let Some((_, table_id, tag)) = parse_colocated_usage_key(&row.key) else {
        continue;
      };
      if tag != b'r' || table_id != UsageDeltaRow::TABLE {
        continue;
      }
      let delta = decode_usage_delta_row(&row.value)?;
      if delta.hour_ts == hour_a {
        assert!(delta.byte_cnt > 0);
        assert!(delta.out_byte > 0);
        saw_a = true;
      } else if delta.hour_ts == hour_b {
        assert!(delta.byte_cnt > 0);
        assert!(delta.out_byte > 0);
        saw_b = true;
      }
    }
    assert!(saw_a && saw_b, "both statement hours must be present");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
