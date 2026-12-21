//! Embedded engine tests migrated from inline `cfg(test)` modules.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{
  DatabaseId, EngineKind, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
  now_us,
};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use anydb_usage::{
  HOUR_MS, UsageStore, UsageTarget, channel_pair, decode_raw_delta, decode_raw_hourly_key,
  raw_hour_range,
};
use hio::{MockRuntime, time::try_set_wall_clock_us};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_engine() -> Rc<EngineCtx<MockTiKvClient>> {
  let cluster = MockCluster::new();
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r36p28");
  let engine = EngineCtx::from_backend(
    MockTiKvClient::new(cluster, keyspace),
    &AnyDbConfig::default(),
  )
  .expect("test engine");
  Rc::new(engine)
}

fn test_auth() -> SessionIdentity {
  SessionIdentity {
    engine: EngineKind::Pg,
    org_id: OrgId::new(1),
    org_name: LocalHipStr::from("org"),
    db_id: DatabaseId::new(1),
    db_name: LocalHipStr::from("db"),
    role_id: RoleId::new(1),
    user_id: None,
    role_name: LocalHipStr::from("role"),
    scope: RoleScope::DatabaseScoped,
    is_superuser: false,
    can_replicate: false,
    require_tls: false,
    org_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn register_engine_refreshes_existing_weak() {
  let old = test_engine();
  let new = test_engine();
  let auth = test_auth();
  EngineCtx::seed_stale_subscription_engine_for_test(&old, &new);
  EngineCtx::register_subscription_engine_for_test(&new, &auth);
  let (found, found_auth) = new.lookup_subscription_engine_for_test(auth.org_id, auth.db_id);
  let found = found.expect("registered engine");
  assert!(Rc::ptr_eq(&found, &new));
  assert!(found_auth.is_some());
}

thread_local! {
  static READ_ROWS: Cell<u64> = const { Cell::new(0) };
}

fn take_rows(_: &MockTiKvClient) -> u64 {
  READ_ROWS.with(|rows| rows.replace(0))
}

#[test]
fn read_rows_and_bytes_use_the_same_statement_hour() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    let pg_meta = cluster.add_keyspace("anydb_pg");
    let raw_id = pg_meta.id.ok_or("pg keyspace id")?;
    let pg_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF))?;
    let pg_codec = KeyspaceCodec::new(pg_id, &pg_meta.name);
    let sys_client = MockTiKvClient::new(cluster.clone(), sys_codec);
    let pg_client = MockTiKvClient::new(cluster.clone(), pg_codec);
    let cfg = AnyDbConfig {
      keyspace: String::from("anydb_pg"),
      ..AnyDbConfig::default()
    };
    let mut engine = EngineCtx::from_backends(pg_client, sys_client, &cfg)?;
    engine.set_read_row_take_fn_for_test(take_rows);
    let engine = Rc::new(engine);
    let (sender, receiver) = channel_pair(8);
    engine.set_usage_sink(sender.sink());
    let mut collector = receiver.into_collector_with_id(1, 1, EngineKind::Pg);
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
      auth_lookup(org, db, root).identity,
    );
    let saved_us = u64::try_from(now_us()).unwrap_or(0);
    let hour_a = 1_000_u64;
    let hour_b = 1_001_u64;
    try_set_wall_clock_us(hour_a * HOUR_MS * 1_000)?;
    READ_ROWS.with(|rows| rows.set(2));
    sess.note_statement_done_for_test();
    try_set_wall_clock_us(hour_b * HOUR_MS * 1_000)?;
    READ_ROWS.with(|rows| rows.set(3));
    sess.note_statement_done_for_test();
    engine.flush_local_usage();
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let store = engine.usage_store()?;
    assert!(collector.flush(&store, budget, &abort).await? >= 2);
    let target = UsageTarget::Engine(EngineKind::Pg);
    let rows = store
      .scan_range(target, &raw_hour_range(hour_a, hour_b + 1), budget, &abort)
      .await?;
    let mut saw_a = false;
    let mut saw_b = false;
    for row in rows {
      let key = decode_raw_hourly_key(&row.key).ok_or("raw key")?;
      let delta = decode_raw_delta(&row.value)?;
      if key.hour == hour_a {
        assert_eq!(delta.read_row_cnt, 2);
        saw_a = true;
      } else if key.hour == hour_b {
        assert_eq!(delta.read_row_cnt, 3);
        saw_b = true;
      }
    }
    assert!(saw_a && saw_b, "both statement hours must be present");
    let _ = try_set_wall_clock_us(saved_us);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
