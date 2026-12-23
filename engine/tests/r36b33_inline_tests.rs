//! Embedded engine tests migrated from inline `cfg(test)` modules.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{DatabaseId as AnydbBaseDatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, now_us};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_rel_sys::UsageDeltaRow;
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId, EngineId, KeyspaceCodec, KeyspaceId, PrincipalId, TenantId};
use anydb_usage::{
  HOUR_MS, UsageStore, UsageTarget, all_colocated_range, channel_pair, decode_usage_delta_row,
  parse_colocated_usage_key,
};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_engine() -> Rc<EngineCtx<ScopedMemKvStore>> {
  let cluster = MockKvCluster::new();
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r36p28");
  let store = cluster.scoped(keyspace.clone());
  let engine = EngineCtx::from_backend_with_keyspace(store, keyspace, &AnyDbConfig::default())
    .expect("engine");
  Rc::new(engine)
}

fn test_auth() -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::ROOT,
    tenant_name: Box::from("org"),
    db_id: DatabaseId::new(1),
    db_name: Box::from("db"),
    principal_id: PrincipalId::new(1).expect("principal"),
    principal_name: Box::from("role"),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

#[test]
fn register_engine_refreshes_existing_weak() {
  let old = test_engine();
  let new = test_engine();
  let auth = test_auth();
  EngineCtx::seed_stale_subscription_engine_for_test(&old, &new);
  EngineCtx::register_subscription_engine_for_test(&new, &auth);
  let (found, found_auth) = new.lookup_subscription_engine_for_test(
    OrgId::new(auth.tenant_id.get()),
    AnydbBaseDatabaseId::new(auth.db_id.get()),
  );
  let found = found.expect("registered engine");
  assert!(Rc::ptr_eq(&found, &new));
  assert!(found_auth.is_some());
}

thread_local! {
  static READ_ROWS: Cell<u64> = const { Cell::new(0) };
}

fn take_rows(_: &ScopedMemKvStore) -> u64 {
  READ_ROWS.with(|rows| rows.replace(0))
}

#[test]
fn read_rows_and_bytes_use_the_same_statement_hour() -> TestResult {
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
    let mut engine =
      EngineCtx::from_backends_with_keyspace(pg_client, pg_codec, sys_client, sys_codec, &cfg)?;
    engine.set_read_row_take_fn_for_test(take_rows);
    let engine = Rc::new(engine);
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
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, root).identity);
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
        assert_eq!(delta.req_cnt, 2);
        saw_a = true;
      } else if delta.hour_ts == hour_b {
        assert_eq!(delta.req_cnt, 3);
        saw_b = true;
      }
    }
    assert!(saw_a && saw_b, "both statement hours must be present");
    let _ = try_set_wall_clock_us(saved_us);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
