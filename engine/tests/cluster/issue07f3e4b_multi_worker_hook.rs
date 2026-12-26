//! Wire cancel hooks registered by several worker cores on one engine.
//!
//! A later worker registration must not replace an earlier one, and a trusted
//! node broadcast must reach every registered worker.

use std::{error, rc::Rc};

use anydb_base::{
  DatabaseId, LeaseOwnerId, OrgId, TimeoutBudget, TimeoutCeiling, Tso, tso_physical_ms,
};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_net::{CancelRegistry, encode_pid, pid_node_id};
use anydb_pg_engine::{
  AnyDbConfig, EngineCtx,
  cdc_feed::BackgroundCdcFeed,
  cluster::{EmbedCancelListener, LocalAbortHook},
};
use anydb_pg_server::{CancelSecret, IdlePoolGroup, cluster::CancelListenerSpi};
use hio::{MockRuntime, Runtime};
use stack::on_test_stack;

use crate::{
  cdc_invalidation::{build_test_session, park_real_sessions},
  stack, support,
};
type TestResult = Result<(), Box<dyn error::Error>>;

/// Registers one token registry as the hook of `worker`.
fn register(
  engine: &EngineCtx<ScopedMemKvStore>,
  worker: usize,
  pid: u32,
  secret: &[u8],
) -> hio_sync::AbortToken {
  let registry = CancelRegistry::new().expect("registry");
  let token = registry.register(pid, secret);
  engine.register_local_abort_hook(
    worker,
    LocalAbortHook::new(registry, IdlePoolGroup::default()),
  );
  token
}

async fn stage(
  engine: &EngineCtx<ScopedMemKvStore>,
  pid: u32,
  reason: CancelReason,
) -> Result<(), Box<dyn error::Error>> {
  let ts = engine.probe().tso.tso().await?;
  let signal = CancelSignal {
    origin_id: LeaseOwnerId::default(),
    expire_ts_ms: tso_physical_ms(ts).saturating_add(30_000),
    pid,
    reason,
    auth: CancelAuth::Trusted,
  };
  engine
    .probe()
    .kv
    .put_cancel_signal(
      u64::from(pid_node_id(pid)),
      pid,
      &signal,
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

#[test]
fn later_worker_registration_keeps_the_earlier_hook() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      engine
        .seed("hook_t", "hook_db", "hook_u", TimeoutCeiling::default())
        .await?;
      let node_pid = engine.node_pid_u32();
      let pid_a = encode_pid(engine.node_id_wire(), 0, 101);
      let pid_b = encode_pid(engine.node_id_wire(), 1, 102);

      let token_a = register(&engine, 0, pid_a, b"aaaa");
      let token_b = register(&engine, 1, pid_b, b"bbbb");
      assert!(
        !token_a.is_aborted() && !token_b.is_aborted(),
        "registration must not fire a cancel"
      );

      // A node-wide terminate reaches every worker hook, not just the last
      // one registered.
      stage(&engine, node_pid, CancelReason::Terminate).await?;
      let mut listener =
        EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&engine)).await?;
      listener.poll().await?;
      assert!(
        token_a.is_aborted(),
        "worker zero must observe the broadcast"
      );
      assert!(
        token_b.is_aborted(),
        "worker one must observe the broadcast"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn targeted_pid_aborts_only_its_owning_worker() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      engine
        .seed("hook2_t", "hook2_db", "hook2_u", TimeoutCeiling::default())
        .await?;
      let pid_a = encode_pid(engine.node_id_wire(), 0, 201);
      let pid_b = encode_pid(engine.node_id_wire(), 1, 202);

      let token_a = register(&engine, 0, pid_a, b"aaaa");
      let token_b = register(&engine, 1, pid_b, b"bbbb");
      stage(&engine, pid_a, CancelReason::Cancel).await?;
      let mut listener =
        EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&engine)).await?;
      listener.poll().await?;
      assert!(token_a.is_aborted(), "the owning worker must be aborted");
      assert!(
        !token_b.is_aborted(),
        "a sibling worker must not abort another pid"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn parked_db_terminate_covers_every_matching_session() -> TestResult {
  on_test_stack(|| {
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let org = OrgId::new(31);
      let db = DatabaseId::new(41);
      let other_db = DatabaseId::new(42);
      let other_org = OrgId::new(32);
      let idle = IdlePoolGroup::default();
      let mut fx = park_real_sessions(
        &idle,
        [
          (301, org, db),
          (302, org, db),
          (303, org, other_db),
          (304, other_org, db),
        ]
        .into_iter()
        .map(|(pid, owner, database)| {
          build_test_session(
            pid,
            owner,
            database,
            Tso::new(u64::from(pid)),
            CancelSecret::Mac([7; 4]),
          )
        })
        .collect(),
      )
      .await?;
      engine
        .register_local_abort_hook(0, LocalAbortHook::new(CancelRegistry::new()?, idle.clone()));
      assert_eq!(engine.local_db_session_cnt(org, db), 2);
      assert_eq!(engine.terminate_local_db_sessions(org, db), 2);
      let mut aborted: Vec<u64> = fx.pool.sweep().resumed_ids().collect();
      aborted.sort_unstable();
      assert_eq!(aborted, vec![301, 302]);
      assert!(fx.slots.contains_pid(303) && fx.slots.contains_pid(304));
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn parked_activity_lists_complete_fields() -> TestResult {
  on_test_stack(|| {
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let org = OrgId::new(51);
      let db = DatabaseId::new(61);
      let idle = IdlePoolGroup::default();
      let _fx = park_real_sessions(
        &idle,
        vec![build_test_session(
          401,
          org,
          db,
          Tso::new(9),
          CancelSecret::Mac([7; 4]),
        )],
      )
      .await?;
      engine
        .register_local_abort_hook(0, LocalAbortHook::new(CancelRegistry::new()?, idle.clone()));
      let rows = engine.cluster_activity_all_li();
      let row = rows
        .iter()
        .find(|row| row.pid == 401)
        .ok_or("parked session missing from pg_stat_activity")?;
      assert_eq!(row.org_id, org);
      assert_eq!(row.db_id, db);
      assert_eq!(row.datid, 61);
      assert_eq!(row.pid, 401);
      assert_eq!(row.state, "idle");
      assert_eq!(row.backend_type, "client backend");
      assert!(row.datname.is_empty());
      assert!(row.usename.is_empty());
      assert!(row.application_name.is_empty());
      assert!(row.query.is_empty());
      assert_eq!(row.backend_start, 0);
      assert!(row.xact_start.is_none());
      assert!(row.wait_event.is_none());
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
