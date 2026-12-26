//! A crashed materialized-view refresh holder loses its fence once the lease
//! expires so a peer node can take over, while a live lease rejects peers.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::MeshLockWake;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup, engine::DEFAULT_SCHEMA_ID,
};
use hio::MockRuntime;
use support::unique_node_id;

use crate::{
  ddl_error::run_err,
  ddl_query::{cell, run},
  probe_store::ProbeStore,
  support::{self, SimEngine},
};

type TestResult = Result<(), Box<dyn error::Error>>;
type RefreshFence = ([u8; 16], u64, u64);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct ViewWire(
  Vec<(String, u32, bool)>,
  String,
  bool,
  Option<u64>,
  bool,
  u64,
  #[icode(default)] Option<RefreshFence>,
);

/// Rewrites the trailing refresh fence of an encoded `SYS_META_VIEW` payload.
fn rewrite_view_fence(payload: &[u8], fence: Option<RefreshFence>) -> Result<Vec<u8>, String> {
  let mut wire: ViewWire =
    icode::decode(payload).map_err(|err| format!("corrupt view payload: {err}"))?;
  wire.6 = fence;
  Ok(icode::encode(&wire))
}

#[test]
fn crashed_refresh_lease_expires_and_peer_takes_over() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      client,
      keyspace.clone(),
      &cfg,
    )?);
    let (org, db, role) = engine
      .seed(
        "r9p10_lease_org",
        "r9p10_lease_db",
        "r9p10_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run(
      &mut session,
      "CREATE TABLE mv_lease_src (id int8 PRIMARY KEY, val text)",
    )
    .await?;
    run(&mut session, "INSERT INTO mv_lease_src VALUES (1, 'one')").await?;
    run(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_lease AS SELECT id, val FROM mv_lease_src",
    )
    .await?;
    let view = engine
      .probe()
      .dir
      .borrow()
      .view_in(
        OrgId::new(org.tenant_id),
        db.db_id,
        DEFAULT_SCHEMA_ID,
        "mv_lease",
      )
      .cloned()
      .ok_or("missing mv_lease")?;
    let view_id = u64::from(view.meta.view_id);
    let epoch_before = view.refresh_epoch;
    let budget = TimeoutBudget::empty();
    let obj = engine
      .probe()
      .kv
      .get_view(
        OrgId::new(org.tenant_id),
        db.db_id,
        DEFAULT_SCHEMA_ID,
        view_id,
        budget,
      )
      .await?
      .ok_or("missing persisted mv_lease row")?;
    let now_ms = tso_physical_ms(engine.probe().tso.tso().await?);
    let expire_ms = now_ms.saturating_add(60_000);
    // Plant the fence a crashed foreign refresher would have left behind.
    let owner = [0xA5; 16];
    let token = 9_911;
    let mut crashed = obj.clone();
    crashed.payload = rewrite_view_fence(&obj.payload, Some((owner, expire_ms, token)))?;
    engine.probe().kv.put_view(&crashed, budget).await?;

    run(&mut session, "INSERT INTO mv_lease_src VALUES (2, 'two')").await?;

    let peer = Rc::new(EngineCtx::from_backend_with_keyspace_and_wake(
      engine.backend.clone(),
      keyspace,
      &cfg,
      unique_node_id()?,
      Rc::new(MeshLockWake::new()?),
    )?);
    peer.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    peer
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, budget)
      .await?;
    let mut peer_session = EmbedSqlSession::new(Rc::clone(&peer), auth);
    let rejected = run_err(&mut peer_session, "REFRESH MATERIALIZED VIEW mv_lease").await?;
    assert_eq!(
      rejected.sqlstate, "40001",
      "a live refresh lease must reject a peer refresh"
    );

    metric.ts_offset_ms.set(60_001);
    run(&mut peer_session, "REFRESH MATERIALIZED VIEW mv_lease").await?;

    let rows = run(
      &mut peer_session,
      "SELECT id, val FROM mv_lease ORDER BY id",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 2);
    assert_eq!(cell(&rows, 0, 1), "one");
    assert_eq!(cell(&rows, 1, 1), "two");

    let after = peer
      .probe()
      .dir
      .borrow()
      .view_in(
        OrgId::new(org.tenant_id),
        db.db_id,
        DEFAULT_SCHEMA_ID,
        "mv_lease",
      )
      .cloned()
      .ok_or("missing refreshed mv_lease")?;
    assert!(after.refresh_fence.is_none());
    assert_eq!(after.refresh_epoch, epoch_before + 1);
    Ok(())
  })
}

#[test]
fn standalone_refresh_does_not_wait_for_schema_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "r9p10_standalone_org",
        "r9p10_standalone_db",
        "r9p10_standalone_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run(
      &mut session,
      "CREATE TABLE mv_standalone_src (id int8 PRIMARY KEY, val text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO mv_standalone_src VALUES (1, 'one')",
    )
    .await?;
    run(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_standalone AS SELECT id, val FROM mv_standalone_src",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO mv_standalone_src VALUES (2, 'two')",
    )
    .await?;

    let peer = Rc::new(engine.clone_node(&cfg)?);
    peer.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    peer
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let mut peer_session = EmbedSqlSession::new(Rc::clone(&peer), auth);
    run(&mut peer_session, "REFRESH MATERIALIZED VIEW mv_standalone").await?;

    let rows = run(
      &mut peer_session,
      "SELECT id, val FROM mv_standalone ORDER BY id",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 2);
    assert_eq!(cell(&rows, 1, 1), "two");
    Ok(())
  })
}
