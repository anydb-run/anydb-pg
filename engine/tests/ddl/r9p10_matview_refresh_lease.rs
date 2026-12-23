//! A crashed materialized-view refresh holder loses its fence once the lease
//! expires so a peer node can take over, while a live lease rejects peers.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::MeshLockWake;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup, engine::DEFAULT_SCHEMA_ID,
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

fn read_u32(payload: &[u8], pos: &mut usize) -> Result<u32, String> {
  let end = pos.checked_add(4).ok_or("offset overflow")?;
  let raw: [u8; 4] = payload
    .get(*pos..end)
    .ok_or("truncated view payload")?
    .try_into()
    .map_err(|_| String::from("bad view payload field"))?;
  *pos = end;
  Ok(u32::from_be_bytes(raw))
}

fn skip(payload: &[u8], pos: &mut usize, len: usize) -> Result<(), String> {
  let end = pos.checked_add(len).ok_or("offset overflow")?;
  if payload.get(*pos..end).is_none() {
    return Err(String::from("truncated view payload"));
  }
  *pos = end;
  Ok(())
}

/// Rewrites the trailing refresh fence of an encoded `SYS_META_VIEW` payload.
fn rewrite_view_fence(payload: &[u8], fence: Option<RefreshFence>) -> Result<Vec<u8>, String> {
  let mut pos = 0_usize;
  if payload.get(pos) != Some(&1) {
    return Err(String::from("unsupported view payload version"));
  }
  pos += 1;
  let col_cnt = read_u32(payload, &mut pos)? as usize;
  for _ in 0..col_cnt {
    let name_len = read_u32(payload, &mut pos)? as usize;
    skip(payload, &mut pos, name_len)?;
    skip(payload, &mut pos, 4)?;
    skip(payload, &mut pos, 1)?;
  }
  let query_len = read_u32(payload, &mut pos)? as usize;
  skip(payload, &mut pos, query_len)?;
  skip(payload, &mut pos, 1)?;
  let backing_tag = payload.get(pos).copied().ok_or("truncated view payload")?;
  pos += 1;
  match backing_tag {
    0 => {}
    1 => skip(payload, &mut pos, 8)?,
    _ => return Err(String::from("invalid backing table tag")),
  }
  skip(payload, &mut pos, 1 + 8)?;
  let mut out = payload[..pos].to_vec();
  match fence {
    None => out.push(0),
    Some((owner, expire_ms, token)) => {
      out.push(1);
      out.extend_from_slice(&owner);
      out.extend_from_slice(&expire_ms.to_be_bytes());
      out.extend_from_slice(&token.to_be_bytes());
    }
  }
  Ok(out)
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
    let auth = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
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
    let auth = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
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
