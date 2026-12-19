//! Infra-core periodic reclamation of historical SSI epoch keys.

mod support;

use std::{error, rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{Catalog, NodeLease, node_lease_key};
use anydb_index::Handle;
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{AnyDbBuilder, EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use anydb_store::{row_prefix, ssi_write_key};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn raw_get(
  client: &MockTiKvClient,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let ts = client.tso().await?;
  let value_li = client
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?;
  Ok(value_li.into_iter().next().flatten())
}

#[test]
fn infra_tick_reclaims_historical_ssi_epochs_and_keeps_active_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(7),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let (engine, cluster) = support::engine_parts(&cfg)?;
    let engine = Rc::new(engine);
    let (org, db, role) = engine
      .seed("ssi_gc", "ssi_gc_db", "admin", TimeoutCeiling::default())
      .await?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org.clone(), db.clone(), role).identity);
    exec(
      &mut session,
      "CREATE TABLE ssi_gc_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut session, "INSERT INTO ssi_gc_t (id, v) VALUES (1, 1)").await?;
    exec(&mut session, "COMMIT").await?;
    let watermark = Tso::new(engine.probe().tso.tso().await?);
    exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut session, "INSERT INTO ssi_gc_t (id, v) VALUES (2, 2)").await?;
    exec(&mut session, "COMMIT").await?;

    let (phys, scope) = {
      let dir = engine.probe().dir.borrow();
      let table = dir
        .table(org.org_id, db.db_id, "ssi_gc_t")
        .ok_or("created table is missing")?;
      (table.meta.phys_table_id, table.meta.scope_id)
    };
    let epoch_key = |id: i64| {
      let mut row = row_prefix(phys, scope);
      row.extend_from_slice(&Handle::Int(id).encode_handle());
      ssi_write_key(phys, scope, &row)
    };
    let old_key = epoch_key(1);
    let new_key = epoch_key(2);
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let check_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    assert!(raw_get(&check_client, &old_key).await?.is_some());
    assert!(raw_get(&check_client, &new_key).await?.is_some());

    // A live peer pins the oldest active serializable snapshot between the two
    // commits, so only the older epoch key is historical.
    let catalog = Catalog::new(check_client.clone())?;
    let lease = NodeLease {
      node_id: NodeId::new(99).ok_or("invalid node id")?,
      owner_id: LeaseOwnerId::new([7; 16]),
      expire_ts_ms: u64::MAX,
      applied_control_ts: 0,
      oldest_active_start_ts: watermark.get(),
    };
    catalog
      .put_raw(
        &node_lease_key(99),
        &lease.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    drop(session);
    let engine = Rc::try_unwrap(engine).map_err(|_| "engine still shared")?;
    let mut instance: support::MockInstance = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO, Rc::new(cluster.clone()))
      .await?;
    instance.infra_tick().await?;
    instance.shutdown().await?;

    let check = MockTiKvClient::new(cluster, codec);
    assert!(
      raw_get(&check, &old_key).await?.is_none(),
      "historical epoch key below the active watermark must be reclaimed"
    );
    assert!(
      raw_get(&check, &new_key).await?.is_some(),
      "epoch key needed by the active snapshot must survive reclamation"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
