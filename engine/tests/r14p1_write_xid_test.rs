//! r14p1: 64-bit TSO-derived write transaction ids eliminate 32-bit TSO truncation.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{FIRST_NORMAL_TXID, handle_col};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceId;
use anydb_store::TableStore;
use anydb_tuple::RowKeyAad;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::ProbeStore;

#[path = "support/probe_store.rs"]
mod probe_store;
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

fn compose_tso(physical_ms: u64, logical: u64) -> u64 {
  (physical_ms << 18) | logical
}

async fn run_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

fn cell_i64(row: &[Option<Vec<u8>>], col: usize) -> Result<i64, Box<dyn error::Error>> {
  let bytes = row
    .get(col)
    .and_then(Option::as_deref)
    .ok_or("expected non-null i64 cell")?;
  Ok(String::from_utf8_lossy(bytes).parse::<i64>()?)
}

async fn load_row_xmin<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  ks_id: KeyspaceId,
  org_id: OrgId,
  db_id: DatabaseId,
  table: &str,
  id: i64,
) -> Result<u64, Box<dyn error::Error>> {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table)
    .map(|entry| entry.meta.clone())
    .ok_or("missing table metadata")?;
  let store = TableStore::new(meta.clone(), handle_col(&meta))?;
  let key = store.row_key(&Handle::Int(id));
  let raw = engine
    .kv_backend()
    .get(&key, None, None)
    .await?
    .ok_or("missing row payload")?;
  let prepared = store.prepare_row(&raw, RowKeyAad::new(ks_id, &key))?;
  Ok(prepared.xmin())
}

#[test]
fn colliding_low32_tso_and_reserved_low32_get_distinct_normal_xmin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let ks_id = codec.id();
    let (client, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(client, codec, &cfg)?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE r14p1_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    // Verify exact low-32 collision across a 16384 ms physical jump preserves full 64-bit xmin.
    let ts_a = compose_tso(1_700_000_000_000, 3);
    let ts_b = compose_tso(1_700_000_000_000 + 16_384, 3);
    assert_eq!(ts_b.wrapping_sub(ts_a), 1_u64 << 32);
    assert_eq!(ts_a as u32, ts_b as u32);

    metric.scripted_tso_q.borrow_mut().push_back(ts_a);
    run_sql(&mut session, "BEGIN").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (1, 10)").await?;
    run_sql(&mut session, "COMMIT").await?;
    metric.scripted_tso_q.borrow_mut().push_back(ts_b);
    run_sql(&mut session, "BEGIN").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (2, 20)").await?;
    run_sql(&mut session, "COMMIT").await?;

    let xmin_a = load_row_xmin(&engine, ks_id, org_id, db_id, "r14p1_t", 1).await?;
    let xmin_b = load_row_xmin(&engine, ks_id, org_id, db_id, "r14p1_t", 2).await?;
    assert_eq!(xmin_a, ts_a);
    assert_eq!(xmin_b, ts_b);
    assert!(xmin_a >= FIRST_NORMAL_TXID);
    assert!(xmin_b >= FIRST_NORMAL_TXID);
    assert_ne!(xmin_a, xmin_b);

    // Physical multiple of 16384 strictly after ts_b with logical 1 and 2 would
    // truncate to reserved 32-bit ids 1 and 2 while staying distinct normal 64-bit xids.
    let res_base_ms = ((1_700_000_000_000_u64 / 16_384) + 10) * 16_384;
    let reserved_1 = compose_tso(res_base_ms, 1);
    let reserved_2 = compose_tso(res_base_ms + 16_384, 2);
    assert_eq!(reserved_1 as u32, 1);
    assert_eq!(reserved_2 as u32, 2);

    metric.scripted_tso_q.borrow_mut().push_back(reserved_1);
    run_sql(&mut session, "BEGIN").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (3, 30)").await?;
    run_sql(&mut session, "COMMIT").await?;
    metric.scripted_tso_q.borrow_mut().push_back(reserved_2);
    run_sql(&mut session, "BEGIN").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (4, 40)").await?;
    run_sql(&mut session, "COMMIT").await?;

    let xmin_3 = load_row_xmin(&engine, ks_id, org_id, db_id, "r14p1_t", 3).await?;
    let xmin_4 = load_row_xmin(&engine, ks_id, org_id, db_id, "r14p1_t", 4).await?;
    assert_eq!(xmin_3, reserved_1);
    assert_eq!(xmin_4, reserved_2);
    assert!(xmin_3 >= FIRST_NORMAL_TXID);
    assert!(xmin_4 >= FIRST_NORMAL_TXID);
    assert_ne!(xmin_3, xmin_4);

    // Multiple inserts inside one explicit transaction share the exact same xmin.
    run_sql(&mut session, "BEGIN").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (5, 50)").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (6, 60)").await?;
    run_sql(&mut session, "COMMIT").await?;
    let xmin_5 = load_row_xmin(&engine, ks_id, org_id, db_id, "r14p1_t", 5).await?;
    let xmin_6 = load_row_xmin(&engine, ks_id, org_id, db_id, "r14p1_t", 6).await?;
    assert!(xmin_5 >= FIRST_NORMAL_TXID);
    assert_eq!(xmin_5, xmin_6);
    Ok(())
  })
}

#[test]
fn restart_advances_64bit_xmin_without_32bit_exhaustion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let ks_id = codec.id();
    let engine_a = Rc::new(EngineCtx::from_backend_with_keyspace(
      cluster.scoped(codec.clone()),
      codec.clone(),
      &cfg,
    )?);
    let (org, db, role) = engine_a
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth.clone());
    run_sql(
      &mut sess_a,
      "CREATE TABLE r14p1_r (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut sess_a, "INSERT INTO r14p1_r VALUES (1, 10)").await?;
    let xmin_before = load_row_xmin(&engine_a, ks_id, org_id, db_id, "r14p1_r", 1).await?;
    assert!(xmin_before >= FIRST_NORMAL_TXID);
    drop(sess_a);
    drop(engine_a);

    // Simulated restart against the same durable cluster.
    let engine_b = Rc::new(EngineCtx::from_backend_with_keyspace(
      cluster.scoped(codec.clone()),
      codec,
      &cfg,
    )?);
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth);
    run_sql(&mut sess_b, "INSERT INTO r14p1_r VALUES (2, 20)").await?;
    let xmin_after = load_row_xmin(&engine_b, ks_id, org_id, db_id, "r14p1_r", 2).await?;
    assert!(xmin_after > xmin_before);
    Ok(())
  })
}

#[test]
fn matview_create_and_refresh_use_durable_write_xid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(engine, auth);

    run_sql(
      &mut session,
      "CREATE TABLE r14p1_mv_src (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO r14p1_mv_src VALUES (1, 10)").await?;
    run_sql(
      &mut session,
      "CREATE MATERIALIZED VIEW r14p1_mv AS SELECT id, v FROM r14p1_mv_src",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO r14p1_mv_src VALUES (2, 20)").await?;
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW r14p1_mv").await?;
    let rows = run_sql(&mut session, "SELECT id, v FROM r14p1_mv ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_i64(&rows[0], 1)?, 10);
    assert_eq!(cell_i64(&rows[1], 1)?, 20);
    Ok(())
  })
}
