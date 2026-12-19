//! Static generic core construction over a concrete simulator client.
//!
//! The suite never names `KvBackend`: the engine context, the session, the
//! org auth plane, the replication backend and the assembled instance are
//! built directly over `MockTiKvClient` and one static CDC pipeline body.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv::{GcPd, KeyspaceCodec, KvClient};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  AnyDbInstance, EmbedReplBackend, EmbedSqlSession, EngineCtx, PgOrgAuth, TikvOpener,
  auth::session_identity,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{ReplBackend, service_id};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Feed body of the simulator, used without the production `FeedKind` enum.
type MockFeed = MockCdcFeed;

/// Creates a mock cluster, its first keyspace and a client bound to it.
fn cluster() -> (MockCluster, KeyspaceCodec) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  (cluster, codec)
}

/// Runs one statement and returns its materialized rows.
async fn run_sql<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, budget, &abort)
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

/// Seeds one org, database and superuser on `engine`.
async fn seed<B: KvClient>(
  engine: &EngineCtx<B>,
) -> Result<(SessionIdentity, u64, u64), Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed("acme", "appdb", "root", TimeoutCeiling::default())
    .await?;
  let identity = session_identity(&org, &database, &role);
  Ok((identity, org.org_id.get(), database.db_id.get()))
}

fn login_req<'a>(database: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: "root",
    database_name: database,
    org_hint: Some("acme"),
    sni_host: None,
    is_tls: false,
    default_org: Some("acme"),
  }
}

#[test]
fn static_generic_session_runs_ddl_and_dml() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, codec) = cluster();
    let client = MockTiKvClient::new(cluster, codec);
    let engine: EngineCtx<MockTiKvClient> =
      EngineCtx::from_backend(client, &AnyDbConfig::default())?;
    let (identity, ..) = seed(&engine).await?;
    let engine = Rc::new(engine);
    let mut session =
      EmbedSqlSession::<MockTiKvClient>::new(Rc::clone(&engine), identity).with_bypass_rls(true);

    run_sql(&mut session, "CREATE TABLE t (id INT PRIMARY KEY, v INT)").await?;
    run_sql(&mut session, "INSERT INTO t (id, v) VALUES (1, 20)").await?;
    let row_li = run_sql(&mut session, "SELECT v FROM t WHERE id = 1").await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0].as_deref(), Some(b"20".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn static_generic_auth_plane_resolves_a_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, codec) = cluster();
    let engine = Rc::new(EngineCtx::<MockTiKvClient>::from_backend(
      MockTiKvClient::new(cluster, codec),
      &AnyDbConfig::default(),
    )?);
    seed(&engine).await?;
    let auth: PgOrgAuth<MockTiKvClient> = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let abort = AbortSource::new();
    let lookup = auth
      .resolve_auth(&login_req("appdb"), TimeoutBudget::empty(), &abort.token())
      .await?;
    assert_eq!(lookup.identity.role_name.as_str(), "root");
    assert_eq!(lookup.identity.db_name.as_str(), "appdb");
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn static_generic_repl_backend_round_trips_catalog_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, codec) = cluster();
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let engine: EngineCtx<MockTiKvClient> =
      EngineCtx::from_backend(client.clone(), &AnyDbConfig::default())?;
    let (_, org_id, db_id) = seed(&engine).await?;
    let mut backend: EmbedReplBackend<MockTiKvClient, MockCdcFeed, MockCluster> =
      EmbedReplBackend::new(
        MockTiKvClient::new(cluster.clone(), codec),
        engine.probe().keyspace.clone(),
        Rc::clone(engine.probe().kv),
        org_id,
        db_id,
        Rc::new(cluster),
      );
    assert_eq!(backend.keyspace_id(), engine.probe().keyspace.id().get());
    let first = backend.current_tso().await?;
    let key = b"repl/slot/static-generic";
    assert!(backend.get(key).await?.is_none());
    backend.put(key, b"epoch-1").await?;
    assert_eq!(
      backend.get(key).await?.as_deref(),
      Some(b"epoch-1".as_slice())
    );
    assert!(
      !backend
        .compare_and_put(key, Some(b"stale"), b"epoch-2")
        .await?
    );
    assert!(
      backend
        .compare_and_put(key, Some(b"epoch-1"), b"epoch-2")
        .await?
    );
    backend.delete(key).await?;
    assert!(backend.get(key).await?.is_none());
    let second = backend.current_tso().await?;
    assert!(second >= first, "the timestamp source must be monotonic");
    assert!(backend.poll(0).await.is_ok());
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn static_generic_repl_safe_points_use_the_injected_gc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, codec) = cluster();
    let engine: EngineCtx<MockTiKvClient> = EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      &AnyDbConfig::default(),
    )?;
    let (_, org_id, db_id) = seed(&engine).await?;
    let backend: EmbedReplBackend<MockTiKvClient, MockFeed, MockCluster> = EmbedReplBackend::new(
      MockTiKvClient::new(cluster.clone(), codec),
      engine.probe().keyspace.clone(),
      Rc::clone(engine.probe().kv),
      org_id,
      db_id,
      Rc::new(cluster.clone()),
    );
    let keyspace_id = engine.probe().keyspace.id().get();
    let barrier_id = service_id(keyspace_id, org_id, db_id, 1, 1);
    backend
      .update_service_safe_point(&barrier_id, 42, 60)
      .await?;
    let state = cluster.get_gc_state(keyspace_id).await?;
    assert!(
      state
        .barrier_li
        .iter()
        .any(|barrier| barrier.barrier_id == barrier_id && barrier.barrier_ts == 42),
      "the injected GC source must record the safe point"
    );
    backend.delete_service_safe_point(&barrier_id).await?;
    let state = cluster.get_gc_state(keyspace_id).await?;
    assert!(
      state
        .barrier_li
        .iter()
        .all(|barrier| barrier.barrier_id != barrier_id),
      "deleting the safe point must drop the barrier"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn static_generic_instance_boots_with_an_injected_gc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, codec) = cluster();
    let keyspace_id = codec.id().get();
    let engine: EngineCtx<MockTiKvClient> = EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), codec),
      &AnyDbConfig::default(),
    )?;
    let mut instance: AnyDbInstance<MockTiKvClient, MockFeed, MockCluster> =
      AnyDbInstance::from_engine(
        AnyDbConfig::default(),
        engine,
        &PluginSet::new(),
        Tso::ZERO,
        Rc::new(cluster.clone()),
      )
      .await?;
    let mut session = instance.session()?;
    let out = session
      .execute("SELECT 1 AS one")
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1".as_slice()));
    let _ = instance.infra_tick().await?;
    let gc_state = cluster.get_gc_state(keyspace_id).await?;
    assert!(
      gc_state.gc_safe_point > 0,
      "infra_tick must advance GC safe point through injected MockCluster"
    );
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn static_generic_opener_opens_session_and_repl_over_injected_cdc_and_gc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, codec) = cluster();
    let engine: Rc<EngineCtx<MockTiKvClient>> = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), codec),
      &AnyDbConfig::default(),
    )?);
    let (identity, ..) = seed(&engine).await?;
    let opener: TikvOpener<MockTiKvClient, MockFeed, MockCluster> =
      TikvOpener::with_gc(Rc::clone(&engine), Rc::new(cluster.clone()));
    let mut session = opener
      .open_session(&identity, true)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let abort = AbortSource::new();
    let out_li = session
      .execute_simple("SELECT 1", TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert!(
      out_li
        .iter()
        .any(|out| matches!(out, ExecOutput::RowSet(_)))
    );
    let repl = opener
      .open_repl(&identity)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    // The barrier must reach the injected cluster through the opener ports.
    let keyspace_id = engine.probe().keyspace.id().get();
    let barrier_id = service_id(
      keyspace_id,
      identity.org_id.get(),
      identity.db_id.get(),
      2,
      1,
    );
    repl
      .backend()
      .update_service_safe_point(&barrier_id, 7, 30)
      .await?;
    let state = cluster.get_gc_state(keyspace_id).await?;
    assert!(
      state
        .barrier_li
        .iter()
        .any(|barrier| barrier.barrier_id == barrier_id && barrier.barrier_ts == 7),
      "the opener must forward its injected GC source to the replication backend"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}
