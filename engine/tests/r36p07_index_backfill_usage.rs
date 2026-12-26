//! Concurrent DML must charge index entries exactly once during an online build.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::{IndexMeta, IndexState, TableMeta};
use anydb_ddl::load_table;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvStore};
use anydb_spi_tenant::SessionIdentity;
use anydb_store::index_range;
use hio::{MockRuntime, yield_now};
use hio_chan::oneshot;
use hio_sync::{AbortSource, Notify};
use probe_store::{ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

struct Ctx {
  engine: Rc<EngineCtx<ProbeStore>>,
  metric: Rc<ProbeMetric>,
  auth: SessionIdentity,
  org: OrgId,
  db: DatabaseId,
  meta: TableMeta,
}

async fn run(session: &mut EmbedSqlSession<ProbeStore>, sql_text: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql_text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn setup() -> Result<Ctx, TestError> {
  let cluster = MockKvCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
  let (org, database, role) = engine
    .seed("acme", "index_usage_db", "alice", Default::default())
    .await?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  run(
    &mut session,
    "CREATE TABLE t (id int8 PRIMARY KEY, name text)",
  )
  .await?;
  // Populate > 2,048 rows so the online `CREATE INDEX CONCURRENTLY` backfill
  // spans multiple 1,024-row scan pages and exposes `WriteReorg` mid-flight.
  run(
    &mut session,
    "INSERT INTO t SELECT g, 'r' || g::text FROM generate_series(1, 3000) AS g",
  )
  .await?;
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, "t")
    .ok_or("table t is missing")?
    .meta
    .clone();
  Ok(Ctx {
    engine,
    metric,
    auth,
    org: org_id,
    db: db_id,
    meta,
  })
}

async fn load_meta(
  engine: &EngineCtx<ProbeStore>,
  meta: &TableMeta,
) -> Result<TableMeta, TestError> {
  load_table(
    &engine.backend,
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
    TimeoutBudget::empty(),
  )
  .await?
  .ok_or_else(|| format!("table {} disappeared", meta.name).into())
}

fn find_index<'a>(meta: &'a TableMeta, name: &str) -> Option<&'a IndexMeta> {
  meta
    .index_li
    .iter()
    .find(|index| index.name.as_str() == name)
}

async fn index_entry_cnt(
  engine: &EngineCtx<ProbeStore>,
  meta: &TableMeta,
) -> Result<usize, TestError> {
  let Some(index) = find_index(meta, "idx_name") else {
    return Ok(0);
  };
  let bounds = index_range(meta.phys_table_id, i64::try_from(index.index_id.get())?).to_kv_bounds();
  let range = SpiKeyRange::forward(bounds.0, bounds.1, 10_000);
  Ok(engine.backend.scan(&range, None, None).await?.len())
}

fn publish_table_meta(engine: &EngineCtx<ProbeStore>, meta: &TableMeta) -> TestResult {
  let mut dir = engine.probe().dir.borrow_mut();
  let embed = dir
    .table_mut_in(meta.org_id, meta.db_id, meta.schema_id, meta.name.as_str())
    .ok_or("table is not resident")?;
  embed.meta = meta.clone();
  Ok(())
}

#[test]
fn create_index_with_concurrent_dml_charges_index_bytes_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    hio::try_spawn_local(async {
      let ctx = setup().await?;
      ctx.metric.reset();
      ctx.metric.yield_each_call.set(true);
      let entered_gate = Rc::new(Notify::new());
      let resume_gate = Rc::new(Notify::new());
      let (done_tx, mut done_rx) = oneshot::channel::<Result<(), String>>();
      let mut ddl_session = EmbedSqlSession::new(Rc::clone(&ctx.engine), ctx.auth.clone());
      let task = hio::try_spawn_local(async move {
        let out = run(&mut ddl_session, "CREATE INDEX CONCURRENTLY idx_name ON t(name)")
          .await
          .map_err(|err| err.to_string());
        let _ = done_tx.send(out);
      })?;

      let deadline = Instant::now() + Duration::from_secs(20);
      let indexed_before = loop {
        if let Ok(result) = done_rx.try_recv() {
          return Err(format!("index build ended before concurrent DML: {result:?}").into());
        }
        if Instant::now() >= deadline {
          task.abort();
          return Err("WriteReorg backfill was not observed".into());
        }
        let meta_now = load_meta(&ctx.engine, &ctx.meta).await?;
        if ctx.metric.base_scan_cnt.get() >= 1
          && find_index(&meta_now, "idx_name")
            .is_some_and(|index| index.state == IndexState::WriteReorg)
        {
          *ctx.metric.scan_gate.borrow_mut() =
            Some((Rc::clone(&entered_gate), Rc::clone(&resume_gate)));
          ctx.metric.yield_each_call.set(false);
          entered_gate.notified().await;
          publish_table_meta(&ctx.engine, &meta_now)?;
          break index_entry_cnt(&ctx.engine, &meta_now).await?;
        }
        yield_now().await;
      };

      let mut dml = EmbedSqlSession::new(Rc::clone(&ctx.engine), ctx.auth.clone());
      run(
        &mut dml,
        "INSERT INTO t VALUES (3001,'a1'),(3002,'a2'),(3003,'a3'),(3004,'a4'),(3005,'a5'),(3006,'a6'),(3007,'a7'),(3008,'a8')",
      )
      .await?;
      let meta_after = load_meta(&ctx.engine, &ctx.meta).await?;
      assert_eq!(
        index_entry_cnt(&ctx.engine, &meta_after).await?,
        indexed_before + 8,
        "concurrent DML must maintain the in-progress index"
      );
      assert!(
        find_index(&meta_after, "idx_name")
          .is_some_and(|index| index.state == IndexState::WriteReorg),
        "DML must run before the index is published"
      );

      resume_gate.notify_one();
      loop {
        if let Ok(result) = done_rx.try_recv() {
          result.map_err(|msg| -> Box<dyn error::Error> { msg.into() })?;
          break;
        }
        if Instant::now() >= deadline {
          task.abort();
          return Err("index build did not finish after concurrent DML".into());
        }
        yield_now().await;
      }
      let final_meta = load_meta(&ctx.engine, &ctx.meta).await?;
      assert!(
        find_index(&final_meta, "idx_name").is_some_and(|index| index.state == IndexState::Public),
        "published index must be visible"
      );
      assert_eq!(
        index_entry_cnt(&ctx.engine, &final_meta).await?,
        3008,
        "every row must have one index entry"
      );

      let mut session = EmbedSqlSession::new(Rc::clone(&ctx.engine), ctx.auth.clone());
      run(&mut session, "DROP INDEX idx_name").await?;
      run(&mut session, "DROP TABLE t").await?;
      let remaining = ctx.engine.committed_usage(ctx.org, ctx.db).storage_byte_delta;
      assert_eq!(
        remaining, 0,
        "net storage delta must be zero after dropping the index and table"
      );
      Ok::<(), Box<dyn error::Error>>(())
    })?
    .await?
  })?;
  Ok(())
}
