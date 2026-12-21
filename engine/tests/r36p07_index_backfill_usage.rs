//! Concurrent DML must charge index entries exactly once during an online build.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{ColId, DatabaseId, EngineKind, IndexId, KeyspaceSlot, OrgId, TimeoutBudget};
use anydb_catalog::{IndexMeta, IndexState, TableMeta};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, SafePointReq, load_table};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use anydb_store::index_range;
use hio::{MockRuntime, chan::oneshot, yield_now};
use hio_sync::AbortSource;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

struct Ctx {
  engine: Rc<EngineCtx<MockTiKvClient>>,
  cluster: MockCluster,
  auth: SessionIdentity,
  org: OrgId,
  db: DatabaseId,
  meta: TableMeta,
}

async fn run(session: &mut EmbedSqlSession<MockTiKvClient>, sql_text: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql_text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn setup() -> Result<Ctx, TestError> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  let engine = Rc::new(EngineCtx::from_backend(
    MockTiKvClient::new(cluster.clone(), codec),
    &AnyDbConfig::default(),
  )?);
  let (org, database, role) = engine
    .seed("acme", "index_usage_db", "alice", Default::default())
    .await?;
  let org_id = org.org_id;
  let db_id = database.db_id;
  let auth = auth_lookup(org, database, role).identity.clone();
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  run(
    &mut session,
    "CREATE TABLE t (id int8 PRIMARY KEY, name text)",
  )
  .await?;
  run(
    &mut session,
    "INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e'),(6,'f'),(7,'g'),(8,'h'),(9,'i'),(10,'j'),(11,'k'),(12,'l'),(13,'m'),(14,'n'),(15,'o'),(16,'p'),(17,'q'),(18,'r'),(19,'s'),(20,'t')",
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
    cluster,
    auth,
    org: org_id,
    db: db_id,
    meta,
  })
}

async fn load_meta(
  engine: &EngineCtx<MockTiKvClient>,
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
  engine: &EngineCtx<MockTiKvClient>,
  meta: &TableMeta,
) -> Result<usize, TestError> {
  let Some(index) = find_index(meta, "idx_name") else {
    return Ok(0);
  };
  let bounds = index_range(meta.phys_table_id, i64::try_from(index.index_id.get())?).to_kv_bounds();
  Ok(
    engine
      .backend
      .scan(ScanReq {
        begin: bounds.0,
        end: bounds.1,
        limit: 1_000,
        ts: engine.backend.tso().await?,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: Default::default(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?
      .len(),
  )
}

fn publish_table_meta(engine: &EngineCtx<MockTiKvClient>, meta: &TableMeta) -> TestResult {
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
    let ctx = setup().await?;
    let name_col_id = ctx
      .meta
      .column_li
      .iter()
      .find(|column| column.name.as_str() == "name")
      .ok_or("name column is missing")?
      .col_id;
    assert_ne!(name_col_id, ColId::new(0));
    let pg_oid = ctx.meta.pg_oid.saturating_add(1_000);
    let index = IndexMeta::new(IndexId::new(7001), "idx_name", pg_oid, vec![name_col_id]);
    ctx.engine.backend.set_yield_each_call(true);
    let (done_tx, mut done_rx) = oneshot::channel::<Result<(u64, u64), String>>();
    let task_backend = ctx.engine.backend.clone();
    let task_sys_backend = ctx.engine.sys_kv_backend();
    let task_node_id = ctx.engine.node_id.get();
    let task_cluster = ctx.cluster.clone();
    let task_meta = ctx.meta.clone();
    let task = hio::try_spawn_local(async move {
      let executor = match DdlExecutor::new(task_backend, DEFAULT_DDL_SHARD_CNT, 1)
        .and_then(|executor| executor.with_sys_backend(task_sys_backend))
      {
        Ok(executor) => executor,
        Err(err) => {
          let _ = done_tx.send(Err(format!("executor: {err}")));
          return;
        }
      };
      let executor = executor
        .with_keyspace_slot(KeyspaceSlot::Engine(EngineKind::Pg))
        .with_local_watermark(task_node_id, |commit_ts| commit_ts);
      let token = AbortSource::new().token();
      let req = SafePointReq {
        pd: &task_cluster,
        req: DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &token,
        },
      };
      let out = executor
        .create_index(&task_meta, index, name_col_id, 2, req)
        .await
        .map(|report| (report.commit_ts, report.backfilled_byte))
        .map_err(|err| format!("create index: {err}"));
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
      ctx.engine.backend.set_yield_each_call(false);
      let meta_now = load_meta(&ctx.engine, &ctx.meta).await?;
      let cnt = index_entry_cnt(&ctx.engine, &meta_now).await?;
      if find_index(&meta_now, "idx_name").is_some_and(|index| index.state == IndexState::WriteReorg)
        && cnt > 0
      {
        publish_table_meta(&ctx.engine, &meta_now)?;
        break cnt;
      }
      ctx.engine.backend.set_yield_each_call(true);
      ctx.cluster.grant_yield_call();
      yield_now().await;
    };

    let mut dml = EmbedSqlSession::new(Rc::clone(&ctx.engine), ctx.auth.clone());
    run(
      &mut dml,
      "INSERT INTO t VALUES (101,'a1'),(102,'a2'),(103,'a3'),(104,'a4'),(105,'a5'),(106,'a6'),(107,'a7'),(108,'a8')",
    )
    .await?;
    let meta_after = load_meta(&ctx.engine, &ctx.meta).await?;
    assert_eq!(
      index_entry_cnt(&ctx.engine, &meta_after).await?,
      indexed_before + 8,
      "concurrent DML must maintain the in-progress index"
    );
    assert!(
      find_index(&meta_after, "idx_name").is_some_and(|index| index.state == IndexState::WriteReorg),
      "DML must run before the index is published"
    );

    ctx.engine.backend.set_yield_each_call(true);
    let (commit_ts, backfilled_byte) = loop {
      if let Ok(result) = done_rx.try_recv() {
        break result.map_err(|msg| -> Box<dyn error::Error> { msg.into() })?;
      }
      if Instant::now() >= deadline {
        task.abort();
        return Err("index build did not finish after concurrent DML".into());
      }
      ctx.cluster.grant_yield_call();
      yield_now().await;
    };
    ctx.engine.backend.set_yield_each_call(false);
    assert!(backfilled_byte > 0, "backfill must report newly written bytes");
    let final_meta = load_meta(&ctx.engine, &ctx.meta).await?;
    assert!(
      find_index(&final_meta, "idx_name").is_some_and(|index| index.state == IndexState::Public),
      "published index must be visible"
    );
    assert_eq!(
      index_entry_cnt(&ctx.engine, &final_meta).await?,
      28,
      "every row must have one index entry"
    );
    publish_table_meta(&ctx.engine, &final_meta)?;
    ctx
      .engine
      .record_index_backfill_usage_for_test(&ctx.auth, commit_ts, backfilled_byte);

    let mut session = EmbedSqlSession::new(Rc::clone(&ctx.engine), ctx.auth.clone());
    run(&mut session, "DROP INDEX idx_name").await?;
    run(&mut session, "DROP TABLE t").await?;
    let remaining = ctx.engine.committed_usage(ctx.org, ctx.db).storage_byte_delta;
    assert_eq!(
      remaining, 0,
      "net storage delta must be zero after dropping the index and table"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
