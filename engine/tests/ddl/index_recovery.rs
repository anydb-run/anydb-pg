//! A fresh embedded instance takes over a persisted online index build.
//!
//! Each case interrupts a real `CREATE INDEX` statement at one durable phase,
//! expires the crashed table lease, then boots a second instance and waits for
//! its recovery task to publish exactly one terminal job.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget};
use anydb_catalog::{
  CatalogInvalidation, CatalogMutation, FIRST_USER_OID, IndexMeta, IndexState, commit_mutation_li,
  try_handle_col,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, DdlJobState, DdlKind, RECOVERY_MAX_JOBS,
  SafePointReq, load_table, table_lock_key,
};
use anydb_mock_kv::spi::MockKvCluster;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use anydb_pg_engine::run_topology_unpinned_with_boot as run_test_topology;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::run_topology_with_boot as run_test_topology;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, TopologyRuntime,
  auth::try_auth_lookup,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::KeyspaceCodec;
use anydb_store::index_range;
use ddl_run::run;
use hio::{MockRuntime, yield_now};
use hio_chan::{mpmc, oneshot};
use hio_exec::sleep;
use hio_sync::AbortSource;

use crate::{
  ddl_run,
  probe_store::{ProbeMetric, ProbeStore},
  shared_mock::SharedMockClient,
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Idle CDC body for topology recovery tests that share one simulator cluster.
struct IdleCdcFeed;

impl CdcFeedSpi for IdleCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<anydb_cdc::CdcChangeBatch>> {
    Ok(None)
  }

  fn abort(&mut self) {}
}

impl<B: KvStore + Clone + 'static> CdcOpen<B> for IdleCdcFeed {
  fn open(
    _client: &B,
    _keyspace: &KeyspaceCodec,
    _cfg: anydb_cdc::PipelineCfg,
  ) -> anydb_pg_engine::Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(IdleCdcFeed))
  }
}

/// Durable phase where the statement is interrupted.
#[derive(Clone, Copy, Debug)]
enum Phase {
  /// Job row committed, descriptor still absent.
  JobSubmitted,
  /// First descriptor state committed.
  FirstDescriptor,
  /// Backfill rows committed, checkpoint not yet written.
  BackfillCommitted,
  /// Index published, job not yet archived.
  Published,
}

#[derive(Clone)]
struct Ctx {
  engine: Rc<EngineCtx<ProbeStore>>,
  cluster: MockKvCluster,
  metric: Rc<ProbeMetric>,
  org: OrgId,
  db: DatabaseId,
  schema_id: u64,
  table_id: u64,
}

async fn setup() -> Result<Ctx, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let codec =
    support::resolve_keyspace(&cluster, &cfg).map_err(|err| format!("keyspace: {err}"))?;
  let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
  let engine = Rc::new(
    EngineCtx::from_backend_with_keyspace(store, codec, &cfg)
      .map_err(|err| format!("mock engine: {err}"))?,
  );
  let (org, database, role) = engine
    .seed("acme", "recovery_db", "alice", Default::default())
    .await
    .map_err(|err| format!("seed: {err}"))?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  run(
    &mut session,
    "CREATE TABLE t (id int8 PRIMARY KEY, name text)",
  )
  .await
  .map_err(|err| format!("create table: {err}"))?;
  run(
    &mut session,
    "INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e'),(6,'f'),(7,'g'),(8,'h'),(9,'i'),(10,'j'),(11,'k'),(12,'l'),(13,'m'),(14,'n'),(15,'o'),(16,'p'),(17,'q'),(18,'r'),(19,'s'),(20,'t')",
  )
  .await
  .map_err(|err| format!("insert rows: {err}"))?;
  let table_id = table_id_of(&engine, org_id, db_id, "t")
    .await
    .map_err(|err| format!("table id: {err}"))?;
  let meta = load_table(
    &engine.backend,
    org_id.get(),
    db_id.get(),
    1,
    table_id,
    TimeoutBudget::empty(),
  )
  .await
  .map_err(|err| format!("load table {table_id}: {err}"))?
  .ok_or("table is missing")?;
  Ok(Ctx {
    engine,
    cluster,
    metric,
    org: org_id,
    db: db_id,
    schema_id: meta.schema_id.get(),
    table_id: meta.table_id.get(),
  })
}

async fn table_id_of(
  engine: &EngineCtx<ProbeStore>,
  org: OrgId,
  db: DatabaseId,
  name: &str,
) -> Result<u64, Box<dyn error::Error>> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org, db, name)
    .map(|embed| embed.meta.table_id.get())
    .ok_or_else(|| format!("table {name} is missing").into())
}

type TestExecutor = DdlExecutor<ProbeStore, fn(Option<u64>) -> Option<u64>>;

fn test_executor(ctx: &Ctx) -> Result<TestExecutor, Box<dyn error::Error>> {
  let node_id = ctx.engine.node_id.get();
  let passthrough: fn(Option<u64>) -> Option<u64> = |commit_ts| commit_ts;
  Ok(
    DdlExecutor::new(ctx.engine.backend.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_local_watermark(node_id, passthrough),
  )
}

async fn index_meta(ctx: &Ctx) -> Result<Option<anydb_catalog::IndexMeta>, Box<dyn error::Error>> {
  Ok(
    load_table(
      &ctx.engine.backend,
      ctx.org.get(),
      ctx.db.get(),
      ctx.schema_id,
      ctx.table_id,
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|err| format!("load index table {}: {err}", ctx.table_id))?
    .and_then(|meta| {
      meta
        .index_li
        .into_iter()
        .find(|index| index.name.as_str() == "idx_name")
    }),
  )
}

async fn active_job(ctx: &Ctx) -> Result<Option<anydb_ddl::DdlJob>, Box<dyn error::Error>> {
  let executor = DdlExecutor::new(ctx.engine.backend.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
  let shard = executor.queue().shard_of(ctx.org.get());
  Ok(
    executor
      .queue()
      .pending(shard, TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|job| job.kind == DdlKind::CreateIndex),
  )
}

async fn index_entry_cnt(ctx: &Ctx) -> Result<usize, Box<dyn error::Error>> {
  let Some(index) = index_meta(ctx).await? else {
    return Ok(0);
  };
  let meta = load_table(
    &ctx.engine.backend,
    ctx.org.get(),
    ctx.db.get(),
    ctx.schema_id,
    ctx.table_id,
    TimeoutBudget::empty(),
  )
  .await?
  .ok_or("table is missing")?;
  let range = index_range(meta.phys_table_id, i64::try_from(index.index_id.get())?).to_kv_bounds();
  Ok(
    ctx
      .engine
      .backend
      .scan(&KeyRange::forward(range.0, range.1, 1_000), None, None)
      .await?
      .len(),
  )
}

async fn expire_table_lease(ctx: &Ctx) -> Result<(), Box<dyn error::Error>> {
  let key = table_lock_key(ctx.org.get(), ctx.db.get(), ctx.table_id);
  let raw = ctx.engine.backend.get(&key, None, None).await?;
  let Some(raw) = raw else {
    return Ok(());
  };
  let mut expired = raw;
  let len = expired.len();
  if len >= 8 {
    expired[len - 8..].copy_from_slice(&0_u64.to_be_bytes());
  }
  commit_mutation_li(
    &ctx.engine.backend,
    vec![CatalogMutation::put(&key, &expired)],
    TimeoutBudget::empty(),
  )
  .await?;
  Ok(())
}

async fn wait_phase(
  ctx: &Ctx,
  phase: Phase,
  done_rx: &mut oneshot::OneshotRx<Result<(), String>>,
) -> TestResult {
  let deadline = Instant::now() + Duration::from_secs(20);
  loop {
    if let Ok(result) = done_rx.try_recv() {
      return Err(format!("CREATE INDEX ended before phase {phase:?}: {result:?}").into());
    }
    if Instant::now() >= deadline {
      return Err(format!("phase {phase:?} was not observed").into());
    }
    ctx.metric.yield_each_call.set(false);
    let job = active_job(ctx).await?;
    let index = index_meta(ctx).await?;
    let observed = match phase {
      Phase::JobSubmitted => job.is_some() && index.is_none(),
      Phase::FirstDescriptor => {
        index.as_ref().is_some_and(|i| !i.state.is_public()) && index_entry_cnt(ctx).await? == 0
      }
      Phase::BackfillCommitted => {
        index
          .as_ref()
          .is_some_and(|i| i.state == IndexState::WriteReorg)
          && index_entry_cnt(ctx).await? > 0
      }
      Phase::Published => {
        job.is_some()
          && index
            .as_ref()
            .is_some_and(|i| i.state == IndexState::Public)
      }
    };
    ctx.metric.yield_each_call.set(true);
    if observed {
      return Ok(());
    }
    ctx.cluster.grant_yield_call();
    yield_now().await;
  }
}

async fn wait_recovered(ctx: &Ctx) -> TestResult {
  let deadline = Instant::now() + Duration::from_secs(30);
  loop {
    let index = index_meta(ctx).await?;
    if active_job(ctx).await?.is_none()
      && index
        .as_ref()
        .is_some_and(|i| i.state == IndexState::Public)
      && index_entry_cnt(ctx).await? == 20
    {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err("the new instance did not finish the index build".into());
    }
    sleep(Duration::from_millis(10)).await;
  }
}

async fn interrupt_phase(phase: Phase) -> Result<Ctx, Box<dyn error::Error>> {
  let ctx = setup().await?;
  let meta = load_table(
    &ctx.engine.backend,
    ctx.org.get(),
    ctx.db.get(),
    ctx.schema_id,
    ctx.table_id,
    TimeoutBudget::empty(),
  )
  .await?
  .ok_or("table is missing")?;
  let key_col = meta
    .column_li
    .iter()
    .find(|column| column.name.as_str() == "name")
    .map(|column| column.col_id)
    .ok_or("name column is missing")?;
  let handle_col = try_handle_col(&meta)?;
  let index_id = meta
    .index_li
    .iter()
    .map(|index| index.index_id.get())
    .max()
    .unwrap_or(0)
    .saturating_add(1);
  let index = IndexMeta::new(
    IndexId::new(index_id),
    "idx_name",
    FIRST_USER_OID + 50_000 + u32::try_from(index_id)?,
    vec![key_col],
  );
  ctx.metric.yield_each_call.set(true);
  let (done_tx, mut done_rx) = oneshot::channel();
  let executor = test_executor(&ctx)?;
  let safe_point = Rc::clone(ctx.engine.safe_point());
  let task = hio::try_spawn_local(async move {
    let abort = AbortSource::new();
    let out = executor
      .create_index(
        &meta,
        index,
        handle_col,
        1_024,
        SafePointReq {
          safe_point: safe_point.as_ref(),
          req: DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &abort.token(),
          },
        },
      )
      .await;
    let _ = done_tx.send(match out {
      Ok(_) => Ok(()),
      Err(err) => Err(err.to_string()),
    });
  })?;
  let wait_ctx = ctx.clone();
  // Run the observer as a local task so `yield_now()` alternates FIFO turns
  // with the spawned index build inside `drive_budget_entered`.
  hio::try_spawn_local(async move { wait_phase(&wait_ctx, phase, &mut done_rx).await })?.await??;
  task.abort();
  for _ in 0..16 {
    yield_now().await;
  }
  ctx.metric.yield_each_call.set(false);
  expire_table_lease(&ctx).await?;
  Ok(ctx)
}

async fn assert_terminal_job(ctx: &Ctx, phase: Phase) -> TestResult {
  let executor = DdlExecutor::new(ctx.engine.backend.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
  let shard = executor.queue().shard_of(ctx.org.get());
  let history = executor
    .queue()
    .history(shard, TimeoutBudget::empty())
    .await?;
  assert_eq!(
    history
      .iter()
      .filter(|job| job.kind == DdlKind::CreateIndex && job.state == DdlJobState::Done)
      .count(),
    1,
    "exactly one terminal job expected for {phase:?}"
  );
  Ok(())
}

async fn run_phase(phase: Phase) -> TestResult {
  let ctx = interrupt_phase(phase).await?;
  let executor = test_executor(&ctx)?;
  let abort = AbortSource::new();
  let deadline = Instant::now() + Duration::from_secs(30);
  loop {
    executor
      .recover_index_jobs(
        ctx.engine.safe_point().as_ref(),
        TimeoutBudget::empty(),
        &abort.token(),
        RECOVERY_MAX_JOBS,
      )
      .await?;
    if active_job(&ctx).await?.is_none() {
      break;
    }
    if Instant::now() >= deadline {
      return Err("recovery did not finish the persisted index job".into());
    }
    sleep(Duration::from_millis(10)).await;
  }
  wait_recovered(&ctx).await?;
  assert_terminal_job(&ctx, phase).await?;
  Ok(())
}

#[test]
fn recovers_after_job_submission() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(run_phase(Phase::JobSubmitted))?;
  Ok(())
}

#[test]
fn recovers_after_first_descriptor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(run_phase(Phase::FirstDescriptor))?;
  Ok(())
}

#[test]
fn recovers_after_backfill_before_checkpoint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(run_phase(Phase::BackfillCommitted))?;
  Ok(())
}

#[test]
fn recovers_after_publication_before_archive() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(run_phase(Phase::Published))?;
  Ok(())
}

#[test]
fn multi_core_topology_takes_over_published_index_job() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let ctx = interrupt_phase(Phase::Published).await?;
    let cluster = MockKvCluster::with_store(ctx.engine.backend.inner.inner_store().clone());
    let cfg = AnyDbConfig {
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let shared = SharedMockClient::new(cluster, keyspace);
    let boot_client = shared.clone();
    let boot = move |cfg: AnyDbConfig, _core: usize| {
      let client = boot_client.clone();
      async move { EngineCtx::from_backend(client, &cfg) }
    };
    let worker_org = ctx.org;
    let worker = move |_local, engine: Rc<EngineCtx<SharedMockClient>>, _inv| async move {
      let deadline = Instant::now() + Duration::from_secs(20);
      loop {
        let executor = DdlExecutor::new(engine.backend.clone(), DEFAULT_DDL_SHARD_CNT, 1)
          .map_err(|err| format!("executor: {err}"))?;
        let shard = executor.queue().shard_of(worker_org.get());
        let pending = executor
          .queue()
          .pending(shard, TimeoutBudget::empty())
          .await
          .map_err(|err| format!("pending jobs: {err}"))?;
        if !pending.iter().any(|job| job.kind == DdlKind::CreateIndex) {
          return Ok(());
        }
        if Instant::now() >= deadline {
          return Err(String::from(
            "multi-core infra recovery did not archive the index job",
          ));
        }
        sleep(Duration::from_millis(10)).await;
      }
    };
    let plugin_set = PluginSet::new();
    let runtime = TopologyRuntime {
      plugin_set: &plugin_set,
      boot,
    };
    let (_close, stop) = mpmc::null_async();
    let (_src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    let boot_li = run_test_topology::<SharedMockClient, IdleCdcFeed, _, _, _, _>(
      cfg, runtime, &stop, &src_rx, worker,
    )?;
    assert_eq!(boot_li.len(), 2);
    drop(shared);
    wait_recovered(&ctx).await?;
    assert_terminal_job(&ctx, Phase::Published).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
