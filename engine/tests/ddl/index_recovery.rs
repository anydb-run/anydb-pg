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

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, Tso};
use anydb_catalog::{IndexState, commit_mutation_li};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJobState, DdlKind, load_table, table_lock_key,
};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use anydb_store::index_scope_range;
use ddl_run::run;
use hio::{MockRuntime, chan::oneshot, time::sleep, yield_now};
use hio_sync::AbortSource;

use crate::{ddl_run, support};

type TestResult = Result<(), Box<dyn error::Error>>;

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

struct Ctx {
  engine: Rc<EngineCtx<MockTiKvClient>>,
  auth: SessionIdentity,
  org: OrgId,
  db: DatabaseId,
  schema_id: u64,
  table_id: u64,
}

async fn setup() -> Result<Ctx, Box<dyn error::Error>> {
  let engine = Rc::new(
    support::mock_engine(&AnyDbConfig::default()).map_err(|err| format!("mock engine: {err}"))?,
  );
  let (org, database, role) = engine
    .seed("acme", "recovery_db", "alice", Default::default())
    .await
    .map_err(|err| format!("seed: {err}"))?;
  let org_id = org.org_id;
  let db_id = database.db_id;
  let auth = auth_lookup(org, database, role).identity.clone();
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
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
    auth,
    org: org_id,
    db: db_id,
    schema_id: meta.schema_id.get(),
    table_id: meta.table_id.get(),
  })
}

async fn table_id_of(
  engine: &EngineCtx<MockTiKvClient>,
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
  let range = index_scope_range(
    meta.phys_table_id,
    i64::try_from(index.index_id.get())?,
    meta.scope_id,
  )
  .to_kv_bounds();
  Ok(
    ctx
      .engine
      .backend
      .scan(ScanReq {
        begin: range.0,
        end: range.1,
        limit: 1_000,
        ts: ctx.engine.backend.tso().await?,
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

async fn expire_table_lease(ctx: &Ctx) -> Result<(), Box<dyn error::Error>> {
  let key = table_lock_key(ctx.org.get(), ctx.db.get(), ctx.table_id);
  let ts = ctx.engine.backend.tso().await?;
  let raw = ctx
    .engine
    .backend
    .get(GetReq {
      key_li: vec![key.clone()],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?
    .into_iter()
    .next()
    .flatten();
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
    vec![MutationEntry::put(&key, &expired)],
    &key,
    TimeoutBudget::empty(),
    "index_recovery_test",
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
    ctx.engine.backend.set_yield_each_call(false);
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
    ctx.engine.backend.set_yield_each_call(true);
    if observed {
      return Ok(());
    }
    ctx.engine.backend.cluster().grant_yield_call();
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

async fn run_phase(phase: Phase) -> TestResult {
  let ctx = setup().await?;
  ctx.engine.backend.set_yield_each_call(true);
  let auth = ctx.auth.clone();
  let (done_tx, mut done_rx) = oneshot::channel();
  let task_engine = Rc::clone(&ctx.engine);
  let task = hio::try_spawn_local(async move {
    let mut session = EmbedSqlSession::new(task_engine, auth);
    let abort = AbortSource::new();
    let out = session
      .execute_simple(
        "CREATE INDEX idx_name ON t (name)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await;
    let _ = done_tx.send(match out {
      Ok(_) => Ok(()),
      Err(diag) => Err(format!("{} ({})", diag.message, diag.sqlstate)),
    });
  })?;
  wait_phase(&ctx, phase, &mut done_rx).await?;
  task.abort();
  for _ in 0..16 {
    yield_now().await;
  }
  ctx.engine.backend.set_yield_each_call(false);
  expire_table_lease(&ctx).await?;

  let cluster = ctx.engine.backend.cluster().clone();
  let cfg = AnyDbConfig::default();
  let engine2 = EngineCtx::from_backend(ctx.engine.backend.clone(), &cfg)?;
  let instance: support::MockInstance = AnyDbInstance::builder(cfg)
    .build_with_engine(engine2, Tso::ZERO, Rc::new(cluster))
    .await?;
  wait_recovered(&ctx).await?;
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
  drop(instance);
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
