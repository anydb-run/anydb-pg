//! r18p2: high-concurrency hot-row update conflict retries, explicit lock
//! timeout clamping, and bounded autocommit insert retries.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
  cdc_feed::BackgroundCdcFeed,
};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_type::Epoch;
use hio::{JoinHandle, MockRuntime, try_spawn_local};
use hio_sync::{AbortSource, AbortToken};
use probe_store::{ProbeCdcFeed, ProbeFault, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(res: PgResult<T>) -> Result<T, String> {
  res.map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))
}

fn first_cell_text(out: ExecOutput<'_>) -> Option<String> {
  match out {
    ExecOutput::RowSet(batch) => batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map(|raw| String::from_utf8_lossy(raw).into_owned()),
    _ => None,
  }
}

fn data_commit_cnt(metric: &ProbeMetric) -> usize {
  metric
    .commit_is_table_lock_li
    .borrow()
    .iter()
    .filter(|is_lock| !**is_lock)
    .count()
}

async fn setup_conflict_instance() -> Result<
  (
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    Rc<EngineCtx<ProbeStore>>,
    anydb_spi_tenant::SessionIdentity,
    Rc<ProbeMetric>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(client, keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    setup
      .execute_simple(
        "CREATE TABLE usertable (ycsb_key TEXT PRIMARY KEY, field0 TEXT, n INT); \
         INSERT INTO usertable VALUES ('hot', 'init', 0)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, engine, auth, metric))
}

async fn setup_mock_instance() -> Result<
  (
    AnyDbInstance<ScopedMemKvStore, BackgroundCdcFeed>,
    Rc<EngineCtx<ScopedMemKvStore>>,
    anydb_spi_tenant::SessionIdentity,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let engine =
    EngineCtx::from_backend_with_keyspace(cluster.scoped(keyspace.clone()), keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    setup
      .execute_simple(
        "CREATE TABLE usertable (ycsb_key TEXT PRIMARY KEY, field0 TEXT, n INT); \
         INSERT INTO usertable VALUES ('hot', 'init', 0)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, engine, auth))
}

async fn run_extended_stmt<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  portal: &str,
  stmt: &str,
  param_li: &[Option<&[u8]>],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<Option<String>, String> {
  let text_fmt = [FormatCode::Text];
  sql(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &text_fmt,
        param_val_li: param_li,
        result_format_li: &text_fmt,
      })
      .await,
  )?;
  let out = sql(session.execute_portal(portal, 0, budget, abort).await)?;
  Ok(first_cell_text(out))
}

#[test]
fn fast_update_retries_lock_unavailable_and_shares_lock_deadline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, engine, auth, metric) = setup_conflict_instance().await?;
    let mut session = EmbedSqlSession::new(engine, auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    sql(
      session
        .parse(
          "upd",
          "UPDATE usertable SET n = n + 1 WHERE ycsb_key = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // Inject transient conflict + KeyLocked.
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    metric.push_fault(ProbeFault::LockErr(KvErr::KeyLocked));
    metric.push_fault(ProbeFault::LockErr(KvErr::KeyLocked));
    sql(session.begin_simple_batch(budget, &abort).await)?;
    run_extended_stmt(&mut session, "p1", "upd", &[Some(b"hot")], budget, &abort).await?;
    sql(session.sync(true).await)?;

    let out = sql(
      session
        .execute_simple(
          "SELECT n FROM usertable WHERE ycsb_key = 'hot'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(first_cell_text(out[0].clone()).as_deref(), Some("1"));
    assert!(metric.lock_req_cnt.get() >= 3);

    // Explicit `lock_timeout` must bound the entire retry loop instead of
    // multiplying by MAX_FAST_UPDATE_RETRY.
    sql(
      session
        .execute_simple("SET lock_timeout = '50ms'", budget, &abort)
        .await,
    )?;
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    metric.fail_lock_always.set(true);
    let started = Instant::now();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let err = run_extended_stmt(&mut session, "p2", "upd", &[Some(b"hot")], budget, &abort)
      .await
      .expect_err("persistent lock under lock_timeout must fail");
    assert!(
      err.starts_with("55P03:"),
      "expected 55P03 lock timeout, got {err}"
    );
    assert!(
      started.elapsed() < Duration::from_secs(1),
      "retry loop must share one lock deadline"
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn concurrent_32_hot_row_updates_and_inserts_succeed_zero_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, engine, auth) = setup_mock_instance().await?;
    let budget = TimeoutBudget::empty();
    let ok_cnt = Rc::new(Cell::new(0u32));
    let mut handle_li: Vec<JoinHandle<Result<(), String>>> = Vec::with_capacity(32);

    // 32 concurrent workers hammering the exact same hot row via fast update.
    for worker in 0..32u32 {
      let engine = Rc::clone(&engine);
      let auth = auth.clone();
      let ok_cnt = Rc::clone(&ok_cnt);
      let handle = try_spawn_local(async move {
        let mut session = EmbedSqlSession::new(engine, auth);
        let abort = AbortSource::new().token();
        sql(
          session
            .parse(
              "upd",
              "UPDATE usertable SET n = n + 1 WHERE ycsb_key = $1",
              &[],
              budget,
              &abort,
            )
            .await,
        )?;
        for round in 0..3u32 {
          let portal = format!("u_{worker}_{round}");
          sql(session.begin_simple_batch(budget, &abort).await)?;
          run_extended_stmt(
            &mut session,
            &portal,
            "upd",
            &[Some(b"hot")],
            budget,
            &abort,
          )
          .await?;
          sql(session.sync(true).await)?;
          ok_cnt.set(ok_cnt.get().saturating_add(1));
        }
        Ok(())
      })
      .map_err(|_| "spawn update worker failed")?;
      handle_li.push(handle);
    }
    for handle in handle_li {
      handle.await??;
    }
    assert_eq!(ok_cnt.get(), 96);

    let mut verify = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let abort = AbortSource::new().token();
    let out = sql(
      verify
        .execute_simple(
          "SELECT n FROM usertable WHERE ycsb_key = 'hot'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(first_cell_text(out[0].clone()).as_deref(), Some("96"));

    // 32 concurrent workers inserting distinct keys into the fresh table.
    let mut ins_handle_li: Vec<JoinHandle<Result<(), String>>> = Vec::with_capacity(32);
    for worker in 0..32u32 {
      let engine = Rc::clone(&engine);
      let auth = auth.clone();
      let handle = try_spawn_local(async move {
        let mut session = EmbedSqlSession::new(engine, auth);
        let abort = AbortSource::new().token();
        let key = format!("user{worker:04}");
        let stmt = format!("INSERT INTO usertable VALUES ('{key}', 'val', {worker})");
        sql(session.execute_simple(&stmt, budget, &abort).await)?;
        Ok(())
      })
      .map_err(|_| "spawn insert worker failed")?;
      ins_handle_li.push(handle);
    }
    for handle in ins_handle_li {
      handle.await??;
    }
    let cnt_out = sql(
      verify
        .execute_simple("SELECT COUNT(*) FROM usertable", budget, &abort)
        .await,
    )?;
    assert_eq!(first_cell_text(cnt_out[0].clone()).as_deref(), Some("33"));

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn autocommit_insert_retries_transient_errors_but_not_unique_or_undetermined() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, engine, auth, metric) = setup_conflict_instance().await?;
    let mut session = EmbedSqlSession::new(engine, auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    metric.reset();
    {
      let mut q = metric.data_commit_fault_q.borrow_mut();
      q.push_back(KvErr::StaleEpoch {
        expected: Epoch::new(2),
        actual: Epoch::new(1),
      });
      q.push_back(KvErr::KeyLocked);
    }
    sql(
      session
        .execute_simple(
          "INSERT INTO usertable VALUES ('new1', 'ok', 1)",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(data_commit_cnt(&metric), 3);

    // Duplicate PK (`23505`) must fail immediately without retry.
    let before = data_commit_cnt(&metric);
    let dup_err = sql(
      session
        .execute_simple(
          "INSERT INTO usertable VALUES ('new1', 'dup', 2)",
          budget,
          &abort,
        )
        .await,
    )
    .expect_err("duplicate PK must not be retried");
    assert!(
      dup_err.starts_with("23505:"),
      "expected 23505, got {dup_err}"
    );
    assert!(data_commit_cnt(&metric) - before <= 1);

    // `Undetermined` must never be replayed blindly.
    metric
      .data_commit_fault_q
      .borrow_mut()
      .push_back(KvErr::Unavailable(
        "transaction outcome undetermined".into(),
      ));
    let before = data_commit_cnt(&metric);
    let undet_err = sql(
      session
        .execute_simple(
          "INSERT INTO usertable VALUES ('new2', 'undet', 3)",
          budget,
          &abort,
        )
        .await,
    )
    .expect_err("undetermined insert must never retry");
    assert!(
      undet_err.contains("undetermined"),
      "expected undetermined error, got {undet_err}"
    );
    assert_eq!(data_commit_cnt(&metric) - before, 1);

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
