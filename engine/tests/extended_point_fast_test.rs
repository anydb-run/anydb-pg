//! Regression tests for the zero-txn point-select fast path and single-TSO
//! snapshot reuse across extended-query pipelines and explicit transactions.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use anydb_spi_kv::{KvErr, KvStore};
use hio::MockRuntime;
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

async fn setup_kv() -> Result<
  (
    Rc<ProbeMetric>,
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(store, keyspace, &cfg)?;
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
  let mut session = EmbedSqlSession::new(engine, auth);
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    session
      .execute_simple(
        "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES ('k1', 'v1')",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((metric, instance, session))
}

#[test]
fn extended_point_select_uses_single_tso_and_preserves_pipeline_and_explicit_txn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, instance, mut session) = setup_kv().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let text_fmt = [FormatCode::Text];

    // Prepare statements outside the measured TSO assertions.
    sql(
      session
        .parse("sel", "SELECT v FROM kv WHERE k = $1", &[], budget, &abort)
        .await,
    )?;
    sql(
      session
        .parse(
          "ins",
          "INSERT INTO kv (k, v) VALUES ($1, $2)",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // Warm the prepared plan once so the measured execution only covers the
    // read fast path itself.
    let warm_param: [Option<&[u8]>; 1] = [Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "pw",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &warm_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let warm_out = sql(session.execute_portal("pw", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(warm_out).as_deref(), Some("v1"));
    sql(session.sync(true).await)?;

    // 1. Implicit extended pipeline with a single PK point SELECT must take the
    // zero-txn, zero-TSO fast path (0 txns total, 0 scans).
    metric.reset();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p1",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &warm_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let out = sql(session.execute_portal("p1", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(out).as_deref(), Some("v1"));
    sql(session.sync(true).await)?;
    assert_eq!(
      metric.begin_cnt.get(),
      0,
      "implicit extended point select should open 0 txns via latest snapshot read"
    );
    assert_eq!(
      metric.scan_req_cnt.get(),
      0,
      "implicit extended point select should bypass table scan"
    );

    // 2. Multi-statement implicit extended pipeline (INSERT then SELECT before
    // sync) must observe the uncommitted write from the same pipeline.
    let ins_param: [Option<&[u8]>; 2] = [Some(b"k2"), Some(b"v2")];
    let k2_param: [Option<&[u8]>; 1] = [Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "pi",
          stmt: "ins",
          param_format_li: &text_fmt,
          param_val_li: &ins_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let _ = sql(session.execute_portal("pi", 0, budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "ps",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &k2_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let vis_out = sql(session.execute_portal("ps", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(vis_out).as_deref(), Some("v2"));
    sql(session.sync(true).await)?;

    // 3. Explicit BEGIN; SELECT ... WHERE k = $1; COMMIT; must return the row
    // and reuse the freshly opened transaction's start_ts (1 SqlTxn::begin, not
    // a second begin_stmt_snapshot; the first statement in an explicit txn also
    // acquires its durable AccessShare table lock: 3 lock txns + 1 SqlTxn = 4).
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    metric.reset();
    sql(
      session
        .bind(BindReq {
          portal: "pe",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &k2_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let exp_out = sql(session.execute_portal("pe", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(exp_out).as_deref(), Some("v2"));
    assert_eq!(
      metric.begin_cnt.get(),
      4,
      "first select in a fresh explicit transaction should open 1 SqlTxn after 3 durable AccessShare lock begins"
    );
    assert_eq!(
      metric.user_scan_req_cnt.get(),
      0,
      "explicit extended point select should bypass table scan"
    );
    let last_tso = metric
      .last_hlc
      .get()
      .and_then(|hlc| anydb_cdc::hlc_to_tso(hlc).ok())
      .map(|tso| tso.get());
    assert_eq!(
      Some(metric.last_user_read_ts.get()),
      last_tso,
      "first select in explicit txn must read at SqlTxn::start_ts without an extra snapshot begin"
    );
    // A second select in the same explicit txn already holds AccessShare and
    // refreshes its statement snapshot with exactly 1 begin.
    metric.reset();
    sql(
      session
        .bind(BindReq {
          portal: "pe2",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &k2_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let exp_out2 = sql(session.execute_portal("pe2", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(exp_out2).as_deref(), Some("v2"));
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "subsequent select in same explicit txn must only open 1 statement snapshot"
    );
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

async fn setup_fault_kv() -> Result<
  (
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    EmbedSqlSession<ProbeStore>,
    EmbedSqlSession<ProbeStore>,
    Rc<ProbeMetric>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(store, keyspace, &cfg)?;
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
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let peer = EmbedSqlSession::new(engine, auth);
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    session
      .execute_simple(
        "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT, n INT); INSERT INTO kv VALUES ('k1', 'v1', 1)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, session, peer, metric))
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
fn zero_tso_point_select_reads_latest_without_begin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, _peer, metric) = setup_fault_kv().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let k1: [Option<&[u8]>; 1] = [Some(b"k1")];
    sql(
      session
        .parse("sel", "SELECT v FROM kv WHERE k = $1", &[], budget, &abort)
        .await,
    )?;

    // Warm once outside the assertion window.
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "pw", "sel", &k1, budget, &abort).await?;
    sql(session.sync(true).await)?;

    metric.reset();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let out = run_extended_stmt(&mut session, "p1", "sel", &k1, budget, &abort).await?;
    assert_eq!(out.as_deref(), Some("v1"));
    sql(session.sync(true).await)?;

    assert_eq!(
      metric.begin_cnt.get(),
      0,
      "zero-TSO extended point select must open 0 txns"
    );
    assert_eq!(*metric.get_read_ts_li.borrow(), vec![(1, None)]);

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn implicit_extended_point_update_retries_conflicts_and_preserves_pipeline_semantics() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, mut peer, metric) = setup_fault_kv().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      session
        .parse(
          "upd",
          "UPDATE kv SET v = $1 WHERE k = $2",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "inc",
          "UPDATE kv SET n = n + 1 WHERE k = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "ins",
          "INSERT INTO kv (k, v, n) VALUES ($1, $2, $3)",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // 1. Implicit single-statement extended UPDATE takes the optimistic path
    // (0 row locks and 0 `table_ddl_fence_key` reads/locks when uncontended).
    metric.reset();
    let upd_a: [Option<&[u8]>; 2] = [Some(b"va"), Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u0", "upd", &upd_a, budget, &abort).await?;
    sql(session.sync(true).await)?;
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "uncontended implicit extended UPDATE should open 1 optimistic txn"
    );
    assert_eq!(
      metric.write_commit_cnt.get(),
      1,
      "uncontended implicit extended UPDATE should commit in 1 txn"
    );
    assert_eq!(
      metric.lock_req_cnt.get(),
      0,
      "uncontended implicit extended UPDATE should acquire 0 locks under SchemaValidator"
    );
    assert_eq!(
      metric
        .get_key_li
        .borrow()
        .iter()
        .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
        .count(),
      0,
      "uncontended implicit extended UPDATE should read 0 table_ddl_fence_key entries at commit"
    );

    // 2. Conflict on optimistic commit and pessimistic lock retries cleanly.
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    metric.push_fault(ProbeFault::LockErr(KvErr::Conflict));
    let upd_b: [Option<&[u8]>; 2] = [Some(b"vb"), Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u1", "upd", &upd_b, budget, &abort).await?;
    sql(session.sync(true).await)?;
    assert!(
      metric.lock_req_cnt.get() >= 2,
      "Conflict on commit and lock must retry pessimistically"
    );
    let got = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("vb")
    );

    // 3. Conflict on optimistic read and commit retries without losing update.
    sql(
      peer
        .execute_simple("UPDATE kv SET n = 2 WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    let k1: [Option<&[u8]>; 1] = [Some(b"k1")];
    metric.push_fault(ProbeFault::GetErr(KvErr::Conflict));
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u2", "inc", &k1, budget, &abort).await?;
    sql(session.sync(true).await)?;
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u3", "inc", &k1, budget, &abort).await?;
    sql(session.sync(true).await)?;
    let got_n = sql(
      peer
        .execute_simple("SELECT n FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got_n
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("4")
    );

    // 4. Multi-statement implicit pipeline (INSERT then UPDATE before Sync)
    // stays uncommitted until Sync and commits both atomically.
    let ins_k2: [Option<&[u8]>; 3] = [Some(b"k2"), Some(b"v0"), Some(b"10")];
    let upd_k2: [Option<&[u8]>; 2] = [Some(b"v2"), Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "pi", "ins", &ins_k2, budget, &abort).await?;
    let _ = run_extended_stmt(&mut session, "pu", "upd", &upd_k2, budget, &abort).await?;
    let before_sync = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      before_sync.into_iter().next().and_then(first_cell_text),
      None
    );
    sql(session.sync(true).await)?;
    let after_sync = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_sync
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );

    // 5. Explicit BEGIN; UPDATE; COMMIT; stays locked until COMMIT.
    let upd_exp: [Option<&[u8]>; 2] = [Some(b"ve"), Some(b"k2")];
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "pe", "upd", &upd_exp, budget, &abort).await?;
    let before_commit = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      before_commit
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;
    let after_commit = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_commit
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("ve")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
