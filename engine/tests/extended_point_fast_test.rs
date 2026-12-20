//! Regression tests for the zero-txn point-select fast path and single-TSO
//! snapshot reuse across extended-query pipelines and explicit transactions.

use std::{error, rc::Rc};

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
use hio::{MockRuntime, sync::AbortSource};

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
    MockCluster,
    AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster>,
    EmbedSqlSession<MockTiKvClient>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace), &cfg)?;
  let instance = AnyDbInstance::from_engine(
    cfg,
    engine,
    &PluginSet::new(),
    Tso::ZERO,
    Rc::new(cluster.clone()),
  )
  .await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity;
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
  Ok((cluster, instance, session))
}

#[test]
fn extended_point_select_uses_single_tso_and_preserves_pipeline_and_explicit_txn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, instance, mut session) = setup_kv().await?;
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
        .parse("ins", "INSERT INTO kv (k, v) VALUES ($1, $2)", &[], budget, &abort)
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
    // zero-txn fast path (1 TSO total, 0 scans).
    let scan_before = cluster.scan_call_cnt();
    let ts_before = cluster.tso_one();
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
    let ts_after = cluster.tso_one();
    let fast_tso = (ts_after & 0x3_ffff) - (ts_before & 0x3_ffff) - 1;
    assert_eq!(
      fast_tso, 1,
      "implicit extended point select should use exactly 1 TSO"
    );
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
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
    // and reuse the freshly opened transaction's start_ts (1 TSO, not 2).
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    let exp_before = cluster.tso_one();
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
    let exp_after = cluster.tso_one();
    let exp_tso = (exp_after & 0x3_ffff) - (exp_before & 0x3_ffff) - 1;
    assert_eq!(
      exp_tso, 1,
      "first select in a fresh explicit transaction should reuse start_ts"
    );
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
