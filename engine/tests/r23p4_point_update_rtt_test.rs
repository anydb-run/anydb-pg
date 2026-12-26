//! Regression tests for concurrent first-RTT autocommit point updates,
//! conflict fallbacks, hot-lease fence suppression, and pipeline atomicity.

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

fn cmd_tag(out: ExecOutput<'_>) -> Option<String> {
  match out {
    ExecOutput::Command { cmd_tag } => Some(cmd_tag.into_owned()),
    _ => None,
  }
}

fn is_ddl_fence_key(key: &[u8]) -> bool {
  key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01")
}

async fn setup() -> Result<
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
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let peer = EmbedSqlSession::new(engine, auth);
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    session
      .execute_simple(
        "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT, n INT); \
         INSERT INTO kv VALUES ('k1', 'v1', 1), ('k2', 'v2', 10)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, session, peer, metric))
}

async fn run_ext<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  portal: &str,
  stmt: &str,
  param_li: &[Option<&[u8]>],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<Option<String>, String> {
  let fmt = [FormatCode::Text];
  sql(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &fmt,
        param_val_li: param_li,
        result_format_li: &fmt,
      })
      .await,
  )?;
  let out = sql(session.execute_portal(portal, 0, budget, abort).await)?;
  Ok(cmd_tag(out))
}

#[test]
fn point_update_overlaps_tso_and_max_ts_read_with_one_pc_and_hot_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, mut peer, metric) = setup().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    // Publish a live node lease, then warm plan cache, txid allocator, and
    // schema-fence proof before measuring.
    instance.engine_handle().publish_node_lease(budget).await?;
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

    // Warm plan cache, txid allocator, and schema lease before measuring.
    sql(
      session
        .execute_simple("UPDATE kv SET v = 'warm' WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let warm_p: [Option<&[u8]>; 2] = [Some(b"warm2"), Some(b"k1")];
    let _ = run_ext(&mut session, "pw", "upd", &warm_p, budget, &abort).await?;
    sql(session.sync(true).await)?;

    // 1. Single-statement implicit extended UPDATE under hot lease:
    // 1 latest Get + 1 optimistic write txn commit (0 obj_key catalog reads,
    // 0 row locks, 0 `table_ddl_fence_key` reads or locks under `SchemaValidator`).
    metric.reset();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let p_ext: [Option<&[u8]>; 2] = [Some(b"ext1"), Some(b"k1")];
    let tag = run_ext(&mut session, "p1", "upd", &p_ext, budget, &abort).await?;
    assert_eq!(tag.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "single-stmt extended UPDATE must open 1 write txn"
    );
    assert_eq!(
      metric.meta_obj_get_cnt.get(),
      0,
      "hot lease must skip obj_key catalog check"
    );
    assert_eq!(*metric.get_read_ts_li.borrow(), vec![(1, None)]);
    assert!(
      !metric
        .get_key_li
        .borrow()
        .iter()
        .any(|key| is_ddl_fence_key(key)),
      "hot-lease optimistic UPDATE must skip table_ddl_fence_key reads"
    );
    assert_eq!(metric.write_commit_cnt.get(), 1);
    assert_eq!(
      metric.lock_req_cnt.get(),
      0,
      "hot-lease optimistic UPDATE must acquire 0 locks"
    );

    // 2. Repeated single-statement extended UPDATE under hot lease keeps
    // exact 1 latest row Get + 1 optimistic write txn commit
    // (zero obj_key catalog reads, zero locks, zero `table_ddl_fence_key` reads).
    metric.reset();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let p_ext2: [Option<&[u8]>; 2] = [Some(b"ext2"), Some(b"k1")];
    let tag2 = run_ext(&mut session, "p2", "upd", &p_ext2, budget, &abort).await?;
    assert_eq!(tag2.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "hot-lease extended UPDATE must open 1 write txn"
    );
    assert_eq!(
      metric.meta_obj_get_cnt.get(),
      0,
      "hot lease must skip obj_key catalog check"
    );
    assert_eq!(*metric.get_read_ts_li.borrow(), vec![(1, None)]);
    assert!(
      !metric
        .get_key_li
        .borrow()
        .iter()
        .any(|key| is_ddl_fence_key(key)),
      "hot-lease optimistic UPDATE must skip table_ddl_fence_key reads"
    );
    assert_eq!(metric.write_commit_cnt.get(), 1);
    assert_eq!(
      metric.lock_req_cnt.get(),
      0,
      "hot-lease optimistic UPDATE must acquire 0 locks"
    );

    // 3. Missing row returns UPDATE 0 with zero commit/lock.
    metric.reset();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let p_miss: [Option<&[u8]>; 2] = [Some(b"ghost"), Some(b"nope")];
    let miss_tag = run_ext(&mut session, "pm", "upd", &p_miss, budget, &abort).await?;
    assert_eq!(miss_tag.as_deref(), Some("UPDATE 0"));
    sql(session.sync(true).await)?;
    assert_eq!(
      metric.write_commit_cnt.get(),
      0,
      "missing row must not commit"
    );
    assert_eq!(metric.lock_req_cnt.get(), 0);

    let got = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("ext2")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn point_update_fallbacks_and_multi_stmt_pipeline_atomicity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, mut peer, metric) = setup().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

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
    // Publish a live node lease, then warm plan cache, txid allocator, and
    // schema-fence proof before measuring.
    instance.engine_handle().publish_node_lease(budget).await?;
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
          "bulk_upd",
          "UPDATE kv SET n = n + 100 WHERE k IN ($1, $2)",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // Warm plan cache, txid allocator, and schema-fence proof without mutating
    // k1.v ("v1") or k1.n (1) asserted later in the test.
    sql(
      session
        .execute_simple("UPDATE kv SET v = 'v1' WHERE k = 'k1'", budget, &abort)
        .await,
    )?;

    // 1. KeyLocked on latest Get falls back cleanly to pessimistic lock path.
    metric.reset();
    metric.push_fault(ProbeFault::GetErr(KvErr::KeyLocked));
    let k1: [Option<&[u8]>; 1] = [Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let kl_tag = run_ext(&mut session, "p_kl", "inc", &k1, budget, &abort).await?;
    assert_eq!(kl_tag.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "KeyLocked fallback must open 1 pessimistic txn"
    );
    assert!(
      metric.lock_req_cnt.get() >= 1,
      "KeyLocked must trigger pessimistic fallback"
    );

    // 2. Conflict on optimistic commit falls back without lost update
    // and allocates a fresh txn for the pessimistic retry.
    metric.reset();
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let tag = run_ext(&mut session, "p_wc", "inc", &k1, budget, &abort).await?;
    assert_eq!(tag.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    assert!(
      metric.begin_cnt.get() >= 2,
      "Conflict fallback must allocate a fresh txn"
    );
    assert!(
      metric.lock_req_cnt.get() >= 1,
      "Conflict on commit must trigger pessimistic fallback"
    );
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
      Some("3")
    );

    // 3. Multi-statement implicit extended pipeline (2 UPDATEs) rolls back atomically on sync(false).
    let both_k: [Option<&[u8]>; 2] = [Some(b"k1"), Some(b"k2")];
    let upd_k2: [Option<&[u8]>; 2] = [Some(b"rolled_back"), Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_ext(&mut session, "b1", "bulk_upd", &both_k, budget, &abort).await?;
    let _ = run_ext(&mut session, "b2", "upd", &upd_k2, budget, &abort).await?;
    sql(session.sync(false).await)?;
    let after_rb_n = sql(
      peer
        .execute_simple("SELECT n FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_rb_n
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("3")
    );
    let after_rb_v = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_rb_v
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );

    // 4. Multi-statement implicit extended pipeline commits both UPDATEs atomically on sync(true).
    let upd_k2_ok: [Option<&[u8]>; 2] = [Some(b"committed"), Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_ext(&mut session, "c1", "bulk_upd", &both_k, budget, &abort).await?;
    let _ = run_ext(&mut session, "c2", "upd", &upd_k2_ok, budget, &abort).await?;
    // Peer must not observe partial updates before Sync.
    let before_sync = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      before_sync
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );
    sql(session.sync(true).await)?;
    let after_sync_n = sql(
      peer
        .execute_simple("SELECT n FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_sync_n
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("103")
    );
    let after_sync_v = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_sync_v
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("committed")
    );

    // 5. Explicit BEGIN with 2 point UPDATEs keeps both uncommitted until COMMIT.
    let e1: [Option<&[u8]>; 2] = [Some(b"exp1"), Some(b"k1")];
    let e2: [Option<&[u8]>; 2] = [Some(b"exp2"), Some(b"k2")];
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    let _ = run_ext(&mut session, "e1", "upd", &e1, budget, &abort).await?;
    let _ = run_ext(&mut session, "e2", "upd", &e2, budget, &abort).await?;
    let mid = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      mid.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("v1")
    );
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;
    let end1 = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      end1.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("exp1")
    );
    let end2 = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      end2.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("exp2")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
