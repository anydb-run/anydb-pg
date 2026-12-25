//! Red-before / green-after regression tests for PG2_01, PG2_02, and PG4_01.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup,
  cdc_feed::BackgroundCdcFeed,
};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus,
  ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::{MockRuntime, try_spawn_local};
use hio_sync::{AbortSource, Notify};
use hlc_clock::HlcTs;
use probe_store::{ProbeCdcFeed, ProbeStore};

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

/// Wraps `ProbeStore` and pauses a single armed `read_ts = None` user-row read
/// right after fetching the committed bytes so a concurrent writer can commit
/// before `SqlTxn::begin` runs.
#[derive(Clone)]
struct InterleaveStore {
  inner: ProbeStore,
  armed: Rc<Cell<bool>>,
  hit_notify: Rc<Notify>,
  resume_notify: Rc<Notify>,
}

impl KvStore for InterleaveStore {
  type Txn = <ProbeStore as KvStore>::Txn;

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    let out = self.inner.get(key, read_ts, deadline).await?;
    if read_ts.is_none()
      && !anydb_catalog::is_system_key(key)
      && out.is_some()
      && self.armed.replace(false)
    {
      self.hit_notify.notify_one();
      self.resume_notify.notified().await;
    }
    Ok(out)
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    let out = self.inner.get_versioned(key, read_ts, deadline).await?;
    if read_ts.is_none()
      && !anydb_catalog::is_system_key(key)
      && out.is_some()
      && self.armed.replace(false)
    {
      self.hit_notify.notify_one();
      self.resume_notify.notified().await;
    }
    Ok(out)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

impl CdcSource for InterleaveStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.inner.poll_cdc(after, limit, deadline).await
  }
}

#[test]
fn pg2_01_autocommit_point_update_interleaved_before_txn_begin_preserves_lost_update() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let armed = Rc::new(Cell::new(false));
    let hit_notify = Rc::new(Notify::new());
    let resume_notify = Rc::new(Notify::new());
    let store = InterleaveStore {
      inner: probe,
      armed: Rc::clone(&armed),
      hit_notify: Rc::clone(&hit_notify),
      resume_notify: Rc::clone(&resume_notify),
    };
    let engine = EngineCtx::from_backend_with_keyspace(store, keyspace, &cfg)?;
    let instance: AnyDbInstance<InterleaveStore, BackgroundCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      sess_a
        .execute_simple(
          "CREATE TABLE t (id INT PRIMARY KEY, x INT); INSERT INTO t VALUES (1, 10)",
          budget,
          &abort,
        )
        .await,
    )?;

    // Warm plan cache before arming the interleave trap.
    sql(
      sess_a
        .execute_simple("UPDATE t SET x = x + 1 WHERE id = 1", budget, &abort)
        .await,
    )?;
    // Reset back to 10.
    sql(
      sess_a
        .execute_simple("UPDATE t SET x = 10 WHERE id = 1", budget, &abort)
        .await,
    )?;

    // Arm the pause right after Session A's out-of-txn latest read (`x = 10`).
    armed.set(true);
    let abort_a = abort.clone();
    let task_a = try_spawn_local(async move {
      let res = sql(
        sess_a
          .execute_simple("UPDATE t SET x = x + 1 WHERE id = 1", budget, &abort_a)
          .await
          .map(|_| ()),
      );
      (sess_a, res)
    })?;

    hit_notify.notified().await;
    // Session B runs and commits `x = x + 100` -> `110` BEFORE Session A calls `SqlTxn::begin`.
    sql(
      sess_b
        .execute_simple("UPDATE t SET x = x + 100 WHERE id = 1", budget, &abort)
        .await,
    )?;
    resume_notify.notify_one();

    let (mut sess_a, res_a) = task_a.await?;
    res_a?;

    let got = sql(
      sess_b
        .execute_simple("SELECT x FROM t WHERE id = 1", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("111"),
      "concurrent +100 commit must not be lost behind autocommit out-of-txn read"
    );

    // Also test implicit extended-protocol UPDATE under the same interleaving.
    sql(
      sess_a
        .parse(
          "u",
          "UPDATE t SET x = x + 1 WHERE id = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    let fmt = [FormatCode::Text];
    let p1: [Option<&[u8]>; 1] = [Some(b"1")];
    sql(sess_a.begin_simple_batch(budget, &abort).await)?;
    sql(
      sess_a
        .bind(BindReq {
          portal: "pw",
          stmt: "u",
          param_format_li: &fmt,
          param_val_li: &p1,
          result_format_li: &fmt,
        })
        .await,
    )?;
    let _ = sql(sess_a.execute_portal("pw", 0, budget, &abort).await)?;
    sql(sess_a.sync(true).await)?;

    // Reset x = 10 and arm extended interleaving.
    sql(
      sess_a
        .execute_simple("UPDATE t SET x = 10 WHERE id = 1", budget, &abort)
        .await,
    )?;
    armed.set(true);
    let abort_ext = abort.clone();
    let task_ext = try_spawn_local(async move {
      let fmt = [FormatCode::Text];
      let p1: [Option<&[u8]>; 1] = [Some(b"1")];
      sql(sess_a.begin_simple_batch(budget, &abort_ext).await)?;
      sql(
        sess_a
          .bind(BindReq {
            portal: "pe",
            stmt: "u",
            param_format_li: &fmt,
            param_val_li: &p1,
            result_format_li: &fmt,
          })
          .await,
      )?;
      let _ = sql(sess_a.execute_portal("pe", 0, budget, &abort_ext).await)?;
      sql(sess_a.sync(true).await)?;
      Ok::<_, String>(sess_a)
    })?;

    hit_notify.notified().await;
    sql(
      sess_b
        .execute_simple("UPDATE t SET x = x + 100 WHERE id = 1", budget, &abort)
        .await,
    )?;
    resume_notify.notify_one();
    let _sess_a = task_ext.await??;

    let got_ext = sql(
      sess_b
        .execute_simple("SELECT x FROM t WHERE id = 1", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got_ext
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("111")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn pg2_01_autocommit_hot_row_concurrent_accum_conserves_updates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
    let instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    sql(
      setup
        .execute_simple(
          "CREATE TABLE hot (id INT PRIMARY KEY, x INT); INSERT INTO hot VALUES (1, 0)",
          budget,
          &abort,
        )
        .await,
    )?;

    let worker_cnt = 8_usize;
    let iters = 25_usize;
    let ok_cnt = Rc::new(Cell::new(0_usize));
    let mut handles = Vec::with_capacity(worker_cnt);
    for _ in 0..worker_cnt {
      let eng = Rc::clone(&engine);
      let id = auth.clone();
      let ok = Rc::clone(&ok_cnt);
      let tok = abort.clone();
      handles.push(try_spawn_local(async move {
        let mut sess = EmbedSqlSession::new(eng, id);
        for _ in 0..iters {
          if sess
            .execute_simple("UPDATE hot SET x = x + 1 WHERE id = 1", budget, &tok)
            .await
            .is_ok()
          {
            ok.set(ok.get() + 1);
          }
        }
      })?);
    }
    for h in handles {
      h.await?;
    }
    assert_eq!(ok_cnt.get(), worker_cnt * iters);
    let got = sql(
      setup
        .execute_simple("SELECT x FROM hot WHERE id = 1", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("200")
    );
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn pg2_02_extended_dml_cte_deferred_trigger_fires_and_does_not_leak() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
    let instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      sess
        .execute_simple(
          "CREATE TABLE parent (id INT PRIMARY KEY);
           CREATE TABLE ok_t (id INT PRIMARY KEY);
           CREATE FUNCTION reject_def() RETURNS trigger AS $$
           BEGIN
             RAISE EXCEPTION 'deferred trigger fired' USING ERRCODE = 'P0001';
             RETURN NULL;
           END;
           $$ LANGUAGE plpgsql;
           CREATE CONSTRAINT TRIGGER parent_def AFTER INSERT ON parent
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_def();",
          budget,
          &abort,
        )
        .await,
    )?;

    let fmt = [FormatCode::Text];
    sql(
      sess
        .parse(
          "cte_ins",
          "WITH ins AS (INSERT INTO parent VALUES (1) RETURNING id) SELECT id FROM ins",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    // Standalone autocommit extended execution (`Parse` -> `Bind` -> `Execute(0)`):
    // must fire the `INITIALLY DEFERRED` constraint trigger and roll back.
    sql(
      sess
        .bind(BindReq {
          portal: "p",
          stmt: "cte_ins",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let err = sess
      .execute_portal("p", 0, budget, &abort)
      .await
      .expect_err("deferred constraint trigger must reject autocommit DML-CTE portal");
    assert_eq!(err.sqlstate, "P0001", "got {err:?}");
    let _ = sess.sync(false).await;

    // Implicit extended pipeline (`begin_simple_batch` -> `Bind` -> `Execute(0)` -> `Sync(true)`)
    // must also fire the deferred trigger at `Sync` and roll back.
    sql(sess.begin_simple_batch(budget, &abort).await)?;
    sql(
      sess
        .bind(BindReq {
          portal: "p2",
          stmt: "cte_ins",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let _ = sql(sess.execute_portal("p2", 0, budget, &abort).await)?;
    let sync_err = sess
      .sync(true)
      .await
      .expect_err("deferred constraint trigger must reject DML-CTE pipeline at Sync");
    assert_eq!(sync_err.sqlstate, "P0001", "got {sync_err:?}");

    // Row must be rolled back.
    let parent_cnt = sql(
      sess
        .execute_simple("SELECT count(*) FROM parent", budget, &abort)
        .await,
    )?;
    assert_eq!(
      parent_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("0")
    );

    // Subsequent unrelated transaction must succeed with zero leaked deferred triggers.
    sql(
      sess
        .execute_simple("INSERT INTO ok_t VALUES (42)", budget, &abort)
        .await,
    )?;
    let ok_val = sql(
      sess
        .execute_simple("SELECT id FROM ok_t", budget, &abort)
        .await,
    )?;
    assert_eq!(
      ok_val
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("42")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn pg2_02_streaming_portal_enforces_work_mem_and_streams_large_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      work_mem: 128 * 1024,
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
    let instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      sess
        .execute_simple(
          "CREATE TABLE big (id INT PRIMARY KEY, payload TEXT);",
          budget,
          &abort,
        )
        .await,
    )?;
    for batch in 0..15_i32 {
      let batch_start = batch * 100 + 1;
      let batch_end = batch_start + 99;
      sql(
        sess
          .execute_simple(
            &format!(
              "INSERT INTO big SELECT g, repeat('x', 512) FROM generate_series({batch_start}, {batch_end}) g;"
            ),
            budget,
            &abort,
          )
          .await,
      )?;
    }

    // Full unchunked `Execute(max_row = 0)` over ~780 KiB exceeds `work_mem * 4` (512 KiB)
    // inside `pull_portal_stream` and must return `53200` instead of unbounded growth.
    let fmt = [FormatCode::Text];
    sql(
      sess
        .parse("big_q", "SELECT id, payload FROM big", &[], budget, &abort)
        .await,
    )?;
    sql(sess.begin_simple_batch(budget, &abort).await)?;
    sql(
      sess
        .bind(BindReq {
          portal: "p_all",
          stmt: "big_q",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let mem_err = sess
      .execute_portal("p_all", 0, budget, &abort)
      .await
      .expect_err("unbounded Execute(0) past work_mem*4 must fail cleanly");
    assert_eq!(mem_err.sqlstate, "53200", "got {mem_err:?}");
    let _ = sess.sync(false).await;

    // Bounded incremental `Execute(max_row = 100)` across all 1,500 rows stays within
    // `work_mem` per batch and drains every row accurately.
    sql(sess.begin_simple_batch(budget, &abort).await)?;
    sql(
      sess
        .bind(BindReq {
          portal: "p_chunk",
          stmt: "big_q",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let mut total_rows = 0_usize;
    loop {
      match sql(sess.execute_portal("p_chunk", 100, budget, &abort).await)? {
        ExecOutput::RowSet(batch) => {
          total_rows += batch.row_li.len();
          if !batch.suspended {
            break;
          }
        }
        other => panic!("unexpected output {other:?}"),
      }
    }
    assert_eq!(total_rows, 1_500);
    sql(sess.sync(true).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn pg4_01_plpgsql_exception_rolls_back_extension_and_prevents_ghost_ddl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
    let instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      sess
        .execute_simple(
          "CREATE TABLE keep_tbl (id INT PRIMARY KEY);
           INSERT INTO keep_tbl VALUES (7);",
          budget,
          &abort,
        )
        .await,
    )?;

    // 1. `CREATE TABLE` inside `BEGIN ... EXCEPTION` must never leave a ghost table.
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             CREATE TABLE ghost_tbl (id INT);
             RAISE EXCEPTION 'boom';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let ghost_err = sess
      .execute_simple("SELECT * FROM ghost_tbl", budget, &abort)
      .await
      .expect_err("ghost_tbl must not exist after caught exception");
    assert_eq!(ghost_err.sqlstate, "42P01", "got {ghost_err:?}");

    // 2. `DROP TABLE` and `ALTER TABLE` inside `BEGIN ... EXCEPTION` must preserve `keep_tbl`.
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             DROP TABLE keep_tbl;
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;
           DO $$
           BEGIN
             ALTER TABLE keep_tbl ADD COLUMN extra TEXT;
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let kept = sql(
      sess
        .execute_simple("SELECT id FROM keep_tbl", budget, &abort)
        .await,
    )?;
    assert_eq!(
      kept.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("7")
    );
    let col_err = sess
      .execute_simple("SELECT extra FROM keep_tbl", budget, &abort)
      .await
      .expect_err("rolled-back ALTER TABLE column must not exist");
    assert_eq!(col_err.sqlstate, "42703", "got {col_err:?}");

    // 3. `CREATE EXTENSION` followed by `RAISE EXCEPTION` in DO block and function must roll back
    // both `pg_extension` / KV and `PluginReg`.
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             CREATE EXTENSION pg_trgm;
             RAISE EXCEPTION 'rollback ext';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let ext_cnt = sql(
      sess
        .execute_simple(
          "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(
      ext_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("0"),
      "failed subtransaction CREATE EXTENSION must not persist in pg_extension"
    );

    // 3b. PL/pgSQL function `BEGIN CREATE EXTENSION pg_trgm; RAISE EXCEPTION ... EXCEPTION`
    // and `DROP EXTENSION` rollback preserve extension state cleanly.
    sql(
      sess
        .execute_simple(
          "CREATE FUNCTION try_ext() RETURNS INT AS $$
           BEGIN
             CREATE EXTENSION pg_trgm;
             RAISE EXCEPTION 'boom inside fn';
           EXCEPTION WHEN OTHERS THEN
             RETURN 1;
           END;
           $$ LANGUAGE plpgsql;
           SELECT try_ext();",
          budget,
          &abort,
        )
        .await,
    )?;
    let fn_ext_cnt = sql(
      sess
        .execute_simple(
          "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(
      fn_ext_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("0"),
      "failed PL function CREATE EXTENSION must roll back pg_extension"
    );

    sql(
      sess
        .execute_simple("CREATE EXTENSION pg_trgm", budget, &abort)
        .await,
    )?;
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             DROP EXTENSION pg_trgm;
             RAISE EXCEPTION 'rollback drop ext';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let kept_ext_cnt = sql(
      sess
        .execute_simple(
          "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(
      kept_ext_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("1"),
      "rolled-back DROP EXTENSION must keep pg_trgm installed"
    );
    sql(
      sess
        .execute_simple("DROP EXTENSION pg_trgm", budget, &abort)
        .await,
    )?;

    // 4. Explicit outer transaction GUC + table visibility survives inner EXCEPTION rollback.
    sql(sess.execute_simple("BEGIN", budget, &abort).await)?;
    sql(
      sess
        .execute_simple("SET LOCAL application_name = 'outer_app'", budget, &abort)
        .await,
    )?;
    sql(
      sess
        .execute_simple("INSERT INTO keep_tbl VALUES (99)", budget, &abort)
        .await,
    )?;
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             SET LOCAL application_name = 'inner_app';
             INSERT INTO keep_tbl VALUES (100);
             CREATE EXTENSION pg_trgm;
             RAISE EXCEPTION 'abort inner';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let app_name = sql(
      sess
        .execute_simple("SHOW application_name", budget, &abort)
        .await,
    )?;
    assert_eq!(
      app_name
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("outer_app")
    );
    let rows = sql(
      sess
        .execute_simple("SELECT count(*) FROM keep_tbl", budget, &abort)
        .await,
    )?;
    assert_eq!(
      rows.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("2")
    );
    sql(sess.execute_simple("COMMIT", budget, &abort).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
