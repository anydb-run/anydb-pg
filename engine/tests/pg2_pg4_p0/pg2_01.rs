use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
  cdc_feed::BackgroundCdcFeed,
};
use anydb_pg_proto::{BindReq, FormatCode, SqlSessionSpi};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus,
  ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::{MockRuntime, try_spawn_local};
use hio_sync::{AbortSource, Notify};
use hlc_clock::HlcTs;

use super::{
  TestResult, first_cell_text,
  probe_store::{ProbeCdcFeed, ProbeStore},
  sql, support,
};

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
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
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
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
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
