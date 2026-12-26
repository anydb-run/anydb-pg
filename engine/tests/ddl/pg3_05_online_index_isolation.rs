//! Online GIN and HNSW index builds must keep unfinished handles isolated
//! from queries/snapshots and roll back partial partitioned builds cleanly.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::table_prefix_with;
use anydb_fts::store::KvGinStore;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use fts_kernel::TsQuery;
use hio::{MockRuntime, spawn_local, yield_now};
use hio_sync::{AbortSource, Notify};
use hlc_clock::HlcTs;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Gates table scans matching configured prefixes during online backfill.
struct BackfillGate {
  armed: Cell<bool>,
  entered: Cell<bool>,
  skip_cnt: Cell<usize>,
  release: Notify,
  prefix_li: RefCell<Vec<Vec<u8>>>,
}

impl BackfillGate {
  fn new() -> Self {
    Self {
      armed: Cell::new(false),
      entered: Cell::new(false),
      skip_cnt: Cell::new(0),
      release: Notify::new(),
      prefix_li: RefCell::new(Vec::new()),
    }
  }

  fn arm(&self, prefixes: Vec<Vec<u8>>, skip_cnt: usize) {
    *self.prefix_li.borrow_mut() = prefixes;
    self.skip_cnt.set(skip_cnt);
    self.entered.set(false);
    self.armed.set(true);
  }
}

/// Guards a spawned task so a wait loop exits cleanly if the task finishes or panics early.
struct TaskDoneGuard(Rc<Cell<bool>>);

impl Drop for TaskDoneGuard {
  fn drop(&mut self) {
    self.0.set(true);
  }
}

async fn wait_gate_entered(gate: &BackfillGate, done: &Cell<bool>) -> Result<(), &'static str> {
  while !gate.entered.get() {
    if done.get() {
      return Err("backfill task finished without reaching scan gate");
    }
    yield_now().await;
  }
  Ok(())
}

/// Forwarding KV store that pauses matching backfill scans without blocking the core.
#[derive(Clone)]
struct GateKv {
  inner: ScopedMemKvStore,
  gate: Rc<BackfillGate>,
}

impl GateKv {
  async fn maybe_pause_scan(&self, start: &[u8]) {
    if !self.gate.armed.get() {
      return;
    }
    let matched = {
      let prefixes = self.gate.prefix_li.borrow();
      prefixes.iter().any(|prefix| start.starts_with(prefix))
    };
    if !matched {
      return;
    }
    let skip = self.gate.skip_cnt.get();
    if skip > 0 {
      self.gate.skip_cnt.set(skip - 1);
      return;
    }
    self.gate.armed.set(false);
    self.gate.entered.set(true);
    self.gate.release.notified().await;
  }
}

struct GateTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  kv: GateKv,
}

impl KvTxn for GateTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, deadline)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.kv.maybe_pause_scan(&range.start).await;
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.kv.maybe_pause_scan(&range.start).await;
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fence_li, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for GateKv {
  type Txn = GateTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, read_ts, deadline)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.maybe_pause_scan(&range.start).await;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.maybe_pause_scan(&range.start).await;
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(GateTxn {
      inner: self.inner.begin(deadline).await?,
      kv: self.clone(),
    })
  }
}

type GateEnginePair = (Rc<EngineCtx<GateKv>>, Rc<BackfillGate>);

fn gated_engine(cfg: &AnyDbConfig) -> Result<GateEnginePair, String> {
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, cfg).map_err(|e| e.to_string())?;
  let gate = Rc::new(BackfillGate::new());
  let kv = GateKv {
    inner: cluster.scoped(keyspace.clone()),
    gate: Rc::clone(&gate),
  };
  let engine =
    EngineCtx::from_backend_with_keyspace(kv, keyspace, cfg).map_err(|e| e.to_string())?;
  Ok((Rc::new(engine), gate))
}

async fn run_sql(
  session: &mut EmbedSqlSession<GateKv>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
  let mut rows = Vec::new();
  for item in out {
    if let ExecOutput::RowSet(batch) = item {
      for row in batch.row_li {
        rows.push(
          row
            .iter()
            .map(|val| {
              val
                .as_deref()
                .map(|raw| String::from_utf8_lossy(raw).into_owned())
            })
            .collect(),
        );
      }
    }
  }
  Ok(rows)
}

async fn gin_search_count(
  engine: &EngineCtx<GateKv>,
  table_id: u64,
  col_id: ColId,
  term: &str,
) -> Result<Option<usize>, Box<dyn error::Error>> {
  let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
  let budget = txn.budget();
  let mut store = KvGinStore::new(&mut txn);
  let query = TsQuery::parse(term)?;
  let found = engine
    .tier2
    .gin_search(&mut store, table_id, col_id, &query, budget)
    .await?;
  Ok(found.map(|handles| handles.len()))
}

#[test]
fn write_only_gin_and_hnsw_stay_hidden_until_public_and_drop_by_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let (engine, gate) = gated_engine(&cfg)?;
    let (org, db, role) = engine
      .seed("pg3_05_iso", "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let identity = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());

    run_sql(
      &mut sess,
      "CREATE EXTENSION IF NOT EXISTS vector;\
       CREATE TABLE docs (id int8 PRIMARY KEY, body text, emb vector(3));\
       CREATE TABLE docs_other (id int8 PRIMARY KEY, body text);\
       INSERT INTO docs VALUES (1, 'alpha first', '[1,0,0]'), (2, 'alpha second', '[0,1,0]');\
       INSERT INTO docs_other VALUES (10, 'alpha other');\
       CREATE INDEX shared_name_idx ON docs_other USING gin (to_tsvector('english', body));",
    )
    .await?;

    let (docs_tid, docs_phys, body_col) = {
      let dir = engine.probe().dir.borrow();
      let embed = dir.table(org_id, db_id, "docs").ok_or("missing docs")?;
      let body_col = embed
        .meta
        .column_li
        .iter()
        .find(|col| col.name.as_str() == "body")
        .ok_or("missing body column")?
        .col_id;
      (
        embed.meta.table_id.get(),
        embed.meta.phys_table_id,
        body_col,
      )
    };
    let other_tid = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "docs_other")
      .ok_or("missing docs_other")?
      .meta
      .table_id
      .get();

    // Pause during GIN backfill before `Public` descriptor commit.
    gate.arm(vec![table_prefix_with(docs_phys, 0)], 0);
    let ddl_engine = Rc::clone(&engine);
    let ddl_identity = identity.clone();
    let gin_done = Rc::new(Cell::new(false));
    let gin_done_guard = TaskDoneGuard(Rc::clone(&gin_done));
    let gin_task = spawn_local(async move {
      let _done = gin_done_guard;
      let mut ddl_sess = EmbedSqlSession::new(ddl_engine, ddl_identity);
      ddl_sess
        .execute_simple(
          "CREATE INDEX CONCURRENTLY idx_docs_gin ON docs USING gin (to_tsvector('english', body));",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map(|_| ())
    });
    if let Err(msg) = wait_gate_entered(&gate, &gin_done).await {
      gin_task
        .await?
        .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
      return Err(msg.into());
    }

    assert!(engine.tier2.has_gin(docs_tid));
    assert!(!engine.tier2.has_public_gin(docs_tid));
    assert_eq!(gin_search_count(&engine, docs_tid, body_col, "alpha").await?, None);
    let idx_cnt = run_sql(
      &mut sess,
      "SELECT count(*) FROM pg_indexes WHERE tablename = 'docs' AND indexname = 'idx_docs_gin'",
    )
    .await?;
    assert_eq!(idx_cnt[0][0].as_deref(), Some("0"));
    let scan_rows = run_sql(
      &mut sess,
      "SELECT id FROM docs WHERE to_tsvector('english', body) @@ to_tsquery('english', 'alpha') ORDER BY id",
    )
    .await?;
    assert_eq!(scan_rows.len(), 2);
    // Concurrent DML maintains the write-only handle while backfill is paused.
    run_sql(&mut sess, "INSERT INTO docs VALUES (3, 'alpha late', '[0,0,1]')").await?;

    gate.release.notify_one();
    gin_task
      .await?
      .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;

    assert!(engine.tier2.has_public_gin(docs_tid));
    assert_eq!(
      gin_search_count(&engine, docs_tid, body_col, "alpha").await?,
      Some(3)
    );
    let pub_rows = run_sql(
      &mut sess,
      "SELECT id FROM docs WHERE to_tsvector('english', body) @@ to_tsquery('english', 'alpha') ORDER BY id",
    )
    .await?;
    assert_eq!(pub_rows.len(), 3);

    // Pause during HNSW backfill and verify read/snapshot isolation until commit.
    gate.arm(vec![table_prefix_with(docs_phys, 0)], 0);
    let hnsw_engine = Rc::clone(&engine);
    let hnsw_identity = identity.clone();
    let hnsw_done = Rc::new(Cell::new(false));
    let hnsw_done_guard = TaskDoneGuard(Rc::clone(&hnsw_done));
    let hnsw_task = spawn_local(async move {
      let _done = hnsw_done_guard;
      let mut ddl_sess = EmbedSqlSession::new(hnsw_engine, hnsw_identity);
      ddl_sess
        .execute_simple(
          "CREATE INDEX idx_docs_hnsw ON docs USING hnsw (emb vector_l2_ops);",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map(|_| ())
    });
    if let Err(msg) = wait_gate_entered(&gate, &hnsw_done).await {
      hnsw_task
        .await?
        .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
      return Err(msg.into());
    }

    assert!(engine.tier2.has_hnsw(docs_tid));
    assert!(!engine.tier2.has_public_hnsw(docs_tid));
    let hnsw_cnt = run_sql(
      &mut sess,
      "SELECT count(*) FROM pg_indexes WHERE tablename = 'docs' AND indexname = 'idx_docs_hnsw'",
    )
    .await?;
    assert_eq!(hnsw_cnt[0][0].as_deref(), Some("0"));

    gate.release.notify_one();
    hnsw_task
      .await?
      .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
    assert!(engine.tier2.has_public_hnsw(docs_tid));

    // Abort a conflicting-named GIN build mid-backfill and prove cleanup drops
    // only the aborted `index_id`, preserving `idx_docs_gin` and `docs_other.shared_name_idx`.
    gate.arm(vec![table_prefix_with(docs_phys, 0)], 0);
    let abort_src = AbortSource::new();
    let abort_token = abort_src.token();
    let fail_engine = Rc::clone(&engine);
    let fail_identity = identity;
    let abort_done = Rc::new(Cell::new(false));
    let abort_done_guard = TaskDoneGuard(Rc::clone(&abort_done));
    let abort_task = spawn_local(async move {
      let _done = abort_done_guard;
      let mut ddl_sess = EmbedSqlSession::new(fail_engine, fail_identity);
      ddl_sess
        .execute_simple(
          "CREATE INDEX shared_name_idx ON docs USING gin (to_tsvector('english', body));",
          TimeoutBudget::empty(),
          &abort_token,
        )
        .await
        .map(|_| ())
    });
    if let Err(msg) = wait_gate_entered(&gate, &abort_done).await {
      abort_task
        .await?
        .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
      return Err(msg.into());
    }
    abort_src.abort();
    gate.release.notify_one();
    let err = abort_task.await?.expect_err("aborted build must fail");
    assert_eq!(err.sqlstate, "57014");

    assert!(engine.tier2.has_public_gin(docs_tid));
    assert!(engine.tier2.has_public_gin(other_tid));
    assert_eq!(
      gin_search_count(&engine, docs_tid, body_col, "alpha").await?,
      Some(3)
    );
    let dir = engine.probe().dir.borrow();
    let docs_meta = &dir.table(org_id, db_id, "docs").ok_or("missing docs")?.meta;
    assert!(!docs_meta.index_li.iter().any(|i| i.name.as_str() == "shared_name_idx"));
    Ok(())
  })
}

#[test]
fn partitioned_online_index_failure_rolls_back_committed_children() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let (engine, gate) = gated_engine(&cfg)?;
    let (org, db, role) = engine
      .seed("pg3_05_part", "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let identity = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());

    run_sql(
      &mut sess,
      "CREATE TABLE part_t (id int8, grp int8, v int8, body text, PRIMARY KEY (grp, id)) PARTITION BY LIST (grp);\
       CREATE TABLE part_p1 PARTITION OF part_t FOR VALUES IN (1);\
       CREATE TABLE part_p2 PARTITION OF part_t FOR VALUES IN (2);\
       INSERT INTO part_t VALUES (1, 1, 10, 'alpha one'), (2, 1, 20, 'alpha two'),\
                                 (3, 2, 99, 'alpha three'), (4, 2, 99, 'alpha four');",
    )
    .await?;

    // Partition 1 is unique while Partition 2 has duplicates, so UNIQUE fails on the second leaf.
    let dup_err = sess
      .execute_simple(
        "CREATE UNIQUE INDEX idx_part_u ON part_t (grp, v);",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .expect_err("duplicate values in second partition must fail UNIQUE index build");
    assert_eq!(dup_err.sqlstate, "23505");

    for tbl in ["part_t", "part_p1", "part_p2"] {
      let (tid, sid) = {
        let dir = engine.probe().dir.borrow();
        let meta = &dir
          .table(org_id, db_id, tbl)
          .ok_or_else(|| format!("missing {tbl}"))?
          .meta;
        assert!(
          !meta
            .index_li
            .iter()
            .any(|idx| idx.name.as_str() == "idx_part_u"),
          "dir kept orphan idx_part_u on {tbl}"
        );
        (meta.table_id, meta.schema_id)
      };
      let persisted = engine
        .probe()
        .kv
        .get_table_rc(org_id, db_id, sid, tid, TimeoutBudget::empty())
        .await?
        .ok_or_else(|| format!("missing persisted {tbl}"))?;
      assert!(
        !persisted
          .index_li
          .iter()
          .any(|idx| idx.name.as_str() == "idx_part_u"),
        "KV kept orphan idx_part_u on {tbl}"
      );
    }

    // Now abort a partitioned GIN build on the second child partition after the first succeeds.
    let (parent_id, p1_id, p1_phys, p2_id, p2_phys) = {
      let dir = engine.probe().dir.borrow();
      let parent = dir.table(org_id, db_id, "part_t").ok_or("part_t")?;
      let p1 = dir.table(org_id, db_id, "part_p1").ok_or("part_p1")?;
      let p2 = dir.table(org_id, db_id, "part_p2").ok_or("part_p2")?;
      (
        parent.meta.table_id,
        p1.meta.table_id,
        p1.meta.phys_table_id,
        p2.meta.table_id,
        p2.meta.phys_table_id,
      )
    };
    gate.arm(
      vec![
        table_prefix_with(p1_phys, 0),
        table_prefix_with(p2_phys, 0),
      ],
      1,
    );
    let abort_src = AbortSource::new();
    let abort_token = abort_src.token();
    let gin_engine = Rc::clone(&engine);
    let part_done = Rc::new(Cell::new(false));
    let part_done_guard = TaskDoneGuard(Rc::clone(&part_done));
    let gin_task = spawn_local(async move {
      let _done = part_done_guard;
      let mut ddl_sess = EmbedSqlSession::new(gin_engine, identity);
      ddl_sess
        .execute_simple(
          "CREATE INDEX idx_part_gin ON part_t USING gin (to_tsvector('english', body));",
          TimeoutBudget::empty(),
          &abort_token,
        )
        .await
        .map(|_| ())
    });
    if let Err(msg) = wait_gate_entered(&gate, &part_done).await {
      gin_task
        .await?
        .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
      return Err(msg.into());
    }
    abort_src.abort();
    gate.release.notify_one();
    let abort_err = gin_task
      .await?
      .expect_err("aborted second-partition GIN build must fail");
    assert_eq!(abort_err.sqlstate, "57014");

    for tid in [parent_id, p1_id, p2_id] {
      assert!(!engine.tier2.has_gin(tid.get()));
      let sid = {
        let dir = engine.probe().dir.borrow();
        let meta = &dir.table_by_id(org_id, db_id, tid).ok_or("missing table")?.meta;
        assert!(
          !meta
            .index_li
            .iter()
            .any(|idx| idx.name.as_str() == "idx_part_gin"),
          "dir kept orphan idx_part_gin on {:?}",
          tid
        );
        meta.schema_id
      };
      let persisted = engine
        .probe()
        .kv
        .get_table_rc(org_id, db_id, sid, tid, TimeoutBudget::empty())
        .await?
        .ok_or("missing persisted partition table")?;
      assert!(
        !persisted
          .index_li
          .iter()
          .any(|idx| idx.name.as_str() == "idx_part_gin"),
        "KV kept orphan idx_part_gin on {:?}",
        tid
      );
    }
    Ok(())
  })
}
