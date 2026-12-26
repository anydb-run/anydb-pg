//! Regression tests for `r36p01` (Int4 storage & ALTER/CTAS type gate),
//! `r36p05` (DROP CONSTRAINT PK explicit-txn HNSW guard & partitioned rekey),
//! and `r36p06` (REFRESH MATERIALIZED VIEW WITH NO DATA atomic fence CAS).

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum, PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{MetaKind, hnsw_intent_db_prefix, meta_object_key};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup, engine::EngineCtx};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{decode_canonical_row, encode_canonical_row};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;
use ordkey::prefix_end;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn exec_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<PgDiag>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn run_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

async fn scalar<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = run_sql(session, sql).await?;
  Ok(
    rows
      .first()
      .and_then(|row| cell_text(row, 0))
      .unwrap_or_else(|| String::from("NULL")),
  )
}

#[test]
fn r36p01_int4_persistable_and_alter_ctas_reject_unsupported() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("r36", "r36_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run_sql(
      &mut session,
      "CREATE TABLE r36_int (id INT PRIMARY KEY, s SERIAL, v INT4)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO r36_int (id, v) VALUES (1, 42), (2, -7)",
    )
    .await?;
    run_sql(&mut session, "UPDATE r36_int SET v = 99 WHERE id = 1").await?;
    assert_eq!(
      scalar(&mut session, "SELECT v FROM r36_int WHERE id = 1").await?,
      "99"
    );
    assert_eq!(
      scalar(&mut session, "SELECT s FROM r36_int WHERE id = 2").await?,
      "2"
    );

    // Unsupported types must be rejected uniformly across CREATE, ADD COLUMN,
    // ALTER COLUMN TYPE, and array element types. Note that the parser currently
    // lowers `*range`/`*multirange` names to `SqlType::Text`, so test real
    // non-persistable geometric and vector types here.
    for sql in [
      "CREATE TABLE r36_bad_pt (c point)",
      "ALTER TABLE r36_int ADD COLUMN c point",
      "ALTER TABLE r36_int ADD COLUMN c box",
      "ALTER TABLE r36_int ADD COLUMN c polygon",
      "ALTER TABLE r36_int ADD COLUMN c int2vector",
      "ALTER TABLE r36_int ADD COLUMN c point[]",
      "CREATE TABLE r36_empty (id INT)",
    ] {
      if sql.starts_with("CREATE TABLE r36_empty") {
        run_sql(&mut session, sql).await?;
        continue;
      }
      let err = exec_sql(&mut session, sql)
        .await
        .err()
        .ok_or_else(|| format!("expected 0A000 for `{sql}`"))?;
      assert_eq!(err.sqlstate, "0A000", "sql={sql}, msg={}", err.message);
    }
    let alter_err = exec_sql(
      &mut session,
      "ALTER TABLE r36_empty ALTER COLUMN id TYPE box",
    )
    .await
    .err()
    .ok_or("expected 0A000 for ALTER COLUMN TYPE box")?;
    assert_eq!(alter_err.sqlstate, "0A000");

    // CTAS with Int4 columns must succeed and preserve rows.
    run_sql(
      &mut session,
      "CREATE TABLE r36_ctas AS SELECT id, v FROM r36_int",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r36_ctas").await?,
      "2"
    );

    // Verify Row v2 canonical round-trip for Int4 scalar matches the table schema.
    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        "r36_int",
      )
      .ok_or("r36_int missing from catalog")?
      .meta
      .clone();
    let col_li = [(ColId::new(1), OwnedDatum::Int4(-123_456))];
    let encoded = encode_canonical_row(&col_li)?;
    let decoded = decode_canonical_row(&encoded, &[ColId::new(1)], &meta)?;
    assert_eq!(decoded, vec![(ColId::new(1), OwnedDatum::Int4(-123_456))]);
    Ok(())
  })
}

#[test]
fn r36p05_drop_pk_hnsw_explicit_guard_and_partition_rekey() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("r36h", "r36h_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());

    run_sql(&mut session, "CREATE EXTENSION vector").await?;
    // Create the partitioned parent with PK and empty HNSW index first, then
    // declare the child partition with `PARTITION OF` so metadata copies
    // directly without triggering an online PD GC backfill.
    run_sql(
      &mut session,
      "CREATE TABLE r36_pvec (id BIGINT NOT NULL, p BIGINT NOT NULL, emb VECTOR(2), PRIMARY KEY (id, p)) PARTITION BY RANGE (p)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX r36_pvec_hnsw ON r36_pvec USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE r36_pvec_1 PARTITION OF r36_pvec FOR VALUES FROM (1) TO (10)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO r36_pvec VALUES (10, 1, '[1,0]'), (20, 1, '[0,1]')",
    )
    .await?;

    // Explicit transaction block on the child partition must observe the root
    // HNSW index and reject PK drop with 25001.
    run_sql(&mut session, "BEGIN").await?;
    let child_err = exec_sql(
      &mut session,
      "ALTER TABLE r36_pvec_1 DROP CONSTRAINT r36_pvec_pkey",
    )
    .await
    .err()
    .ok_or("expected 25001 for explicit-txn child partition PK drop on shared HNSW table")?;
    assert_eq!(child_err.sqlstate, "25001", "msg={}", child_err.message);
    run_sql(&mut session, "ROLLBACK").await?;

    // Auto-commit PK drop succeeds, rebuilds the root HNSW handles, and
    // clears every staged HNSW intent marker.
    run_sql(
      &mut session,
      "ALTER TABLE r36_pvec_1 DROP CONSTRAINT r36_pvec_pkey",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id FROM r36_pvec ORDER BY emb <-> '[1,0]' LIMIT 1"
      )
      .await?,
      "10"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id FROM r36_pvec ORDER BY emb <-> '[0,1]' LIMIT 1"
      )
      .await?,
      "20"
    );
    let backend = engine.probe().kv.backend();
    let prefix = hnsw_intent_db_prefix(auth.tenant_id.get(), auth.db_id.get());
    let end = prefix_end(&prefix).ok_or("intent prefix has no successor")?;
    let leftover = backend
      .scan(&KeyRange::forward(prefix, end, 1_000), None, None)
      .await?;
    assert!(
      leftover.is_empty(),
      "expected zero leftover HNSW intent markers, got {}",
      leftover.len()
    );
    Ok(())
  })
}

#[derive(Clone)]
struct HijackFenceKv {
  inner: ScopedMemKvStore,
  armed: Rc<Cell<bool>>,
  seen_commit_cnt: Rc<Cell<usize>>,
  hijacked: Rc<Cell<bool>>,
  view_key_raw: Rc<RefCell<Option<Vec<u8>>>>,
  hijacked_val: Rc<RefCell<Option<Vec<u8>>>>,
}

struct HijackFenceTxn {
  inner: ScopedMemKvTxn,
  inner_store: ScopedMemKvStore,
  armed: Rc<Cell<bool>>,
  seen_commit_cnt: Rc<Cell<usize>>,
  hijacked: Rc<Cell<bool>>,
  view_key_raw: Rc<RefCell<Option<Vec<u8>>>>,
  hijacked_val: Rc<RefCell<Option<Vec<u8>>>>,
  has_view_write: bool,
}

impl HijackFenceTxn {
  fn note_write(&mut self, key: &[u8]) {
    if self.armed.get()
      && !self.hijacked.get()
      && let Some(raw_key) = self.view_key_raw.borrow().as_ref()
      && raw_key.as_slice() == key
    {
      self.has_view_write = true;
    }
  }
}

impl KvTxn for HijackFenceTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.note_write(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.note_write(&key);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.note_write(&key);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.note_write(&key);
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.armed.get() && !self.hijacked.get() && self.has_view_write {
      let seen = self.seen_commit_cnt.get() + 1;
      self.seen_commit_cnt.set(seen);
      // 1st commit is `claim_view_refresh`; hijack the 2nd (`finish_view_refresh`)
      // to simulate another node taking over after the fence was verified.
      let raw_key = if seen == 2 {
        self.view_key_raw.borrow().clone()
      } else {
        None
      };
      if let Some(raw_key) = raw_key {
        self.hijacked.set(true);
        let mut hijacked_bytes = self
          .inner_store
          .get(&raw_key, None, None)
          .await?
          .unwrap_or_default();
        // Flip the trailing `fence_token` byte so the concurrent committed row
        // belongs to a different refresh owner; neither `finish_view_refresh`
        // nor the subsequent `abort_view_refresh` may touch it.
        if let Some(last) = hijacked_bytes.last_mut() {
          *last ^= 0x01;
        }
        *self.hijacked_val.borrow_mut() = Some(hijacked_bytes.clone());
        let fence = self.inner_store.shard_fence(&raw_key)?;
        self
          .inner_store
          .write_batch(
            &[fence],
            &[WriteItem {
              key: raw_key,
              op: WriteOp::Put(hijacked_bytes),
              cond: WriteCond::None,
            }],
            None,
          )
          .await?;
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for HijackFenceKv {
  type Txn = HijackFenceTxn;

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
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
    let inner = self.inner.begin(deadline).await?;
    Ok(HijackFenceTxn {
      inner,
      inner_store: self.inner.clone(),
      armed: Rc::clone(&self.armed),
      seen_commit_cnt: Rc::clone(&self.seen_commit_cnt),
      hijacked: Rc::clone(&self.hijacked),
      view_key_raw: Rc::clone(&self.view_key_raw),
      hijacked_val: Rc::clone(&self.hijacked_val),
      has_view_write: false,
    })
  }
}

#[test]
fn r36p06_refresh_matview_with_no_data_is_atomic_and_fenced() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let inner = cluster.scoped(keyspace.clone());
    let armed = Rc::new(Cell::new(false));
    let hijacked = Rc::new(Cell::new(false));
    let view_key_raw = Rc::new(RefCell::new(None));
    let hijacked_val = Rc::new(RefCell::new(None));
    let wrapped = HijackFenceKv {
      inner: inner.clone(),
      armed: Rc::clone(&armed),
      seen_commit_cnt: Rc::new(Cell::new(0)),
      hijacked: Rc::clone(&hijacked),
      view_key_raw: Rc::clone(&view_key_raw),
      hijacked_val: Rc::clone(&hijacked_val),
    };
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      wrapped, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed("r36mv", "r36mv_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());

    run_sql(&mut session, "CREATE TABLE r36_src (id INT PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO r36_src VALUES (1), (2)").await?;
    run_sql(
      &mut session,
      "CREATE MATERIALIZED VIEW r36_mv AS SELECT id FROM r36_src",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r36_mv").await?,
      "2"
    );

    let view = engine
      .probe()
      .dir
      .borrow()
      .view_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .find(|entry| entry.meta.name.as_str() == "r36_mv")
      .ok_or("matview missing")?
      .clone();
    let raw_key = meta_object_key(
      MetaKind::View.table_id(),
      auth.tenant_id.get(),
      auth.db_id.get(),
      view.meta.schema_id.get(),
      u64::from(view.meta.view_id),
    );
    *view_key_raw.borrow_mut() = Some(raw_key.clone());

    // Normal WITH NO DATA transition succeeds atomically.
    run_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW r36_mv WITH NO DATA",
    )
    .await?;
    let after = engine
      .probe()
      .dir
      .borrow()
      .view_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .find(|entry| entry.meta.name.as_str() == "r36_mv")
      .ok_or("matview missing after WITH NO DATA")?
      .clone();
    assert!(!after.populated);
    assert!(after.refresh_fence.is_none());
    assert_eq!(after.refresh_epoch, view.refresh_epoch + 1);

    // Concurrent commit on the view key during `finish_view_refresh` commit
    // must trigger 40001 instead of blindly overwriting the newer owner row.
    armed.set(true);
    let err = exec_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW r36_mv WITH NO DATA",
    )
    .await
    .err()
    .ok_or("expected 40001 when view key changed before commit")?;
    assert!(hijacked.get(), "commit hook must have fired");
    assert_eq!(err.sqlstate, "40001", "msg={}", err.message);
    assert_eq!(
      inner.get(&raw_key, None, None).await?,
      *hijacked_val.borrow(),
      "concurrent owner view row must not be overwritten by stale WITH NO DATA"
    );
    Ok(())
  })
}
