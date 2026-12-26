//! Regression tests for `R3L9_06`: comment-prefixed & escaped inline constraint
//! names in `ALTER TABLE ... ADD COLUMN`, corrupt `SYS_META_EXT` CFunc index error
//! propagation, and `DROP EXTENSION` fault preservation without split-brain.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{
  CatalogInvalidation, CatalogNameKind, DatabaseMeta, TableMeta, meta_name_key, obj_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
  engine::PgRoleRecord,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_tenant::TenantMeta;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;
use probe_store::{ProbeCdcFeed, ProbeFault, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type Row = Vec<Option<Vec<u8>>>;
type TestResult = Result<(), Box<dyn error::Error>>;

fn diag_str(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Row>, Box<PgDiag>> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell(rows: &[Row], row: usize, col: usize) -> String {
  rows[row][col].as_deref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

async fn setup_probe(
  db_name: &str,
) -> Result<
  (
    ProbeStore,
    Rc<ProbeMetric>,
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    Rc<EngineCtx<ProbeStore>>,
    (TenantMeta, DatabaseMeta, PgRoleRecord),
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (probe, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(probe.clone(), keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let handle = instance.engine_handle();
  let (org, db, role) = handle
    .seed("r3l9_org", db_name, "alice", TimeoutCeiling::default())
    .await?;
  let sess = EmbedSqlSession::new(
    Rc::clone(&handle),
    try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((probe, metric, instance, handle, (org, db, role), sess))
}

#[test]
fn r3l9_06_alter_table_add_column_parses_comment_and_escaped_constraint_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, _engine, _ids, mut sess) = setup_probe("r3l9_alter_db").await?;

    exec(&mut sess, "CREATE TABLE r3l9_t (id int PRIMARY KEY);")
      .await
      .map_err(diag_str)?;
    exec(
      &mut sess,
      r#"ALTER TABLE r3l9_t ADD COLUMN x int /* c */ CONSTRAINT "a""b" UNIQUE;"#,
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut sess,
      r#"ALTER TABLE r3l9_t ADD COLUMN y int CONSTRAINT /* mid */ "c""d" CHECK (y > 0);"#,
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut sess,
      "ALTER TABLE r3l9_t ADD COLUMN z int CONSTRAINT my_plain_chk CHECK (z > 0);",
    )
    .await
    .map_err(diag_str)?;

    let uniq = exec(
      &mut sess,
      "SELECT conname FROM pg_constraint WHERE conrelid = 'r3l9_t'::regclass AND contype = 'u';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(uniq.len(), 1);
    assert_eq!(cell(&uniq, 0, 0), "a\"b");

    let chks = exec(
      &mut sess,
      "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid = 'r3l9_t'::regclass AND contype = 'c';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(chks.len(), 1);
    assert_eq!(cell(&chks, 0, 0), "c\"d,my_plain_chk");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l9_06_corrupt_c_func_name_index_fails_explicitly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, engine, (org, db, _role), mut sess) =
      setup_probe("r3l9_cfunc_db").await?;

    let name_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      1,
      CatalogNameKind::CFunc,
      "bad_cfunc",
    );
    engine
      .probe()
      .kv
      .put_raw(&name_key, &[0x01, 0x02, 0x03], TimeoutBudget::empty())
      .await?;

    let err = exec(
      &mut sess,
      "CREATE FUNCTION bad_cfunc() RETURNS int AS '/tmp/nonexistent_r3l9.so', 'sym' LANGUAGE C;",
    )
    .await
    .expect_err("corrupt 3-byte CFunc name_key must fail explicitly instead of Ok(None)");
    assert!(!err.sqlstate.is_empty());

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l9_06_drop_extension_commit_failure_preserves_kv_and_registry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, metric, instance, engine, (org, db, role), mut sess) =
      setup_probe("r3l9_ext_drop_db").await?;

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_str)?;

    metric
      .fault_q
      .borrow_mut()
      .push_back(ProbeFault::CommitErr(KvErr::Internal(Box::from(
        "simulated drop extension commit failure",
      ))));

    let err = exec(&mut sess, "DROP EXTENSION pg_trgm;")
      .await
      .expect_err("injected commit failure must abort DROP EXTENSION");
    assert!(!err.sqlstate.is_empty());

    let scope = engine.try_plugin_scope(OrgId::new(org.tenant_id), db.db_id)?;
    assert!(
      engine
        .probe()
        .plugin_reg
        .borrow()
        .is_installed_in(scope, "pg_trgm")
    );

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let rows = exec(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell(&rows, 0, 0), "pg_trgm");

    let sim = exec(&mut fresh, "SELECT similarity('abc', 'abd') > 0;")
      .await
      .map_err(diag_str)?;
    assert_eq!(cell(&sim, 0, 0), "t");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l9_06_volatile_index_expression_rejected_explicitly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, _engine, _ids, mut sess) = setup_probe("r3l9_idx_db").await?;

    exec(&mut sess, "CREATE TABLE r3l9_idx_t (id int PRIMARY KEY);")
      .await
      .map_err(diag_str)?;
    let err = exec(
      &mut sess,
      "CREATE INDEX r3l9_bad_idx ON r3l9_idx_t ((random()));",
    )
    .await
    .expect_err("volatile expression index must fail explicitly");
    assert_eq!(err.sqlstate, "0A000");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[derive(Clone)]
struct BeginFailStore {
  inner: ScopedMemKvStore,
  fail_next_begin: Rc<Cell<bool>>,
}

struct BeginFailTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
}

impl KvTxn for BeginFailTxn {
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for BeginFailStore {
  type Txn = BeginFailTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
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
    if self.fail_next_begin.replace(false) {
      return Err(KvErr::Unavailable(Box::from(
        "simulated SqlTxn::begin failure",
      )));
    }
    let inner = self.inner.begin(deadline).await?;
    Ok(BeginFailTxn { inner })
  }
}

#[test]
fn ar71_01_drop_extension_begin_failure_preserves_registry_and_kv() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let fail_next_begin = Rc::new(Cell::new(false));
    let store = BeginFailStore {
      inner: cluster.scoped(keyspace.clone()),
      fail_next_begin: Rc::clone(&fail_next_begin),
    };
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org, db, role) = engine
      .seed(
        "ar71_01_org",
        "ar71_01_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_str)?;

    fail_next_begin.set(true);
    let err = exec(&mut sess, "DROP EXTENSION pg_trgm;")
      .await
      .err()
      .ok_or("injected begin failure must abort DROP EXTENSION")?;
    assert!(!err.sqlstate.is_empty());

    let scope = engine.try_plugin_scope(OrgId::new(org.tenant_id), db.db_id)?;
    assert!(
      engine
        .probe()
        .plugin_reg
        .borrow()
        .is_installed_in(scope, "pg_trgm")
    );

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let rows = exec(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell(&rows, 0, 0), "pg_trgm");

    let sim = exec(&mut fresh, "SELECT similarity('abc', 'abd') > 0;")
      .await
      .map_err(diag_str)?;
    assert_eq!(cell(&sim, 0, 0), "t");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ar71_03_expr_index_preserves_binder_err_and_rejects_corrupt_child_remap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, engine, (org, db, _role), mut sess) =
      setup_probe("ar71_03_db").await?;

    exec(
      &mut sess,
      "CREATE TABLE ar71_03_t (id int PRIMARY KEY, a int);",
    )
    .await
    .map_err(diag_str)?;
    let bind_err = exec(
      &mut sess,
      "CREATE INDEX ar71_missing_idx ON ar71_03_t ((no_such_col + 1));",
    )
    .await
    .err()
    .ok_or("missing column expression index must fail")?;
    assert_ne!(
      bind_err.sqlstate, "0A000",
      "binder error must propagate instead of collapsing to 0A000: {}",
      bind_err.message
    );

    // Partitioned parent with an expression index whose binary payload is corrupted
    // must reject ATTACH PARTITION rather than silently retaining parent slots.
    exec(
      &mut sess,
      "CREATE TABLE ar71_03_p (id int PRIMARY KEY, a int) PARTITION BY RANGE (id);",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut sess,
      "CREATE INDEX ar71_03_p_expr ON ar71_03_p ((a + 1));",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut sess,
      "CREATE TABLE ar71_03_c (id int PRIMARY KEY, a int);",
    )
    .await
    .map_err(diag_str)?;

    let parent_meta = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(OrgId::new(org.tenant_id), db.db_id, "ar71_03_p")
        .ok_or("missing parent table")?
        .meta
        .clone()
    };
    let parent_key = obj_key(
      org.tenant_id,
      db.db_id.get(),
      parent_meta.schema_id.get(),
      parent_meta.table_id.get(),
    );
    let raw = engine
      .probe()
      .kv
      .backend()
      .get(&parent_key, None, None)
      .await?
      .ok_or("missing parent catalog row")?;
    let (mut corrupted_meta, ext_li, cat_epoch) = TableMeta::decode_with_ext_epoch(&raw)?;
    for idx in &mut corrupted_meta.index_li {
      if let Some(expr_raw) = &mut idx.expr_raw {
        expr_raw.truncate(4);
      }
    }
    let next_epoch = cat_epoch.saturating_add(1);
    let encoded = corrupted_meta.encode_with_ext(next_epoch, &ext_li)?;
    engine
      .probe()
      .kv
      .put_raw(&parent_key, &encoded, TimeoutBudget::empty())
      .await?;
    engine.apply_invalidation(CatalogInvalidation::Table {
      org_id: org.tenant_id,
      db_id: db.db_id.get(),
      schema_id: corrupted_meta.schema_id.get(),
      table_id: corrupted_meta.table_id.get(),
      new_epoch: next_epoch,
    });

    let attach_err = exec(
      &mut sess,
      "ALTER TABLE ar71_03_p ATTACH PARTITION ar71_03_c FOR VALUES FROM (0) TO (100);",
    )
    .await
    .err()
    .ok_or("corrupt expression slot remap must reject ATTACH PARTITION")?;
    assert!(!attach_err.sqlstate.is_empty());

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ar71_06_alter_table_add_column_multibyte_utf8_prefix_does_not_panic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, _engine, _ids, mut sess) =
      setup_probe("ar71_06_utf8_db").await?;

    exec(&mut sess, "CREATE TABLE ar71_06_t (id int PRIMARY KEY);")
      .await
      .map_err(diag_str)?;

    // Multi-byte UTF-8 text placing byte offset 10 inside a multi-byte character
    // must return a normal error rather than panicking in parse_inline_constraint_name.
    let err1 = exec(
      &mut sess,
      "ALTER TABLE ar71_06_t ADD COLUMN u int 约束边界边界 CHECK (u > 0);",
    )
    .await
    .err()
    .ok_or("invalid UTF-8 constraint prefix must return error without panic")?;
    assert!(!err1.sqlstate.is_empty());

    let err2 = exec(
      &mut sess,
      "ALTER TABLE ar71_06_t ADD COLUMN v int 你好世界你好世界;",
    )
    .await
    .err()
    .ok_or("invalid multibyte inline token must return error without panic")?;
    assert!(!err2.sqlstate.is_empty());

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ar71_05_autocommit_and_tx_non_index_ddl_fence_refresh() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, _engine, _ids, mut sess) =
      setup_probe("ar71_05_dispatch_db").await?;

    // Auto-commit DDL (`fence_txn.is_none()`) skips table-snapshot cloning cleanly.
    exec(&mut sess, "CREATE SCHEMA ar71_05_s;")
      .await
      .map_err(diag_str)?;
    exec(
      &mut sess,
      "CREATE TABLE ar71_05_s.t (id int PRIMARY KEY, v int);",
    )
    .await
    .map_err(diag_str)?;
    exec(&mut sess, "CREATE INDEX ar71_05_v_idx ON ar71_05_s.t (v);")
      .await
      .map_err(diag_str)?;

    // Explicit transaction mixing DML, non-index ALTER TABLE, and follow-up DML
    // preserves schema fence refresh via lightweight index fingerprinting.
    exec(&mut sess, "BEGIN;").await.map_err(diag_str)?;
    exec(&mut sess, "INSERT INTO ar71_05_s.t (id, v) VALUES (1, 10);")
      .await
      .map_err(diag_str)?;
    exec(
      &mut sess,
      "ALTER TABLE ar71_05_s.t ADD COLUMN extra int DEFAULT 7;",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut sess,
      "INSERT INTO ar71_05_s.t (id, v, extra) VALUES (2, 20, 9);",
    )
    .await
    .map_err(diag_str)?;
    exec(&mut sess, "COMMIT;").await.map_err(diag_str)?;

    let rows = exec(
      &mut sess,
      "SELECT id, v, extra FROM ar71_05_s.t ORDER BY id;",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell(&rows, 0, 2), "7");
    assert_eq!(cell(&rows, 1, 2), "9");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
