//! Regression tests for `AR72_04`: transient storage failures observed by
//! `rename_database_budget` and by the `pg_role_exists` login probe must keep
//! their structured error class instead of being flattened into a configuration
//! or runtime string.

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, Error as RuntimeError, auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceCodec};
use anydb_tenant::Error as TenantError;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

#[path = "support/probe_store.rs"]
mod probe_store;

use probe_store::{ProbeFault, ProbeStore, ProbeTxn};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Resolves the configured keyspace, registering it on the simulator cluster.
fn resolve_keyspace(cluster: &MockKvCluster, cfg: &AnyDbConfig) -> Result<KeyspaceCodec, String> {
  match cluster.codec(&cfg.keyspace) {
    Ok(codec) => Ok(codec),
    Err(_) => cluster
      .register_keyspace(&cfg.keyspace)
      .map_err(|err| err.to_string()),
  }
}

async fn exec_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|err| err.message.to_string())?;
  Ok(())
}

/// Shared fault toggles of one [`FaultStore`].
#[derive(Clone, Default)]
struct FaultPolicy {
  fail_begin: Rc<RefCell<Option<&'static str>>>,
  fail_get_key: Rc<RefCell<Option<Vec<u8>>>>,
  begin_fault_cnt: Rc<Cell<u32>>,
  get_fault_cnt: Rc<Cell<u32>>,
}

impl FaultPolicy {
  /// Makes every following `begin` fail with the supplied transient message.
  fn arm_begin(&self, message: &'static str) {
    *self.fail_begin.borrow_mut() = Some(message);
  }

  /// Makes the read of exactly `key` fail with a transient storage error.
  fn arm_get_key(&self, key: Vec<u8>) {
    *self.fail_get_key.borrow_mut() = Some(key);
  }

  /// Removes every armed fault.
  fn clear(&self) {
    *self.fail_begin.borrow_mut() = None;
    *self.fail_get_key.borrow_mut() = None;
  }

  fn get_err(&self, key: &[u8]) -> Option<KvErr> {
    let hit = self
      .fail_get_key
      .borrow()
      .as_deref()
      .is_some_and(|armed| armed == key);
    hit.then(|| {
      self
        .get_fault_cnt
        .set(self.get_fault_cnt.get().saturating_add(1));
      KvErr::Unavailable("ar72_transient_read".into())
    })
  }

  fn begin_err(&self) -> Option<KvErr> {
    let message = *self.fail_begin.borrow();
    message.map(|message| {
      self
        .begin_fault_cnt
        .set(self.begin_fault_cnt.get().saturating_add(1));
      KvErr::Unavailable(message.into())
    })
  }
}

/// [`ProbeStore`] wrapper that injects transient failures on request.
#[derive(Clone)]
struct FaultStore {
  inner: ProbeStore,
  policy: FaultPolicy,
}

impl FaultStore {
  fn new(inner: ProbeStore) -> Self {
    Self {
      inner,
      policy: FaultPolicy::default(),
    }
  }
}

impl KvStore for FaultStore {
  type Txn = FaultTxn;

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
    if let Some(err) = self.policy.get_err(key) {
      return Err(err);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if let Some(err) = self.policy.get_err(key) {
      return Err(err);
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if let Some(err) = key_li.iter().find_map(|key| self.policy.get_err(key)) {
      return Err(err);
    }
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

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<FaultTxn> {
    if let Some(err) = self.policy.begin_err() {
      return Err(err);
    }
    Ok(FaultTxn {
      inner: self.inner.begin(deadline).await?,
      policy: self.policy.clone(),
    })
  }
}

/// Transaction handle of [`FaultStore`], delegating to [`ProbeTxn`].
struct FaultTxn {
  inner: ProbeTxn,
  policy: FaultPolicy,
}

impl KvTxn for FaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if let Some(err) = self.policy.get_err(key) {
      return Err(err);
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if let Some(err) = key_li.iter().find_map(|key| self.policy.get_err(key)) {
      return Err(err);
    }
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

#[test]
fn rename_database_budget_keeps_tenant_plane_error() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      keyspace: String::from("ar72_pg"),
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let sys_codec = cluster
      .register_keyspace("ar72")
      .map_err(|err| err.to_string())?;
    let pg_codec = resolve_keyspace(&cluster, &cfg)?;
    let (pg_client, _pg_metric) = ProbeStore::new(cluster.scoped(pg_codec.clone()));
    let (sys_client, sys_metric) = ProbeStore::new(cluster.scoped(sys_codec.clone()));
    let engine = Rc::new(EngineCtx::from_backends_with_keyspace(
      pg_client, pg_codec, sys_client, sys_codec, &cfg,
    )?);
    let (org, db, _role) = engine
      .seed(
        "ar72_tenant_org",
        "ar72_tenant_db",
        "ar72_tenant_owner",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    // The tenant control plane stores its rows in the sys keyspace, so the very
    // first read of `rename_database_budget` is the tenant row lookup.
    sys_metric.push_fault(ProbeFault::GetErr(KvErr::Unavailable(
      "ar72_tenant_read".into(),
    )));
    let err = engine
      .rename_database_budget(org_id, db.db_id, "ar72_renamed", TimeoutBudget::empty())
      .await
      .expect_err("rename_database_budget must surface the tenant read failure");
    match err {
      RuntimeError::Tenant(inner) => match *inner {
        TenantError::Kv(KvErr::Unavailable(msg)) => {
          assert!(
            msg.contains("ar72_tenant_read"),
            "unexpected tenant error message: {msg}"
          );
        }
        other => return Err(format!("unexpected tenant error variant: {other}").into()),
      },
      other => {
        return Err(format!("rename_database_budget flattened the tenant error: {other}").into());
      }
    }
    Ok(())
  })
}

#[test]
fn pg_role_exists_keeps_transient_storage_error() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = resolve_keyspace(&cluster, &cfg)?;
    let (probe, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let store = FaultStore::new(probe);
    let policy = store.policy.clone();
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org, db, admin) = engine
      .seed(
        "ar72_role_org",
        "ar72_role_db",
        "ar72_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let identity = try_auth_lookup(org, db, admin)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    {
      let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());
      exec_sql(&mut sess, "CREATE ROLE ar72_ghost NOLOGIN").await?;
      exec_sql(&mut sess, "ALTER ROLE ar72_admin SET role = ar72_ghost").await?;
      exec_sql(&mut sess, "DROP ROLE ar72_ghost").await?;
    }

    // Baseline: the configured startup role no longer resolves, so login
    // admission probes `_sys` for it and reports the missing role.
    let baseline = engine
      .validate_session_access(&identity, false, TimeoutBudget::empty())
      .await
      .expect_err("a dropped startup role must be rejected");
    assert_eq!(
      baseline.sqlstate, "42704",
      "unexpected baseline diagnostic: {}",
      baseline.message
    );
    assert!(
      baseline.message.contains("ALTER ROLE"),
      "unexpected baseline message: {}",
      baseline.message
    );
    // The last recorded point read of the baseline run is the `pg_role_exists`
    // probe of the dropped principal row.
    let probe_key = metric
      .get_key_li
      .borrow()
      .last()
      .cloned()
      .ok_or("the baseline admission must read the principal row")?;

    // 1. A transient read failure inside `pg_role_exists` must stay a storage
    //    failure instead of becoming a `configuration` error.
    policy.arm_get_key(probe_key);
    let read_diag = engine
      .validate_session_access(&identity, false, TimeoutBudget::empty())
      .await
      .expect_err("a transient probe read failure must fail admission");
    policy.clear();
    assert!(
      policy.get_fault_cnt.get() >= 1,
      "the injected probe read fault was never consumed"
    );
    assert!(
      read_diag.message.contains("ar72_transient_read"),
      "unexpected probe read diagnostic: {}",
      read_diag.message
    );
    assert!(
      !read_diag.message.contains("configuration:"),
      "the transient read failure was flattened into a configuration error: {}",
      read_diag.message
    );

    // 2. A transient failure while opening the probe transaction must keep the
    //    very same transient classification.
    policy.arm_begin("ar72_begin_fault");
    let begin_diag = engine
      .validate_session_access(&identity, false, TimeoutBudget::empty())
      .await
      .expect_err("a transient probe begin failure must fail admission");
    policy.clear();
    assert!(
      policy.begin_fault_cnt.get() >= 1,
      "the injected probe begin fault was never consumed"
    );
    assert!(
      begin_diag.message.contains("ar72_begin_fault"),
      "unexpected probe begin diagnostic: {}",
      begin_diag.message
    );
    assert!(
      !begin_diag.message.contains("configuration:"),
      "the transient begin failure was flattened into a configuration error: {}",
      begin_diag.message
    );
    Ok(())
  })
}
