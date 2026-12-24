//! Single-key CAS semantics of concurrent table ACL writes.
//!
//! The catalog helper is exercised directly to prove a stale read cannot lose
//! an increment, and through two concurrent sessions to prove a merged table
//! ACL record keeps every grantee.

use core::{cell::Cell, future::Future};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::Catalog;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, Error, PgOrgAuth};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::{MockRuntime, join};
use hlc_clock::HlcTs;

use super::login;
use crate::{
  pl_sql::{exec_all, exec_err},
  support::{SimEngine as _, mock_engine},
};

#[derive(Clone)]
struct ConflictOnceStore {
  inner: ScopedMemKvStore,
  fail_commit: Rc<Cell<bool>>,
}

struct ConflictOnceTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  fail_commit: Rc<Cell<bool>>,
}

impl KvTxn for ConflictOnceTxn {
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

  fn scan(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.inner.scan(range, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, out, deadline)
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

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.fail_commit.replace(false) {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    self.inner.commit(fence_li, deadline).await
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for ConflictOnceStore {
  type Txn = ConflictOnceTxn;

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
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

  fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.inner.scan(range, read_ts, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, read_ts, out, deadline)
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
    Ok(ConflictOnceTxn {
      inner: self.inner.begin(deadline).await?,
      fail_commit: Rc::clone(&self.fail_commit),
    })
  }
}

type TestResult = Result<(), String>;

const ORG: &str = "rev07f3e3_acl_cas";

/// Increments one big-endian counter through the atomic CAS helper.
async fn bump(catalog: &Catalog<impl KvStore>, key: &[u8]) -> Result<(), Error> {
  catalog
    .update_raw_with_retry(key, TimeoutBudget::empty(), |current| {
      let value = current.map_or(0_u64, |raw| {
        let mut buf = [0_u8; 8];
        let len = raw.len().min(buf.len());
        buf[..len].copy_from_slice(&raw[..len]);
        u64::from_be_bytes(buf)
      });
      Ok(Some(value.saturating_add(1).to_be_bytes().to_vec()))
    })
    .await
}

#[test]
fn update_raw_with_retry_absorbs_conflicts_without_losing_writes() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?;
    let cat_a = Catalog::new(engine.backend.clone()).map_err(|e| e.to_string())?;
    let cat_b = Catalog::new(engine.backend.clone()).map_err(|e| e.to_string())?;
    let key = b"acl/cas/counter";
    let worker_a = async {
      for _ in 0..4 {
        bump(&cat_a, key).await.map_err(|e| e.to_string())?;
      }
      Ok::<(), String>(())
    };
    let worker_b = async {
      for _ in 0..4 {
        bump(&cat_b, key).await.map_err(|e| e.to_string())?;
      }
      Ok::<(), String>(())
    };
    let (a, b) = join(worker_a, worker_b).await;
    a?;
    b?;
    let raw = cat_a
      .get_raw(key, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .ok_or("counter missing")?;
    let value = u64::from_be_bytes(raw.as_slice().try_into().map_err(|_| "bad counter")?);
    assert_eq!(value, 8, "every concurrent increment must survive");
    Ok(())
  })
}

#[test]
fn update_raw_with_retry_replays_a_transient_conflict() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?;
    let store = ConflictOnceStore {
      inner: engine.backend.clone(),
      fail_commit: Rc::new(Cell::new(true)),
    };
    let cat = Catalog::new(store).map_err(|e| e.to_string())?;
    let key = b"acl/cas/retry";
    bump(&cat, key).await.map_err(|e| e.to_string())?;
    let raw = cat
      .get_raw(key, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .ok_or("counter missing")?;
    let value = u64::from_be_bytes(raw.as_slice().try_into().map_err(|_| "bad counter")?);
    assert_eq!(value, 1, "a retried update must apply exactly once");
    Ok(())
  })
}

#[test]
fn concurrent_grants_keep_every_grantee_in_one_table_record() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine
      .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(ORG));
    let admin_id = login(&auth, ORG, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE grant_a LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE grant_b LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO grant_a, grant_b;
      GRANT USAGE ON SCHEMA public TO grant_a, grant_b;
      CREATE TABLE cas_t (id int8 PRIMARY KEY);
      "#,
    )
    .await?;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    let (a, b) = join(
      exec_all(&mut sess_a, "GRANT SELECT ON cas_t TO grant_a"),
      exec_all(&mut sess_b, "GRANT INSERT ON cas_t TO grant_b"),
    )
    .await;
    a?;
    b?;

    // A cold reload rebuilds both grants from the single merged record.
    engine.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    engine
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    // `GRANT` enabled strict ACL enforcement, so each grantee keeps exactly
    // the privilege its own statement persisted.
    let grant_a_id = login(&auth, ORG, "grant_a", "main_db").await?;
    let mut grant_a = EmbedSqlSession::new(Rc::clone(&engine), grant_a_id);
    exec_all(&mut grant_a, "SELECT * FROM cas_t").await?;
    assert_eq!(
      exec_err(&mut grant_a, "INSERT INTO cas_t VALUES (1)").await?,
      "42501"
    );
    let grant_b_id = login(&auth, ORG, "grant_b", "main_db").await?;
    let mut grant_b = EmbedSqlSession::new(Rc::clone(&engine), grant_b_id);
    exec_all(&mut grant_b, "INSERT INTO cas_t VALUES (1)").await?;
    assert_eq!(
      exec_err(&mut grant_b, "SELECT * FROM cas_t").await?,
      "42501"
    );
    Ok(())
  })
}

/// Builds a sibling core that shares the cluster but keeps its own ACL cache.
fn sibling_core(
  base: &EngineCtx<ScopedMemKvStore>,
  cfg: &AnyDbConfig,
) -> Result<Rc<EngineCtx<ScopedMemKvStore>>, String> {
  base
    .clone_core(cfg)
    .map(Rc::new)
    .map_err(|err| err.to_string())
}

/// Reloads one database so the next statement reads the committed ACL record.
async fn reload(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
) -> TestResult {
  engine.mark_db_stale(org_id, db_id, 0, None);
  engine
    .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
    .await
    .map_err(|err| err.to_string())?;
  Ok(())
}

#[test]
fn concurrent_same_role_grants_compose_both_privileges() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine_a = Rc::new(mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine_a
      .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth_a = PgOrgAuth::new(Rc::clone(&engine_a), Some(ORG));
    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&engine_a),
      login(&auth_a, ORG, "admin", "main_db").await?,
    );
    exec_all(
      &mut admin_a,
      r#"
      CREATE ROLE shared_r LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO shared_r;
      GRANT USAGE ON SCHEMA public TO shared_r;
      CREATE TABLE share_t (id int8 PRIMARY KEY);
      "#,
    )
    .await?;
    let engine_b = sibling_core(&engine_a, &cfg)?;
    let auth_b = PgOrgAuth::new(Rc::clone(&engine_b), Some(ORG));
    let mut admin_b = EmbedSqlSession::new(
      Rc::clone(&engine_b),
      login(&auth_b, ORG, "admin", "main_db").await?,
    );
    // Every core keeps its own ACL cache, so the second statement plans from a
    // bitmap that misses the first one. The persisted delta must compose with
    // the committed record instead of replacing it.
    let (left, right) = join(
      exec_all(&mut admin_a, "GRANT SELECT ON share_t TO shared_r"),
      exec_all(&mut admin_b, "GRANT INSERT ON share_t TO shared_r"),
    )
    .await;
    left?;
    right?;

    reload(engine_a.as_ref(), OrgId::new(org.tenant_id), db.db_id).await?;
    let shared_id = login(&auth_a, ORG, "shared_r", "main_db").await?;
    let mut shared = EmbedSqlSession::new(Rc::clone(&engine_a), shared_id);
    exec_all(&mut shared, "SELECT * FROM share_t").await?;
    exec_all(&mut shared, "INSERT INTO share_t VALUES (1)").await?;
    Ok(())
  })
}

#[test]
fn concurrent_grant_and_revoke_keep_the_surviving_bits() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine_a = Rc::new(mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine_a
      .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth_a = PgOrgAuth::new(Rc::clone(&engine_a), Some(ORG));
    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&engine_a),
      login(&auth_a, ORG, "admin", "main_db").await?,
    );
    exec_all(
      &mut admin_a,
      r#"
      CREATE ROLE rw_r LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO rw_r;
      GRANT USAGE ON SCHEMA public TO rw_r;
      CREATE TABLE rw_t (id int8);
      GRANT SELECT ON rw_t TO rw_r;
      "#,
    )
    .await?;
    let engine_b = sibling_core(&engine_a, &cfg)?;
    let auth_b = PgOrgAuth::new(Rc::clone(&engine_b), Some(ORG));
    let mut admin_b = EmbedSqlSession::new(
      Rc::clone(&engine_b),
      login(&auth_b, ORG, "admin", "main_db").await?,
    );
    let (left, right) = join(
      exec_all(&mut admin_a, "GRANT INSERT ON rw_t TO rw_r"),
      exec_all(&mut admin_b, "REVOKE SELECT ON rw_t FROM rw_r"),
    )
    .await;
    left?;
    right?;

    reload(engine_a.as_ref(), OrgId::new(org.tenant_id), db.db_id).await?;
    let rw_id = login(&auth_a, ORG, "rw_r", "main_db").await?;
    let mut rw = EmbedSqlSession::new(Rc::clone(&engine_a), rw_id);
    exec_all(&mut rw, "INSERT INTO rw_t VALUES (1)").await?;
    assert_eq!(
      exec_err(&mut rw, "SELECT * FROM rw_t").await?,
      "42501",
      "the revoked bit must stay revoked while the concurrent grant survives"
    );
    Ok(())
  })
}
