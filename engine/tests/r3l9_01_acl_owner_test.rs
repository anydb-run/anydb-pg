//! Regression tests for R3L9_01:
//! - Schema owner `ALL TABLES/SEQUENCES IN SCHEMA` batch GRANT/REVOKE must validate
//!   each target object's owner/grant-option instead of bypassing via schema ownership.
//! - Missing schema on `ALL FUNCTIONS IN SCHEMA` returns `3F000`.
//! - Non-owner multi-bit `REVOKE` requires `GRANT OPTION` or grantor status per bit.
//! - Multi-table `GRANT` commits `db_acl_strict` and all target ACLs in one atomic `KvTxn`.

use core::{cell::Cell, future::Future};
use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{MetaKind, meta_object_key};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::{DeadlineMs, EngineId};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

mod support;

type TestResult = Result<(), String>;

#[derive(Clone)]
struct FaultKvStore {
  inner: ScopedMemKvStore,
  armed: Rc<Cell<bool>>,
  fail_on_put_n: Rc<Cell<usize>>,
  put_seq: Rc<Cell<usize>>,
}

impl FaultKvStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      armed: Rc::new(Cell::new(false)),
      fail_on_put_n: Rc::new(Cell::new(0)),
      put_seq: Rc::new(Cell::new(0)),
    }
  }

  fn arm_fail_on_put(&self, nth: usize) {
    self.put_seq.set(0);
    self.fail_on_put_n.set(nth);
    self.armed.set(true);
  }

  fn disarm(&self) {
    self.armed.set(false);
    self.fail_on_put_n.set(0);
  }
}

struct FaultKvTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  armed: Rc<Cell<bool>>,
  fail_on_put_n: Rc<Cell<usize>>,
  put_seq: Rc<Cell<usize>>,
}

impl FaultKvTxn {
  fn check_put_fault(&self) -> KvResult<()> {
    if self.armed.get() {
      let n = self.put_seq.get().saturating_add(1);
      self.put_seq.set(n);
      if n == self.fail_on_put_n.get() {
        return Err(KvErr::Internal(
          "injected ACL batch persistence failure".into(),
        ));
      }
    }
    Ok(())
  }
}

impl KvTxn for FaultKvTxn {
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
    self.check_put_fault()?;
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.check_put_fault()?;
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

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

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
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      armed: Rc::clone(&self.armed),
      fail_on_put_n: Rc::clone(&self.fail_on_put_n),
      put_seq: Rc::clone(&self.put_seq),
    })
  }
}

async fn exec_ok<B: KvStore + Clone + 'static>(
  sess: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{sql} failed: {} ({})", diag.message, diag.sqlstate))
}

async fn exec_err<B: KvStore + Clone + 'static>(
  sess: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  match sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected failure for: {sql}")),
    Err(diag) => Ok(diag.sqlstate.to_owned()),
  }
}

async fn login_role<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  org: &str,
  role: &str,
) -> Result<EmbedSqlSession<B>, String> {
  let auth = PgOrgAuth::new(Rc::clone(engine), Some(org));
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: "main_db",
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  };
  let lookup = auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map_err(|err| format!("login {role}: {err:?}"))?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), lookup.identity))
}

#[test]
fn schema_owner_cannot_bypass_object_owner_or_revoke_partial_bits() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let org = "r3l9_01_priv";
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org_meta, db_meta, role) = engine
      .seed(org, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_meta, db_meta, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_ok(
      &mut admin,
      r#"
      CREATE ROLE s_owner LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE victim LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE grantor_role LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO s_owner, victim, alice, grantor_role;
      CREATE SCHEMA s AUTHORIZATION s_owner;
      GRANT USAGE, CREATE ON SCHEMA s TO victim;
      GRANT USAGE ON SCHEMA s TO alice;
      GRANT USAGE ON SCHEMA public TO alice, grantor_role;
      "#,
    )
    .await?;

    let mut victim = login_role(&engine, org, "victim").await?;
    exec_ok(
      &mut victim,
      r#"
      CREATE TABLE s.secret (id int8 PRIMARY KEY);
      INSERT INTO s.secret VALUES (42);
      CREATE VIEW s.v AS SELECT id FROM s.secret;
      CREATE SEQUENCE s.seq;
      GRANT SELECT ON s.secret TO alice;
      "#,
    )
    .await?;

    let mut s_owner = login_role(&engine, org, "s_owner").await?;
    // 1. Schema owner must NOT bypass per-object owner checks on ALL TABLES/SEQUENCES IN SCHEMA.
    assert_eq!(
      exec_err(
        &mut s_owner,
        "GRANT ALL ON ALL TABLES IN SCHEMA s TO s_owner"
      )
      .await?,
      "42501"
    );
    assert_eq!(
      exec_err(
        &mut s_owner,
        "GRANT ALL ON ALL SEQUENCES IN SCHEMA s TO s_owner"
      )
      .await?,
      "42501"
    );
    assert_eq!(
      exec_err(
        &mut s_owner,
        "REVOKE ALL ON ALL TABLES IN SCHEMA s FROM victim"
      )
      .await?,
      "42501"
    );
    assert_eq!(
      exec_err(
        &mut s_owner,
        "REVOKE ALL ON ALL TABLES IN SCHEMA s FROM alice"
      )
      .await?,
      "42501"
    );

    // Schema owner still has zero privileges on victim's objects; victim & alice retain theirs.
    assert_eq!(
      exec_err(&mut s_owner, "SELECT id FROM s.secret").await?,
      "42501"
    );
    assert_eq!(exec_err(&mut s_owner, "SELECT id FROM s.v").await?, "42501");
    assert_eq!(
      exec_err(&mut s_owner, "SELECT nextval('s.seq')").await?,
      "42501"
    );
    exec_ok(&mut victim, "SELECT id FROM s.secret").await?;
    exec_ok(&mut victim, "SELECT id FROM s.v").await?;
    exec_ok(&mut victim, "SELECT nextval('s.seq')").await?;
    let mut alice = login_role(&engine, org, "alice").await?;
    exec_ok(&mut alice, "SELECT id FROM s.secret").await?;

    // 2. Missing schema on ALL FUNCTIONS IN SCHEMA must return 3F000 instead of silent GRANT.
    assert_eq!(
      exec_err(
        &mut admin,
        "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA no_such_schema TO alice"
      )
      .await?,
      "3F000"
    );
    assert_eq!(
      exec_err(
        &mut admin,
        "REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA no_such_schema FROM alice"
      )
      .await?,
      "3F000"
    );

    // 3. Partial GRANT OPTION holder must not revoke unheld privilege bits in a multi-bit REVOKE.
    exec_ok(
      &mut admin,
      r#"
      CREATE TABLE public.t_mask (id int8 PRIMARY KEY);
      INSERT INTO public.t_mask VALUES (1), (2);
      GRANT SELECT ON public.t_mask TO grantor_role WITH GRANT OPTION;
      GRANT SELECT, DELETE ON public.t_mask TO alice;
      "#,
    )
    .await?;
    let mut grantor = login_role(&engine, org, "grantor_role").await?;
    assert_eq!(
      exec_err(
        &mut grantor,
        "REVOKE SELECT, DELETE ON public.t_mask FROM alice"
      )
      .await?,
      "42501"
    );
    exec_ok(&mut alice, "SELECT id FROM public.t_mask").await?;
    exec_ok(&mut alice, "DELETE FROM public.t_mask WHERE id = 1").await?;
    Ok(())
  })
}

#[test]
fn multi_table_grant_failure_rolls_back_first_table_and_strict_marker() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let org = "r3l9_01_atomic";
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg).map_err(|e| e.to_string())?;
    let fault_kv = FaultKvStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(
      EngineCtx::from_backend_with_keyspace(fault_kv.clone(), keyspace.clone(), &cfg)
        .map_err(|e| e.to_string())?,
    );
    let (org_meta, db_meta, role) = engine
      .seed(org, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let org_id = OrgId::new(org_meta.tenant_id);
    let db_id = db_meta.db_id;

    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_meta, db_meta, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_ok(
      &mut admin,
      r#"
      CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO alice;
      GRANT USAGE ON SCHEMA public TO alice;
      CREATE TABLE public.t1 (id int8 PRIMARY KEY);
      CREATE TABLE public.t2 (id int8 PRIMARY KEY);
      "#,
    )
    .await?;

    // Reset db_acl_strict in KV so the failed multi-table GRANT must also roll back strict_marker.
    let strict_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org_id.get(),
      db_id.get(),
      0,
      u64::MAX,
    );
    let fence = fault_kv
      .shard_fence(&strict_key)
      .map_err(|e| e.to_string())?;
    let mut del_txn = fault_kv.begin(None).await.map_err(|e| e.to_string())?;
    del_txn
      .delete(strict_key.clone())
      .map_err(|e| e.to_string())?;
    del_txn
      .commit(&[fence], None)
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      fault_kv
        .get(&strict_key, None, None)
        .await
        .map_err(|e| e.to_string())?
        .is_none()
    );

    let reloaded = Rc::new(
      EngineCtx::from_backend_with_keyspace(fault_kv.clone(), keyspace, &cfg)
        .map_err(|e| e.to_string())?,
    );
    let mut admin2 = login_role(&reloaded, org, "admin").await?;
    let mut alice2 = login_role(&reloaded, org, "alice").await?;
    exec_ok(&mut alice2, "SELECT id FROM public.t1").await?;

    // Inject failure on the 3rd put (1 = db_acl_strict, 2 = public.t1, 3 = public.t2).
    fault_kv.arm_fail_on_put(3);
    let grant_err = exec_err(&mut admin2, "GRANT SELECT ON public.t1, public.t2 TO alice").await?;
    assert_eq!(grant_err, "XX000");
    fault_kv.disarm();

    // Neither db_acl_strict nor public.t1 ACL persisted or stayed cached in memory.
    assert!(
      fault_kv
        .get(&strict_key, None, None)
        .await
        .map_err(|e| e.to_string())?
        .is_none(),
      "db_acl_strict must remain absent after rolled-back multi-table GRANT"
    );
    exec_ok(&mut alice2, "SELECT id FROM public.t1").await?;

    // Now grant on public.t2 alone to enable strict mode; public.t1 must still reject alice with 42501.
    exec_ok(&mut admin2, "GRANT SELECT ON public.t2 TO alice").await?;
    exec_ok(&mut alice2, "SELECT id FROM public.t2").await?;
    assert_eq!(
      exec_err(&mut alice2, "SELECT id FROM public.t1").await?,
      "42501"
    );
    Ok(())
  })
}

#[test]
fn inherited_grantor_revoke_duplicate_target_dedup_and_strict_routine_commit() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let org = "ar71_04_inherit_revoke";
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org_meta, db_meta, role) = engine
      .seed(org, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_meta, db_meta, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_ok(
      &mut admin,
      r#"
      CREATE ROLE parent_g LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE child_g LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT;
      CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE carol LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT parent_g TO child_g;
      GRANT CONNECT, CREATE ON DATABASE main_db TO parent_g WITH GRANT OPTION;
      GRANT CONNECT ON DATABASE main_db TO child_g, bob, carol;
      GRANT USAGE ON SCHEMA public TO parent_g, child_g, bob, carol;
      CREATE TABLE public.t_inherit (id int8 PRIMARY KEY);
      INSERT INTO public.t_inherit VALUES (7);
      GRANT SELECT ON public.t_inherit TO parent_g WITH GRANT OPTION;
      CREATE FUNCTION public.fn_strict() RETURNS int8 LANGUAGE sql AS 'SELECT 7';
      "#,
    )
    .await?;

    let mut parent_g = login_role(&engine, org, "parent_g").await?;
    exec_ok(&mut parent_g, "GRANT SELECT ON public.t_inherit TO bob").await?;
    exec_ok(&mut parent_g, "GRANT CREATE ON DATABASE main_db TO bob").await?;

    let mut bob = login_role(&engine, org, "bob").await?;
    exec_ok(&mut bob, "SELECT id FROM public.t_inherit").await?;
    exec_ok(&mut bob, "CREATE SCHEMA bob_ok").await?;

    // Inherited member child_g revokes grants previously issued by parent_g.
    let mut child_g = login_role(&engine, org, "child_g").await?;
    exec_ok(&mut child_g, "REVOKE SELECT ON public.t_inherit FROM bob").await?;
    exec_ok(&mut child_g, "REVOKE CREATE ON DATABASE main_db FROM bob").await?;
    assert_eq!(
      exec_err(&mut bob, "SELECT id FROM public.t_inherit").await?,
      "42501"
    );
    assert_eq!(
      exec_err(&mut bob, "CREATE SCHEMA bob_denied").await?,
      "42501"
    );

    // Duplicate target entries inside one GRANT batch collapse cleanly via O(N) dedup.
    exec_ok(
      &mut admin,
      "GRANT SELECT ON public.t_inherit, public.t_inherit TO carol",
    )
    .await?;
    let mut carol = login_role(&engine, org, "carol").await?;
    exec_ok(&mut carol, "SELECT id FROM public.t_inherit").await?;

    // Strict-mode single routine GRANT/REVOKE routes through unified commit_acl_batch.
    exec_ok(
      &mut admin,
      "REVOKE EXECUTE ON FUNCTION public.fn_strict() FROM PUBLIC",
    )
    .await?;
    assert_eq!(
      exec_err(&mut carol, "SELECT public.fn_strict()").await?,
      "42501"
    );
    exec_ok(
      &mut admin,
      "GRANT EXECUTE ON FUNCTION public.fn_strict() TO carol",
    )
    .await?;
    exec_ok(&mut carol, "SELECT public.fn_strict()").await?;
    Ok(())
  })
}
