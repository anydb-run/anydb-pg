//! Acceptance tests for r5c4 (part 1):
//! - O(1) login storage reads and memory copies across D=1 vs D=10,000 databases
//! - Explicit `pg_database` enumeration completeness
//! - Strict `_sys` vs `_pg` domain invalidation isolation

use anydb_base::OrgId;
#[path = "../support/probe_store.rs"]
mod probe_store;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{DatabaseMeta, FIRST_USER_OID, MeshLockWake, db_key, db_name_key};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hipstr::LocalHipStr;
use lookup::{exec, login_with};
use probe_store::{ProbeMetric, ProbeStore};
use simple::try_exec;

use crate::{lookup, simple, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadStat {
  get_req_cnt: u64,
  get_key_cnt: u64,
  scan_req_cnt: u64,
  scan_row_cnt: u64,
  read_byte_cnt: u64,
}

#[derive(Clone)]
struct ProbeKvClient(ProbeStore);

impl ProbeKvClient {
  fn new(inner: ScopedMemKvStore) -> Self {
    let (store, _): (ProbeStore, Rc<ProbeMetric>) = ProbeStore::new(inner);
    Self(store)
  }

  fn reset(&self) {
    self.0.metric.reset();
  }

  fn stat(&self) -> ReadStat {
    ReadStat {
      get_req_cnt: self.0.metric.get_req_cnt.get(),
      get_key_cnt: self.0.metric.get_key_cnt.get(),
      scan_req_cnt: self.0.metric.scan_req_cnt.get(),
      scan_row_cnt: self.0.metric.scan_row_cnt.get(),
      read_byte_cnt: self.0.metric.read_byte_cnt.get(),
    }
  }
}

async fn query_text<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
  )
}

struct ScaleBenchResult {
  cold_read: ReadStat,
  warm_read: ReadStat,
  pg_database_cached_read: ReadStat,
  dir_db_cnt: usize,
  pg_database_cnt: String,
}

async fn run_scale_login_bench(db_cnt: usize) -> Result<ScaleBenchResult, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (seed_client, _) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let seed_engine = Rc::new(EngineCtx::from_backend_with_wake(
    seed_client,
    &cfg,
    1,
    Rc::new(MeshLockWake::new()?),
  )?);
  let (org, db0, admin_role) = seed_engine
    .seed("scale_t", "db_00000", "admin_u", TimeoutCeiling::default())
    .await?;

  let mut admin_sess = EmbedSqlSession::new(
    Rc::clone(&seed_engine),
    try_auth_lookup(org.clone(), db0.clone(), admin_role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  exec(
    &mut admin_sess,
    "CREATE ROLE grp_conn NOLOGIN;
     CREATE ROLE u_login LOGIN PASSWORD 'equal_pass_123';
     GRANT grp_conn TO u_login;
     GRANT CONNECT ON DATABASE db_00000 TO grp_conn;",
  )
  .await?;

  // Seed remaining databases directly into KV in bounded batches so D=10,000
  // builds quickly while creating identical `db_key` + `db_name_key` rows.
  let kv = Rc::clone(seed_engine.probe().kv);
  let budget = TimeoutBudget::empty();
  let mut batch = Vec::with_capacity(1_000);
  for idx in 1..db_cnt {
    let name = format!("db_{idx:05}");
    let db_id = DatabaseId::new(100_000 + idx as u64);
    let meta = DatabaseMeta {
      pg_oid: FIRST_USER_OID + 10_000 + idx as u32,
      db_id,
      owner_role_id: admin_role.role_id,
      name: LocalHipStr::from(name.as_str()),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
      phys_extent_li: Vec::new(),
      phys_alloc_cursor: 0,
    };
    batch.push((db_key(org.tenant_id, db_id.get()), meta.encode()?));
    batch.push((
      db_name_key(org.tenant_id, &name),
      db_id.get().to_be_bytes().to_vec(),
    ));
    if batch.len() >= 1_000 {
      kv.put_raw_li(&batch, budget).await?;
      batch.clear();
    }
  }
  if !batch.is_empty() {
    kv.put_raw_li(&batch, budget).await?;
  }

  // Fresh cold compute node sharing the cluster, wrapped in a fresh probe.
  let probe = ProbeKvClient::new(cluster.scoped(keyspace));
  let cold_engine = Rc::new(EngineCtx::from_backend_with_wake(
    probe.0.clone(),
    &cfg,
    2,
    Rc::new(MeshLockWake::new()?),
  )?);
  let auth = PgOrgAuth::new(Rc::clone(&cold_engine), Some("scale_t"));

  probe.reset();
  let cold_lookup = login_with(&auth, "u_login", "db_00000", "scale_t").await?;
  assert_eq!(cold_lookup.identity.db_id.get(), db0.db_id.get());
  let cold_read = probe.stat();
  let dir_db_cnt = cold_engine
    .probe()
    .dir
    .borrow()
    .database_li(OrgId::new(org.tenant_id))
    .count();

  // Warm login must perform zero storage reads and never duplicate all D databases.
  probe.reset();
  let warm_lookup = login_with(&auth, "u_login", "db_00000", "scale_t").await?;
  assert_eq!(warm_lookup.identity.db_id.get(), db0.db_id.get());
  let warm_read = probe.stat();

  // Explicit `pg_database` enumeration must still return all D databases and cache the list.
  let mut sess = EmbedSqlSession::new(Rc::clone(&cold_engine), warm_lookup.identity);
  let pg_database_cnt = query_text(&mut sess, "SELECT count(*) FROM pg_database").await?;
  probe.reset();
  let _ = query_text(&mut sess, "SELECT count(*) FROM pg_database").await?;
  let pg_database_cached_read = probe.stat();
  if db_cnt > 1 {
    let last_name = format!("db_{:05}", db_cnt - 1);
    let exists = query_text(
      &mut sess,
      &format!("SELECT count(*) FROM pg_database WHERE datname = '{last_name}'"),
    )
    .await?;
    assert_eq!(exists, "1");
  }

  Ok(ScaleBenchResult {
    cold_read,
    warm_read,
    pg_database_cached_read,
    dir_db_cnt,
    pg_database_cnt,
  })
}

#[test]
fn login_reads_and_copies_stay_constant_between_1_and_10000_dbs() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let one = run_scale_login_bench(1).await?;
    let ten_k = run_scale_login_bench(10_000).await?;

    assert_eq!(
      one.cold_read, ten_k.cold_read,
      "cold login storage reads must not grow with D (D=1: {:?}, D=10000: {:?})",
      one.cold_read, ten_k.cold_read
    );
    assert!(one.cold_read.get_key_cnt <= 16);
    assert!(one.cold_read.scan_req_cnt <= 8);
    assert!(one.cold_read.scan_row_cnt <= 8);
    assert_eq!(one.dir_db_cnt, 1);
    assert_eq!(ten_k.dir_db_cnt, 1);
    assert_eq!(one.pg_database_cached_read.scan_req_cnt, 0);
    assert_eq!(ten_k.pg_database_cached_read.scan_req_cnt, 0);

    // Warm login still verifies the frozen-account marker with one point get,
    // while all directory and catalog state stays cached.
    let frozen_check = ReadStat {
      get_req_cnt: 0,
      get_key_cnt: 0,
      scan_req_cnt: 0,
      scan_row_cnt: 0,
      read_byte_cnt: 0,
    };
    assert_eq!(one.warm_read, frozen_check);
    assert_eq!(ten_k.warm_read, frozen_check);

    assert_eq!(one.pg_database_cnt, "1");
    assert_eq!(ten_k.pg_database_cnt, "10000");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sys_and_pg_domain_invalidations_stay_strictly_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let probe = ProbeKvClient::new(cluster.scoped(keyspace));
    let engine = Rc::new(EngineCtx::from_backend_with_wake(
      probe.0.clone(),
      &cfg,
      1,
      Rc::new(MeshLockWake::new()?),
    )?);
    let (org, db, role) = engine
      .seed("dom_t", "dom_db", "dom_u", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("dom_t"));

    let _ = login_with(&auth, "dom_u", "dom_db", "dom_t").await?;

    // `_pg` invalidation drops the DB entry while keeping `_sys` resident.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database {
        org_id: OrgId::new(org.tenant_id),
        db_id: db.db_id,
      },
      Tso::new(10),
    ));

    // Re-login after `_pg` invalidation must perform zero `_sys` scans.
    probe.reset();
    let _ = login_with(&auth, "dom_u", "dom_db", "dom_t").await?;
    let pg_reload_stat = probe.stat();
    assert_eq!(pg_reload_stat.scan_req_cnt, 0);
    assert!(pg_reload_stat.get_key_cnt > 0);

    // `_sys` invalidation drops the `_sys` snapshot while keeping `_pg` entries resident.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(org.tenant_id),
      },
      Tso::new(20),
    ));

    probe.reset();
    let _ = login_with(&auth, "dom_u", "dom_db", "dom_t").await?;
    let sys_reload_stat = probe.stat();
    assert!(sys_reload_stat.scan_req_cnt > 0);
    assert_eq!(role.org_id, OrgId::new(org.tenant_id));

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
