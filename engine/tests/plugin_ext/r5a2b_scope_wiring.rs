//! r5a2b: host-side plugin scope generation wiring, drop/evict cleanup and zero crosstalk.

#[cfg(feature = "pg_abi")]
use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, write},
  path::{Path, PathBuf},
  process::id as process_id,
  time::{SystemTime, UNIX_EPOCH},
};
use std::{error, rc::Rc};

use anydb_base::{DatabaseId as AnydbBaseDatabaseId, OrgId, TimeoutCeiling};
#[cfg(feature = "pg_abi")]
use anydb_base::{DatabaseId, Tso};
#[cfg(feature = "pg_abi")]
use anydb_cdc::InvalidationKey;
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::{PgAbiHost, fn_oid_cnt, guc_scope_cnt};
#[cfg(feature = "pg_abi")]
use anydb_pg_engine::RuntimeInvalidation;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgOrgAuth, QueryOutcome, auth::try_auth_lookup,
};
#[cfg(feature = "pg_abi")]
use anydb_plugin::builtin_plugin_set;
use anydb_plugin::uuid_v1_scope_cnt;
use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, TenantId};
use auth::login;
use hio::MockRuntime;
use simple::exec;

use crate::{auth, simple, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[cfg(feature = "pg_abi")]
struct TempExtDir {
  path: PathBuf,
}

#[cfg(feature = "pg_abi")]
impl TempExtDir {
  fn create() -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = temp_dir().join(format!("anydb_r5a2b_fixture_{}_{}", process_id(), nanos));
    create_dir_all(&path).expect("create temp extension dir");
    Self { path }
  }
}

#[cfg(feature = "pg_abi")]
impl Drop for TempExtDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.path);
  }
}

#[test]
fn interleaved_same_name_db_uuid_ossp_drop_and_recreate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org_a, db_a_admin, role_a) = engine
      .seed("r5a2b_ta", "postgres", "admin_a", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b_admin, role_b) = engine
      .seed("r5a2b_tb", "postgres", "admin_b", TimeoutCeiling::default())
      .await?;

    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a_admin, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut admin_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b.clone(), db_b_admin, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(&mut admin_a, "CREATE DATABASE shared_app").await?;
    exec(&mut admin_b, "CREATE DATABASE shared_app").await?;

    let auth = PgOrgAuth::new(Rc::clone(&engine), None);
    let id_a = login(&auth, "r5a2b_ta", "admin_a", "shared_app").await?;
    let id_b = login(&auth, "r5a2b_tb", "admin_b", "shared_app").await?;
    let db_a_id = AnydbBaseDatabaseId::new(id_a.db_id.get());
    let db_b_id = AnydbBaseDatabaseId::new(id_b.db_id.get());
    let oid_a = OrgId::new(org_a.tenant_id);
    let oid_b = OrgId::new(org_b.tenant_id);
    let tid_a = TenantId::new(oid_a.get()).ok_or("zero tenant")?;
    let tid_b = TenantId::new(oid_b.get()).ok_or("zero tenant")?;

    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine), id_a);
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), id_b);

    exec(&mut sess_a, "CREATE EXTENSION \"uuid-ossp\"").await?;
    exec(&mut sess_b, "CREATE EXTENSION \"uuid-ossp\"").await?;

    let scope_a_gen0 = engine.plugin_scope_for_tenant(tid_a, db_a_id);
    let scope_b_gen0 = engine.plugin_scope_for_tenant(tid_b, db_b_id);
    assert_eq!(
      scope_a_gen0,
      PluginScope::new(tid_a, AnydbSpiTypeDatabaseId::new(db_a_id.get()))
    );
    assert_eq!(
      scope_b_gen0,
      PluginScope::new(tid_b, AnydbSpiTypeDatabaseId::new(db_b_id.get()))
    );

    let base_uuid_cnt = uuid_v1_scope_cnt();
    for _ in 0..8 {
      let ua = cell_text(
        &exec(&mut sess_a, "SELECT uuid_generate_v1()::text").await?,
        0,
        0,
      );
      let ub = cell_text(
        &exec(&mut sess_b, "SELECT uuid_generate_v1mc()::text").await?,
        0,
        0,
      );
      assert_eq!(ua.len(), 36);
      assert_eq!(ub.len(), 36);
      assert_ne!(ua, ub);
    }
    assert_eq!(uuid_v1_scope_cnt(), base_uuid_cnt + 2);
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 2);

    // Drop org A's shared_app database; only org A's state converges down.
    drop(sess_a);
    exec(&mut admin_a, "DROP DATABASE shared_app WITH (FORCE)").await?;
    assert!(
      !engine.plugin_reg().borrow().has_scope(scope_a_gen0),
      "dropped database scope must be removed from registry"
    );
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 1);
    assert_eq!(uuid_v1_scope_cnt(), base_uuid_cnt + 1);

    // Org B continues operating unaffected.
    let ub_after = cell_text(
      &exec(&mut sess_b, "SELECT uuid_generate_v1()::text").await?,
      0,
      0,
    );
    assert_eq!(ub_after.len(), 36);

    // Recreate same-name database in org A -> fresh db_id, strictly newer db_gen.
    exec(&mut admin_a, "CREATE DATABASE shared_app").await?;
    let id_a2 = login(&auth, "r5a2b_ta", "admin_a", "shared_app").await?;
    assert_ne!(id_a2.db_id.get(), db_a_id.get());
    let db_a2_id = AnydbBaseDatabaseId::new(id_a2.db_id.get());
    let mut sess_a2 = EmbedSqlSession::new(Rc::clone(&engine), id_a2);
    exec(&mut sess_a2, "CREATE EXTENSION \"uuid-ossp\"").await?;
    let scope_a_rebuilt = engine.plugin_scope_for_tenant(tid_a, db_a2_id);
    assert_ne!(scope_a_rebuilt, scope_a_gen0);
    assert!(!engine.plugin_reg().borrow().has_scope(scope_a_gen0));
    assert!(engine.plugin_reg().borrow().has_scope(scope_a_rebuilt));
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 2);

    let ua2 = cell_text(
      &exec(&mut sess_a2, "SELECT uuid_generate_v1()::text").await?,
      0,
      0,
    );
    assert_eq!(ua2.len(), 36);
    assert_eq!(uuid_v1_scope_cnt(), base_uuid_cnt + 2);

    // Extension uninstall triggers drop hook with the active scoped generation.
    exec(&mut sess_b, "DROP EXTENSION \"uuid-ossp\"").await?;
    assert!(!engine.plugin_reg().borrow().has_scope(scope_b_gen0));
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 1);
    assert_eq!(uuid_v1_scope_cnt(), base_uuid_cnt + 1);

    drop(sess_a2);
    exec(&mut admin_a, "DROP DATABASE shared_app WITH (FORCE)").await?;
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 0);
    assert_eq!(uuid_v1_scope_cnt(), base_uuid_cnt);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[cfg(feature = "pg_abi")]
#[test]
fn interleaved_c_abi_guc_lazy_eviction_and_drop_recreate() -> TestResult {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  let so_str = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = Path::new(so_str)
    .parent()
    .ok_or("fixture path has no parent directory")?;
  let ext_dir = TempExtDir::create();
  write(
    ext_dir.path.join("c_iso_demo.control"),
    format!(
      "comment = 'Scope isolation fixture'\ndefault_version = '1.0'\nmodule_pathname = '{so_str}'\nrelocatable = true\n"
    ),
  )?;
  write(
    ext_dir.path.join("c_iso_demo--1.0.sql"),
    "
CREATE FUNCTION add_mul(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;
CREATE FUNCTION fmt_greeting(text) RETURNS text AS 'MODULE_PATHNAME', 'fmt_greeting' LANGUAGE C STRICT;
CREATE FUNCTION guc_label_len() RETURNS int4 AS 'MODULE_PATHNAME', 'guc_label_len' LANGUAGE C STRICT;
",
  )?;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine.apply_plugin_set(
      &builtin_plugin_set()
        .with_native_dir(&ext_dir.path)
        .with_native_dir(fixture_dir),
    )?;

    let (org_a, db_a_admin, role_a) = engine
      .seed(
        "r5a2b_c_ta",
        "postgres",
        "admin_a",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b_admin, role_b) = engine
      .seed(
        "r5a2b_c_tb",
        "postgres",
        "admin_b",
        TimeoutCeiling::default(),
      )
      .await?;

    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a_admin, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut admin_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b.clone(), db_b_admin, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(&mut admin_a, "CREATE DATABASE app_db").await?;
    exec(&mut admin_b, "CREATE DATABASE app_db").await?;

    let auth = PgOrgAuth::new(Rc::clone(&engine), None);
    let id_a = login(&auth, "r5a2b_c_ta", "admin_a", "app_db").await?;
    let id_b = login(&auth, "r5a2b_c_tb", "admin_b", "app_db").await?;
    let db_a_id = AnydbBaseDatabaseId::new(id_a.db_id.get());
    let spi_db_a_id = id_a.db_id;
    let oid_a: OrgId = OrgId::new(org_a.tenant_id);
    let tid_a = anydb_spi_type::TenantId::new(oid_a.get()).ok_or("zero tenant")?;

    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine), id_a.clone());
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), id_b);

    exec(&mut sess_a, "CREATE EXTENSION c_iso_demo").await?;
    exec(&mut sess_a, "CREATE EXTENSION \"uuid-ossp\"").await?;
    exec(&mut sess_b, "CREATE EXTENSION c_iso_demo").await?;
    exec(&mut sess_b, "CREATE EXTENSION \"uuid-ossp\"").await?;

    let base_uuid_cnt = uuid_v1_scope_cnt();
    exec(&mut sess_a, "SET c_ext_fixture.multiplier = '3'").await?;
    exec(&mut sess_a, "SET c_ext_fixture.label = 'alpha'").await?;
    exec(&mut sess_b, "SET c_ext_fixture.multiplier = '7'").await?;
    exec(&mut sess_b, "SET c_ext_fixture.label = 'be'").await?;

    // Interleaved execution across both orgs' same-named DBs.
    for round in 0..12_i32 {
      let sum_a = cell_text(
        &exec(&mut sess_a, &format!("SELECT add_mul({round}, 1)")).await?,
        0,
        0,
      );
      let sum_b = cell_text(
        &exec(&mut sess_b, &format!("SELECT add_mul({round}, 1)")).await?,
        0,
        0,
      );
      assert_eq!(sum_a, ((round + 1) * 3).to_string());
      assert_eq!(sum_b, ((round + 1) * 7).to_string());

      assert_eq!(
        cell_text(&exec(&mut sess_a, "SELECT guc_label_len()").await?, 0, 0),
        "5"
      );
      assert_eq!(
        cell_text(&exec(&mut sess_b, "SELECT guc_label_len()").await?, 0, 0),
        "2"
      );
      assert_eq!(
        cell_text(&exec(&mut sess_a, "SELECT fmt_greeting('A')").await?, 0, 0),
        "hello, A (mult=3)!"
      );
      assert_eq!(
        cell_text(&exec(&mut sess_b, "SELECT fmt_greeting('B')").await?, 0, 0),
        "hello, B (mult=7)!"
      );
      let ua = cell_text(
        &exec(&mut sess_a, "SELECT uuid_generate_v1()::text").await?,
        0,
        0,
      );
      let ub = cell_text(
        &exec(&mut sess_b, "SELECT uuid_generate_v1()::text").await?,
        0,
        0,
      );
      assert_ne!(ua, ub);
    }

    let fn_before_evict = fn_oid_cnt();
    let guc_before_evict = guc_scope_cnt();
    assert!(fn_before_evict >= 6);
    assert!(guc_before_evict >= 2);
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 2);
    assert_eq!(uuid_v1_scope_cnt(), base_uuid_cnt + 2);

    // Lazy eviction of org A's app_db drops its ABI/plugin/uuid state while keeping org B intact.
    let gen0 = engine.db_plugin_gen(oid_a, db_a_id);
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped {
        org_id: oid_a,
        db_id: db_a_id,
      },
      Tso::ZERO,
    ));
    let gen_after_evict = engine.db_plugin_gen(oid_a, db_a_id);
    assert!(gen_after_evict > gen0, "lazy eviction must advance db_gen");
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 1);
    assert!(fn_oid_cnt() < fn_before_evict);
    assert!(guc_scope_cnt() < guc_before_evict);
    assert_eq!(uuid_v1_scope_cnt(), base_uuid_cnt + 1);

    // Org B still keeps its GUC and function slots.
    assert_eq!(
      cell_text(&exec(&mut sess_b, "SELECT add_mul(2, 3)").await?, 0, 0),
      "35"
    );
    assert_eq!(
      cell_text(&exec(&mut sess_b, "SELECT guc_label_len()").await?, 0, 0),
      "2"
    );

    // A fresh session on lazily evicted org A reloads the catalog under gen_after_evict
    // and starts with clean default C-ABI GUCs (`multiplier=10`, `label='demo'`).
    let mut fresh_a = EmbedSqlSession::new(Rc::clone(&engine), id_a);
    assert_eq!(
      cell_text(&exec(&mut fresh_a, "SELECT add_mul(2, 3)").await?, 0, 0),
      "50"
    );
    assert_eq!(
      cell_text(&exec(&mut fresh_a, "SELECT guc_label_len()").await?, 0, 0),
      "4"
    );
    assert_eq!(
      cell_text(
        &exec(&mut fresh_a, "SELECT uuid_generate_v1()::text").await?,
        0,
        0
      )
      .len(),
      36
    );
    assert!(
      engine
        .plugin_reg()
        .borrow()
        .has_scope(PluginScope::with_gen(tid_a, spi_db_a_id, gen_after_evict))
    );
    assert!(
      !engine
        .plugin_reg()
        .borrow()
        .has_scope(PluginScope::with_gen(tid_a, spi_db_a_id, gen0))
    );

    // Drop and recreate org A's app_db under a fresh database id.
    drop(sess_a);
    drop(fresh_a);
    exec(&mut admin_a, "DROP DATABASE app_db WITH (FORCE)").await?;
    exec(&mut admin_a, "CREATE DATABASE app_db").await?;
    let id_a_rebuilt = login(&auth, "r5a2b_c_ta", "admin_a", "app_db").await?;
    assert_ne!(id_a_rebuilt.db_id.get(), db_a_id.get());
    assert_eq!(
      engine.plugin_scope_for_tenant(tid_a, DatabaseId::new(id_a_rebuilt.db_id.get())),
      PluginScope::new(tid_a, id_a_rebuilt.db_id)
    );
    assert!(
      !engine
        .plugin_reg()
        .borrow()
        .has_scope(PluginScope::with_gen(tid_a, spi_db_a_id, gen_after_evict))
    );

    let mut rebuilt_a = EmbedSqlSession::new(Rc::clone(&engine), id_a_rebuilt);
    exec(&mut rebuilt_a, "CREATE EXTENSION c_iso_demo").await?;
    exec(&mut rebuilt_a, "CREATE EXTENSION \"uuid-ossp\"").await?;
    assert_eq!(
      cell_text(&exec(&mut rebuilt_a, "SELECT add_mul(2, 3)").await?, 0, 0),
      "50"
    );
    assert_eq!(
      cell_text(&exec(&mut rebuilt_a, "SELECT guc_label_len()").await?, 0, 0),
      "4"
    );
    assert_eq!(
      cell_text(&exec(&mut sess_b, "SELECT add_mul(2, 3)").await?, 0, 0),
      "35"
    );

    // Tear down both databases and verify all runtime caches converge back down.
    drop(rebuilt_a);
    drop(sess_b);
    exec(&mut admin_a, "DROP DATABASE app_db WITH (FORCE)").await?;
    exec(&mut admin_b, "DROP DATABASE app_db WITH (FORCE)").await?;
    assert_eq!(engine.plugin_reg().borrow().scope_cnt(), 0);
    assert_eq!(fn_oid_cnt(), 0);
    assert_eq!(guc_scope_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
