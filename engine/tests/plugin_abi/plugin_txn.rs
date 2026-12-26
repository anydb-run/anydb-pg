//! Transaction-scoped plugin state: per-scope database drops, nested savepoint
//! truncation and rollback of a dropped native C function.

use std::error;
#[cfg(feature = "pg_abi")]
use std::path::Path;
#[cfg(feature = "pg_abi")]
use std::path::PathBuf;
#[cfg(feature = "builtin_all")]
use std::rc::Rc;
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, write},
  process::id as process_id,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "builtin_all")]
use anydb_base::{TimeoutBudget, TimeoutCeiling};
#[cfg(feature = "builtin_all")]
use anydb_mock_kv::spi::ScopedMemKvStore;
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::PgAbiHost;
use anydb_pg_engine::{AnyDbBuilder, AnyDbConfig, QueryOutcome};
#[cfg(feature = "builtin_all")]
use anydb_pg_engine::{EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::PgResult;
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
use anydb_plugin_core::PluginSet;
#[cfg(feature = "builtin_all")]
use anydb_spi_plugin::PluginScope;
use hio::MockRuntime;
#[cfg(feature = "builtin_all")]
use simple::{exec, try_exec};
#[cfg(feature = "builtin_all")]
use stack::on_test_stack;
#[cfg(feature = "builtin_all")]
use support::SimEngine;

use crate::support;
#[cfg(feature = "builtin_all")]
use crate::{simple, stack};

type TestResult = Result<(), Box<dyn error::Error>>;

#[path = "../plugin_txn_suite/mod.rs"]
mod plugin_txn_suite;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

/// Compiled C fixture path paired with its native search directory.
#[cfg(feature = "pg_abi")]
type FixturePaths = (String, PathBuf);

/// Returns the compiled C fixture path and its native search directory.
#[cfg(feature = "pg_abi")]
fn fixture_paths() -> Result<FixturePaths, Box<dyn error::Error>> {
  let so_path = PgAbiHost::fixture_so_path()
    .ok_or("the C ABI fixture was not compiled by plugin/pg_abi/build.rs")?
    .to_str()
    .ok_or("fixture path is not valid UTF-8")?
    .to_owned();
  let dir = Path::new(&so_path)
    .parent()
    .ok_or("fixture path has no parent directory")?
    .to_path_buf();
  Ok((so_path, dir))
}

/// Whether the session's scope currently reports `name` in `pg_extension`.
#[cfg(feature = "builtin_all")]
async fn ext_in_session(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  name: &str,
) -> Result<bool, Box<dyn error::Error>> {
  let out = exec(
    session,
    &format!("SELECT count(*) FROM pg_extension WHERE extname = '{name}'"),
  )
  .await?;
  Ok(cell_text(&out, 0, 0).parse::<usize>()? == 1)
}

/// Counts `pg_extension` rows named `name` in the session's database.
#[cfg(feature = "builtin_all")]
async fn session_ext_count(
  session: &mut anydb_pg_engine::SessionHandle<ScopedMemKvStore>,
  name: &str,
) -> Result<usize, Box<dyn error::Error>> {
  let query = format!("SELECT count(*) FROM pg_extension WHERE extname = '{name}'");
  let out = sql(session.execute(&query).await)?;
  Ok(cell_text(&out, 0, 0).parse()?)
}

/// Dropping one database must release its own view even when another database
/// still has the same extension installed.
#[cfg(feature = "builtin_all")]
#[test]
fn drop_database_releases_only_its_extension_scope() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut db1 = instance.session()?;
    sql(db1.execute("CREATE DATABASE txn_iso").await)?;
    let db2_id = {
      let mut db2 = sql(instance.session_as("default", "txn_iso", "anydb").await)?;
      sql(db2.execute("CREATE EXTENSION hstore").await)?;
      db2.auth().db_id
    };
    sql(db1.execute("CREATE EXTENSION hstore").await)?;
    let tid = db1.auth().tenant_id;
    let db1_id = db1.auth().db_id;

    sql(db1.execute("DROP DATABASE txn_iso").await)?;

    {
      let reg = instance.engine().plugin_reg().borrow();
      assert!(
        reg.is_installed_in(PluginScope::new(tid, db1_id), "hstore"),
        "the surviving database must keep its extension"
      );
      assert!(
        !reg.is_installed_in(PluginScope::new(tid, db2_id), "hstore"),
        "the dropped database view must release its extension"
      );
    }

    let live = sql(db1.execute("SELECT hstore(ARRAY['a', '1']) -> 'a'").await)?;
    assert_eq!(cell_text(&live, 0, 0), "1");
    Ok(())
  })
}

/// A reload must drop a removed database view while another database on the
/// same core still reports the extension as installed.
#[cfg(feature = "builtin_all")]
#[test]
fn reload_catalog_releases_removed_scope_while_peer_keeps_extension() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db1_meta, role) = node_a
        .seed("txn_t", "txn_a", "txn_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      node_b.mark_db_stale(
        anydb_base::OrgId::new(org.tenant_id),
        db1_meta.db_id,
        0,
        None,
      );
      node_b
        .ensure_db_loaded(
          anydb_base::OrgId::new(org.tenant_id),
          db1_meta.db_id,
          TimeoutBudget::empty(),
        )
        .await?;

      let org_id = anydb_base::OrgId::new(org.tenant_id);
      let db1_id = db1_meta.db_id;
      let auth1 = try_auth_lookup(org.clone(), db1_meta.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth1);
      exec(&mut sess_a, "CREATE DATABASE txn_b").await?;
      let db2_id = node_a
        .probe()
        .dir
        .borrow()
        .database(anydb_base::OrgId::new(org.tenant_id), "txn_b")
        .ok_or("created database missing from the directory")?;
      let db2_meta = node_a
        .probe()
        .kv
        .get_database(
          anydb_base::OrgId::new(org.tenant_id),
          db2_id,
          TimeoutBudget::empty(),
        )
        .await?
        .ok_or("created database missing from the catalog")?;
      let auth2 = try_auth_lookup(org, db2_meta, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_a), auth2);

      exec(&mut sess_b, "CREATE EXTENSION hstore").await?;
      exec(&mut sess_a, "CREATE EXTENSION hstore").await?;
      node_b.mark_db_stale(org_id, db1_id, 0, None);
      node_b
        .ensure_db_loaded(org_id, db1_id, TimeoutBudget::empty())
        .await?;
      node_b.mark_db_stale(org_id, db2_id, 0, None);
      node_b
        .ensure_db_loaded(org_id, db2_id, TimeoutBudget::empty())
        .await?;

      let tid = anydb_spi_type::TenantId::new(org_id.get()).ok_or("zero tenant")?;
      let db1_scope = PluginScope::new(tid, anydb_spi_type::DatabaseId::new(db1_id.get()));
      let db2_scope = PluginScope::new(tid, anydb_spi_type::DatabaseId::new(db2_id.get()));
      {
        let reg = node_b.probe().plugin_reg.borrow();
        assert!(reg.is_installed_in(db1_scope, "hstore"));
        assert!(reg.is_installed_in(db2_scope, "hstore"));
      }

      exec(&mut sess_a, "DROP DATABASE txn_b WITH (FORCE)").await?;
      node_b.mark_db_stale(org_id, db1_id, 0, None);
      node_b
        .ensure_db_loaded(org_id, db1_id, TimeoutBudget::empty())
        .await?;
      node_b.mark_db_stale(org_id, db2_id, 0, None);
      node_b
        .ensure_db_loaded(org_id, db2_id, TimeoutBudget::empty())
        .await?;

      let reg = node_b.probe().plugin_reg.borrow();
      assert!(
        reg.is_installed_in(db1_scope, "hstore"),
        "the surviving database keeps the extension"
      );
      assert!(
        !reg.is_installed_in(db2_scope, "hstore"),
        "the removed database scope must be released"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

/// Interleaved activation, unload and rollback across two orgs must keep
/// every extension object inside its own `(OrgId, DatabaseId)` scope.
#[cfg(feature = "builtin_all")]
#[test]
fn interleaved_org_extension_lifecycle_leaks_nothing() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(support::mock_engine(&cfg)?);
      let (org_a, db_a, role_a) = node
        .seed(
          "s6c_iso_a",
          "s6c_db_a",
          "s6c_role_a",
          TimeoutCeiling::default(),
        )
        .await?;
      let (org_b, db_b, role_b) = node
        .seed(
          "s6c_iso_b",
          "s6c_db_b",
          "s6c_role_b",
          TimeoutCeiling::default(),
        )
        .await?;
      let mut sess_a = EmbedSqlSession::new(
        Rc::clone(&node),
        try_auth_lookup(org_a.clone(), db_a.clone(), role_a)
          .expect("auth lookup requires non-zero tenant and role ids")
          .identity,
      );
      let mut sess_b = EmbedSqlSession::new(
        Rc::clone(&node),
        try_auth_lookup(org_b.clone(), db_b.clone(), role_b)
          .expect("auth lookup requires non-zero tenant and role ids")
          .identity,
      );
      let tid_a = anydb_spi_type::TenantId::new(org_a.tenant_id).ok_or("zero tenant")?;
      let tid_b = anydb_spi_type::TenantId::new(org_b.tenant_id).ok_or("zero tenant")?;
      let scope_a = PluginScope::new(tid_a, anydb_spi_type::DatabaseId::new(db_a.db_id.get()));
      let scope_b = PluginScope::new(tid_b, anydb_spi_type::DatabaseId::new(db_b.db_id.get()));

      // Org A activates hstore; org B must see neither row nor function.
      exec(&mut sess_a, "CREATE EXTENSION hstore").await?;
      assert!(ext_in_session(&mut sess_a, "hstore").await?);
      assert!(!ext_in_session(&mut sess_b, "hstore").await?);
      let err = try_exec(&mut sess_b, "SELECT hstore(ARRAY['a', '1'])")
        .await
        .expect_err("org B resolved org A's hstore function");
      assert_eq!(err.sqlstate, "42883", "unexpected sqlstate: {err:?}");

      // Org B installs pg_trgm in a transaction while org A installs it
      // outside one; B's rollback must not touch A's activation.
      exec(&mut sess_b, "BEGIN").await?;
      exec(&mut sess_b, "CREATE EXTENSION pg_trgm").await?;
      exec(&mut sess_a, "CREATE EXTENSION pg_trgm").await?;
      assert!(ext_in_session(&mut sess_b, "pg_trgm").await?);
      assert!(ext_in_session(&mut sess_a, "pg_trgm").await?);
      exec(&mut sess_b, "ROLLBACK").await?;
      assert!(!ext_in_session(&mut sess_b, "pg_trgm").await?);
      assert!(ext_in_session(&mut sess_a, "pg_trgm").await?);
      let err = try_exec(&mut sess_b, "SELECT similarity('a', 'ab')")
        .await
        .expect_err("org B kept org A's pg_trgm function");
      assert_eq!(err.sqlstate, "42883", "unexpected sqlstate: {err:?}");
      exec(&mut sess_a, "SELECT similarity('a', 'ab')").await?;

      // Org A unloads hstore inside a transaction while org B activates
      // its own hstore; A's rollback restores only A's copy.
      exec(&mut sess_a, "BEGIN").await?;
      exec(&mut sess_a, "DROP EXTENSION hstore").await?;
      exec(&mut sess_b, "CREATE EXTENSION hstore").await?;
      assert!(!ext_in_session(&mut sess_a, "hstore").await?);
      assert!(ext_in_session(&mut sess_b, "hstore").await?);
      exec(&mut sess_a, "ROLLBACK").await?;
      assert!(ext_in_session(&mut sess_a, "hstore").await?);
      assert!(ext_in_session(&mut sess_b, "hstore").await?);

      {
        let reg = node.probe().plugin_reg.borrow();
        assert!(reg.is_installed_in(scope_a, "hstore"));
        assert!(reg.is_installed_in(scope_a, "pg_trgm"));
        assert!(reg.is_installed_in(scope_b, "hstore"));
        assert!(!reg.is_installed_in(scope_b, "pg_trgm"));
      }
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

/// A remote `DROP FUNCTION` must remove the stale C handler from a peer core
/// after its next catalog reload.
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
#[test]
fn reload_removes_a_remotely_dropped_c_func() -> TestResult {
  let (so_path, fixture_dir) = fixture_paths()?;
  on_test_stack(move || {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      for node in [&node_a, &node_b] {
        node.apply_plugin_set(&PluginSet::new().with_native_dir(&fixture_dir))?;
      }
      let (org, db, role) = node_a
        .seed(
          "reload_t",
          "reload_db",
          "reload_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity;
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      let create = format!(
        "CREATE FUNCTION reload_direct_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
      );
      exec(&mut sess_a, &create).await?;
      assert_eq!(
        cell_text(
          &exec(&mut sess_a, "SELECT reload_direct_add(2, 3)").await?,
          0,
          0
        ),
        "50"
      );

      node_b.mark_db_stale(anydb_base::OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b.ensure_db_loaded(anydb_base::OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;
      exec(&mut sess_b, "DROP FUNCTION reload_direct_add(int4, int4)").await?;
      let err = try_exec(&mut sess_b, "SELECT reload_direct_add(2, 3)")
        .await
        .expect_err("the dropping node still resolved the function");
      assert_eq!(err.sqlstate, "42883", "unexpected sqlstate: {err:?}");

      node_a.mark_db_stale(anydb_base::OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_a.ensure_db_loaded(anydb_base::OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;
      let scope = PluginScope::new(
        anydb_spi_type::TenantId::new(org.tenant_id).ok_or("zero tenant")?,
        anydb_spi_type::DatabaseId::new(db.db_id.get()),
      );
      assert!(
        node_a
          .plugin_reg()
          .borrow()
          .resolve_func_in(scope, "reload_direct_add", 2)
          .is_none(),
        "the peer core kept the remotely dropped C handler"
      );
      let err = try_exec(&mut sess_a, "SELECT reload_direct_add(2, 3)")
        .await
        .expect_err("the stale C function must not remain callable");
      assert_eq!(err.sqlstate, "42883", "unexpected sqlstate: {err:?}");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn query_scoped_set_limit_does_not_leak() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    let baseline = cell_text(&sql(session.execute("SELECT show_limit()").await)?, 0, 0);
    let core_guc = || {
      instance
        .engine()
        .plugin_reg()
        .borrow()
        .get_guc("pg_trgm.similarity_threshold")
        .map(str::to_owned)
    };
    let engine_before = core_guc();
    sql(session.execute("SELECT set_limit(0.9)").await)?;
    assert_eq!(
      cell_text(&sql(session.execute("SELECT show_limit()").await)?, 0, 0),
      "0.9",
      "set_limit must stay visible inside the issuing session"
    );
    assert_eq!(
      core_guc(),
      engine_before,
      "set_limit mutated the core-shared registry"
    );
    let mut sibling = instance.session()?;
    assert_eq!(
      cell_text(&sql(sibling.execute("SELECT show_limit()").await)?, 0, 0),
      baseline,
      "set_limit leaked into a sibling session"
    );
    sql(session.execute("DISCARD ALL").await)?;
    assert_eq!(
      cell_text(&sql(session.execute("SELECT show_limit()").await)?, 0, 0),
      baseline,
      "DISCARD ALL must clear the session override"
    );
    Ok(())
  })
}

/// A failed C-function load must leave no row, handler or callable signature.
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
#[test]
fn failed_c_function_leaves_no_catalog_row_or_handler() -> TestResult {
  let (so_path, fixture_dir) = fixture_paths()?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::BuildMock::build_mock(
      AnyDbBuilder::new(AnyDbConfig::default()).with_native_dir(fixture_dir),
    )
    .await?;
    let mut session = instance.session()?;
    let create = format!(
      "CREATE FUNCTION txn_missing(int4, int4) RETURNS int4 AS '{so_path}', 'missing_symbol' LANGUAGE C STRICT"
    );
    session
      .execute(&create)
      .await
      .expect_err("the missing symbol must fail the load");
    let err = session
      .execute("SELECT txn_missing(2, 3)")
      .await
      .expect_err("missing C symbol must leave txn_missing undefined");
    assert_eq!(err.sqlstate, "42883", "unexpected sqlstate: {err:?}");
    let scope = PluginScope::new(session.auth().tenant_id, session.auth().db_id);
    assert!(
      instance
        .engine()
        .plugin_reg()
        .borrow()
        .resolve_func_in(scope, "txn_missing", 2)
        .is_none()
    );

    let auth_org = anydb_base::OrgId::new(session.auth().tenant_id.get());
    let auth_db = anydb_base::DatabaseId::new(session.auth().db_id.get());
    instance
      .engine().mark_db_stale(auth_org, auth_db, 0, None);
    instance
      .engine().ensure_db_loaded(auth_org, auth_db, TimeoutBudget::empty()).await?;
    let proc = sql(
      session
        .execute("SELECT count(*) FROM pg_proc WHERE proname = 'txn_missing'")
        .await,
    )?;
    assert_eq!(cell_text(&proc, 0, 0), "0");

    // The same signature still loads once the symbol exists.
    let create = format!(
      "CREATE FUNCTION txn_missing(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
    );
    sql(session.execute(&create).await)?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_missing(2, 3)").await)?,
        0,
        0
      ),
      "50"
    );
    Ok(())
  })
}

#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
struct TempExtDir {
  path: PathBuf,
}

#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
impl TempExtDir {
  fn create() -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = temp_dir().join(format!("anydb_ext_fixture_{}_{}", process_id(), nanos));
    create_dir_all(&path).expect("create temp extension dir");
    Self { path }
  }
}

#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
impl Drop for TempExtDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.path);
  }
}

/// An autocommit script that replaces one C function and then fails must undo
/// every host and `SYS_META_EXT` record in LIFO order, and a retry must work.
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
#[test]
fn failed_script_rolls_back_repeated_c_func_mutations_in_lifo_order() -> TestResult {
  let (so_path, fixture_dir) = fixture_paths()?;
  let ext_dir = TempExtDir::create();
  let script = ext_dir.path.join("lifo_demo--1.0.sql");
  write(
    ext_dir.path.join("lifo_demo.control"),
    format!(
      "comment = 'LIFO fixture'\ndefault_version = '1.0'\nmodule_pathname = '{so_path}'\nrelocatable = true\n"
    ),
  )?;
  write(
    &script,
    "CREATE FUNCTION lifo_fn(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;\nCREATE OR REPLACE FUNCTION lifo_fn(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;\nCREATE FUNCTION lifo_bad(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'missing_symbol' LANGUAGE C STRICT;\n",
  )?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::BuildMock::build_mock(
      AnyDbBuilder::new(AnyDbConfig::default())
        .with_native_dir(&ext_dir.path)
        .with_native_dir(&fixture_dir),
    )
    .await?;
    let mut session = instance.session()?;
    session
      .execute("CREATE EXTENSION lifo_demo")
      .await
      .expect_err("the missing symbol must fail the install script");
    let scope = PluginScope::new(session.auth().tenant_id, session.auth().db_id);
    let auth_org = anydb_base::OrgId::new(session.auth().tenant_id.get());
    let auth_db = anydb_base::DatabaseId::new(session.auth().db_id.get());
    let schema_id = instance
      .engine()
      .probe().dir
      .borrow()
      .schema(auth_org, auth_db, "public")
      .map(|schema| schema.schema_id)
      .ok_or("missing public schema")?;
    let rows = instance
      .engine()
      .probe().kv
      .list_extension_li(auth_org, auth_db, schema_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      rows.iter().all(|obj| !obj.name.as_str().starts_with("lifo")),
      "SYS_META_EXT kept a stale row"
    );
    let resolves =
      || instance
        .engine()
        .plugin_reg()
        .borrow()
        .resolve_func_in(scope, "lifo_fn", 2)
        .is_some();
    assert!(!resolves(), "the registry kept the rolled-back handler");
    let err = session
      .execute("SELECT lifo_fn(2, 3)")
      .await
      .expect_err("rolled-back C function must be undefined");
    assert_eq!(err.sqlstate, "42883", "unexpected sqlstate: {err:?}");

    instance
      .engine().mark_db_stale(auth_org, auth_db, 0, None);
    instance
      .engine().ensure_db_loaded(auth_org, auth_db, TimeoutBudget::empty()).await?;
    assert!(!resolves(), "the reload revived the rolled-back handler");
    let query = "SELECT count(*) FROM pg_proc WHERE proname LIKE 'lifo%'";
    let proc = sql(session.execute(query).await)?;
    assert_eq!(cell_text(&proc, 0, 0), "0", "the reload kept a stale row");
    let err = session
      .execute("SELECT lifo_fn(2, 3)")
      .await
      .expect_err("stale C function must remain undefined after reload");
    assert_eq!(err.sqlstate, "42883", "unexpected sqlstate: {err:?}");
    // Fixing the script must let the same install succeed.
    write(
      &script,
      "CREATE FUNCTION lifo_fn(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;\n",
    )?;
    sql(session.execute("CREATE EXTENSION lifo_demo").await)?;
    assert_eq!(
      cell_text(&sql(session.execute("SELECT lifo_fn(2, 3)").await)?, 0, 0),
      "50"
    );
    Ok(())
  })
}
