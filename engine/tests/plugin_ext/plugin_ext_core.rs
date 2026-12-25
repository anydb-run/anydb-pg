//! End-to-end tests for Rust-as-config `PgPlugin`, built-in feature plugins, and PG 19 C-ABI extensions.

use std::error;
#[cfg(feature = "builtin_all")]
use std::rc::Rc;
#[cfg(feature = "pg_abi")]
use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, write},
  path::{Path, PathBuf},
  process::id as process_id,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "builtin_all")]
use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::{PgAbiHost, UPSTREAM_EXT_BUILD};
use anydb_pg_engine::{AnyDbBuilder, AnyDbConfig};
#[cfg(feature = "builtin_all")]
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, auth::auth_lookup};
#[cfg(feature = "builtin_all")]
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
#[cfg(feature = "builtin_all")]
use anydb_plugin_core::PluginRegistry;
use hio::MockRuntime;
#[cfg(feature = "builtin_all")]
use hio_sync::AbortSource;

use crate::support::BuildMock as _;
#[cfg(feature = "builtin_all")]
use crate::support::{self, SimEngine as _};

#[path = "fixtures.rs"]
mod fixtures;
#[path = "hstore_srf.rs"]
mod hstore_srf;
#[path = "../plugin_ext_suite/mod.rs"]
mod plugin_ext_suite;

use self::fixtures::{CustomMathPlugin, DepBasePlugin, DepUserPlugin, TestResult, cell_text, sql};
#[cfg(feature = "builtin_all")]
use self::fixtures::{assert_feature_not_supported, assert_undefined, ext_count};

#[test]
fn builtin_dependency_check_is_database_scoped() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_plugin_factory(|| DepBasePlugin)
      .with_plugin_factory(|| DepUserPlugin)
      .build_mock()
      .await?;
    let mut db1 = instance.session()?;
    sql(db1.execute("CREATE DATABASE dep_other").await)?;

    // Installing the dependency in the default database makes it globally
    // known to the registry, but must not satisfy another database's check.
    sql(db1.execute("CREATE EXTENSION dep_base").await)?;
    sql(db1.execute("CREATE EXTENSION dep_user").await)?;

    let mut db2 = sql(instance.session_as("default", "dep_other", "anydb").await)?;
    let diag = db2
      .execute("CREATE EXTENSION dep_user")
      .await
      .err()
      .ok_or("dependent extension installed without its local dependency")?;
    assert_eq!(diag.sqlstate, "42704");
    sql(
      db2
        .execute("SELECT count(*) FROM pg_extension WHERE extname = 'dep_user'")
        .await,
    )?;

    // Once the dependency is installed in this database, the dependent
    // extension installs normally.
    sql(db2.execute("CREATE EXTENSION dep_base").await)?;
    sql(db2.execute("CREATE EXTENSION dep_user").await)?;
    let ext = sql(
      db2
        .execute("SELECT extname FROM pg_extension WHERE extname = 'dep_user'")
        .await,
    )?;
    assert_eq!(ext.row_li.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn custom_rust_plugin_builder_e2e() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_auto_plugin(CustomMathPlugin)
      .build_mock()
      .await?;
    let mut session = instance.session()?;

    let res = sql(session.execute("SELECT custom_scale_add(2, 5)").await)?;
    assert_eq!(cell_text(&res, 0, 0), "21");

    let op_res = sql(session.execute("SELECT 4::int4 #+# 6::int4").await)?;
    assert_eq!(cell_text(&op_res, 0, 0), "30");

    let guc0 = sql(session.execute("SHOW custom_math.scale").await)?;
    assert_eq!(cell_text(&guc0, 0, 0), "3");

    sql(session.execute("SET custom_math.scale = '10'").await)?;
    let res2 = sql(session.execute("SELECT custom_scale_add(2, 5)").await)?;
    assert_eq!(cell_text(&res2, 0, 0), "70");

    let exts = sql(
      session
        .execute("SELECT extname, extversion FROM pg_extension WHERE extname = 'custom_math'")
        .await,
    )?;
    assert_eq!(exts.row_li.len(), 1);
    assert_eq!(cell_text(&exts, 0, 0), "custom_math");
    assert_eq!(cell_text(&exts, 0, 1), "1.0");
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn builtin_extensions_sql_lifecycle_e2e() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    let avail = sql(
      session
        .execute("SELECT name FROM pg_available_extensions ORDER BY name")
        .await,
    )?;
    let avail_names: Vec<String> = (0..avail.row_li.len())
      .map(|i| cell_text(&avail, i, 0))
      .collect();
    for expected in [
      "citext",
      "fuzzystrmatch",
      "hstore",
      "pg_trgm",
      "pgcrypto",
      "unaccent",
      "uuid-ossp",
      "vector",
    ] {
      assert!(
        avail_names.iter().any(|n| n == expected),
        "missing built-in extension {expected} in {avail_names:?}"
      );
    }

    for ext in [
      "pg_trgm",
      "pgcrypto",
      "\"uuid-ossp\"",
      "citext",
      "unaccent",
      "fuzzystrmatch",
      "vector",
      "hstore",
    ] {
      sql(session.execute(&format!("CREATE EXTENSION {ext}")).await)?;
    }

    // pg_trgm
    let sim = sql(
      session
        .execute("SELECT similarity('word', 'two words')")
        .await,
    )?;
    let sim_val: f32 = cell_text(&sim, 0, 0).parse()?;
    assert!(sim_val > 0.3 && sim_val < 0.5, "similarity={sim_val}");

    let trgm = sql(session.execute("SELECT show_trgm('abc')").await)?;
    assert!(cell_text(&trgm, 0, 0).contains("abc"));

    let pct = sql(session.execute("SELECT 'hello' % 'hallo'").await)?;
    assert_eq!(cell_text(&pct, 0, 0), "t");

    let dist = sql(session.execute("SELECT 'cat'::text <-> 'car'::text").await)?;
    let dist_val: f32 = cell_text(&dist, 0, 0).parse()?;
    assert!(dist_val > 0.4 && dist_val < 0.9);

    sql(
      session
        .execute("SET pg_trgm.similarity_threshold = '0.85'")
        .await,
    )?;
    let guc = sql(session.execute("SHOW pg_trgm.similarity_threshold").await)?;
    assert_eq!(cell_text(&guc, 0, 0), "0.85");
    sql(session.execute("SELECT set_limit(0.45)").await)?;
    let guc2 = sql(session.execute("SHOW pg_trgm.similarity_threshold").await)?;
    assert_eq!(cell_text(&guc2, 0, 0), "0.45");

    // pgcrypto & uuid-ossp
    let uuid_len = sql(
      session
        .execute("SELECT char_length(gen_random_uuid()::text)")
        .await,
    )?;
    assert_eq!(cell_text(&uuid_len, 0, 0), "36");
    let dig = sql(
      session
        .execute("SELECT octet_length(digest('abc', 'sha256'))")
        .await,
    )?;
    assert_eq!(cell_text(&dig, 0, 0), "32");
    let mac = sql(
      session
        .execute("SELECT octet_length(hmac('msg', 'key', 'sha256'))")
        .await,
    )?;
    assert_eq!(cell_text(&mac, 0, 0), "32");
    let pgp = sql(
      session
        .execute("SELECT pgp_sym_decrypt(pgp_sym_encrypt('secret-msg', 'pass1'), 'pass1')")
        .await,
    )?;
    assert_eq!(cell_text(&pgp, 0, 0), "secret-msg");

    let v5 = sql(
      session
        .execute("SELECT uuid_generate_v5(uuid_ns_dns(), 'example.com')::text")
        .await,
    )?;
    assert_eq!(
      cell_text(&v5, 0, 0),
      "cfbff0d1-9375-5685-968c-48ce8b15ae17"
    );

    // citext, unaccent, fuzzystrmatch
    sql(
      session
        .execute("CREATE TABLE users_ci (id int4 PRIMARY KEY, email citext)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO users_ci VALUES (1, 'Alice@Example.com')")
        .await,
    )?;
    let ci = sql(
      session
        .execute("SELECT citext_eq(email, 'ALICE@EXAMPLE.COM') FROM users_ci")
        .await,
    )?;
    assert_eq!(cell_text(&ci, 0, 0), "t");

    let unacc = sql(session.execute("SELECT unaccent('Éléphant')").await)?;
    assert_eq!(cell_text(&unacc, 0, 0), "Elephant");

    let fuzzy = sql(
      session
        .execute(
          "SELECT levenshtein('kitten', 'sitting'), soundex('Robert'), metaphone('PostgreSQL', 6)",
        )
        .await,
    )?;
    assert_eq!(cell_text(&fuzzy, 0, 0), "3");
    assert_eq!(cell_text(&fuzzy, 0, 1), "R163");
    assert!(!cell_text(&fuzzy, 0, 2).is_empty());

    // vector + HNSW index creation & backfill
    sql(
      session
        .execute("CREATE TABLE docs_vec (id int4 PRIMARY KEY, emb vector(3))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO docs_vec VALUES (1, '[1,0,0]'), (2, '[0,1,0]')")
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX docs_vec_hnsw ON docs_vec USING hnsw (emb vector_l2_ops)")
        .await,
    )?;
    let vec_tbl_id = instance
      .engine()
      .probe().dir
      .borrow()
      .table(
        anydb_base::OrgId::new(session.auth().tenant_id.get()),
        anydb_base::DatabaseId::new(session.auth().db_id.get()),
        "docs_vec",
      )
      .unwrap()
      .meta
      .table_id
      .get();
    assert!(instance.engine().tier2.has_hnsw(vec_tbl_id));

    let vdist = sql(
      session
        .execute("SELECT l2_distance('[0,0]'::vector, '[3,4]'::vector), vector_dims('[1,2,3]'::vector)")
        .await,
    )?;
    assert_eq!(cell_text(&vdist, 0, 0), "5.0");
    assert_eq!(cell_text(&vdist, 0, 1), "3");

    // hstore scalar, ops, and multi-column each(...) SRF
    let hs = sql(
      session
        .execute("SELECT hstore(ARRAY['a', '1', 'b', 'hello']) -> 'b'")
        .await,
    )?;
    assert_eq!(cell_text(&hs, 0, 0), "hello");

    let hs_ops = sql(
      session
        .execute(
          "SELECT ('\"a\"=>\"1\", \"b\"=>\"2\"'::hstore) ? 'a', ('\"a\"=>\"1\", \"b\"=>\"2\"'::hstore) @> ('\"a\"=>\"1\"'::hstore), hstore_to_json('\"a\"=>\"1\"'::hstore)",
        )
        .await,
    )?;
    assert_eq!(cell_text(&hs_ops, 0, 0), "t");
    assert_eq!(cell_text(&hs_ops, 0, 1), "t");
    assert_eq!(cell_text(&hs_ops, 0, 2), "{\"a\":\"1\"}");

    // The `?` operator keeps the JSONB meaning for JSONB operands and the
    // extension meaning for extension types.
    let json_exists = sql(
      session
        .execute("SELECT '{\"a\":1}'::jsonb ? 'a', '{\"a\":1}'::jsonb ? 'b'")
        .await,
    )?;
    assert_eq!(cell_text(&json_exists, 0, 0), "t");
    assert_eq!(cell_text(&json_exists, 0, 1), "f");

    let hs_each = sql(
      session
        .execute("SELECT key, value FROM each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore) ORDER BY key")
        .await,
    )?;
    assert_eq!(hs_each.row_li.len(), 2);
    assert_eq!(cell_text(&hs_each, 0, 0), "a");
    assert_eq!(cell_text(&hs_each, 0, 1), "hi");
    assert_eq!(cell_text(&hs_each, 1, 0), "b");
    assert_eq!(cell_text(&hs_each, 1, 1), "world");

    // ALTER EXTENSION, DROP EXTENSION, and reload_catalog persistence
    sql(
      session
        .execute("ALTER EXTENSION pg_trgm SET SCHEMA public")
        .await,
    )?;
    sql(session.execute("DROP EXTENSION unaccent").await)?;
    let dropped = sql(
      session
        .execute("SELECT extname FROM pg_extension WHERE extname = 'unaccent'")
        .await,
    )?;
    assert!(dropped.row_li.is_empty());

    let restored = sql(
      session
        .execute("SELECT extname FROM pg_extension WHERE extname = 'pg_trgm'")
        .await,
    )?;
    assert_eq!(restored.row_li.len(), 1);

    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn extension_state_is_database_scoped() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut db1 = instance.session()?;
    sql(db1.execute("CREATE DATABASE iso_other").await)?;
    sql(db1.execute("CREATE EXTENSION hstore").await)?;
    let mut db2 = sql(instance.session_as("default", "iso_other", "anydb").await)?;

    assert_eq!(ext_count(&mut db1, "hstore").await?, 1);
    assert_eq!(
      ext_count(&mut db2, "hstore").await?,
      0,
      "database A leaked hstore"
    );
    assert_undefined(db2.execute("SELECT hstore(ARRAY['a', '1'])").await)?;
    sql(db1.execute("SELECT hstore(ARRAY['a', '1'])").await)?;

    sql(db2.execute("CREATE EXTENSION pg_trgm").await)?;
    assert_eq!(ext_count(&mut db2, "pg_trgm").await?, 1);
    assert_eq!(
      ext_count(&mut db1, "pg_trgm").await?,
      0,
      "database B leaked pg_trgm"
    );
    assert_undefined(db1.execute("SELECT similarity('a', 'ab')").await)?;
    sql(db2.execute("SELECT similarity('a', 'ab')").await)?;
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn extension_install_rolls_back_with_the_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("SELECT hstore(ARRAY['a', '1'])").await)?;
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(ext_count(&mut session, "hstore").await?, 0);
    assert_undefined(session.execute("SELECT hstore(ARRAY['a', '1'])").await)?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("SAVEPOINT sp").await)?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("SELECT hstore(ARRAY['a', '1'])").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp").await)?;
    assert_eq!(ext_count(&mut session, "hstore").await?, 0);
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 1);
    sql(session.execute("SELECT similarity('a', 'ab')").await)?;

    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("DROP EXTENSION pg_trgm").await)?;
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 0);
    sql(session.execute("ROLLBACK TO SAVEPOINT sp2").await)?;
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 1);
    sql(session.execute("SELECT similarity('a', 'ab')").await)?;
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 0);
    assert_undefined(session.execute("SELECT similarity('a', 'ab')").await)?;
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn failed_extension_install_leaks_nothing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_plugin_factory(|| DepBasePlugin)
      .with_plugin_factory(|| DepUserPlugin)
      .build_mock()
      .await?;
    let mut session = instance.session()?;

    // Missing dependency fails before any row or object is written.
    let diag = session
      .execute("CREATE EXTENSION dep_user")
      .await
      .expect_err("dependency check must fail");
    assert_eq!(diag.sqlstate, "42704");
    assert_eq!(ext_count(&mut session, "dep_user").await?, 0);
    assert_eq!(ext_count(&mut session, "dep_base").await?, 0);

    // Invalid version fails before the catalog row exists.
    let diag = session
      .execute("CREATE EXTENSION pg_trgm VERSION '9.9'")
      .await
      .expect_err("version check must fail");
    assert_eq!(diag.sqlstate, "22000");
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 0);
    assert_undefined(session.execute("SELECT similarity('a', 'ab')").await)?;

    // A valid install still succeeds afterwards.
    sql(session.execute("CREATE EXTENSION dep_user CASCADE").await)?;
    assert_eq!(ext_count(&mut session, "dep_user").await?, 1);
    assert_eq!(ext_count(&mut session, "dep_base").await?, 1);
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
async fn sess_cell(
  sess: &mut EmbedSqlSession<anydb_mock_kv::spi::ScopedMemKvStore>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new().token();
  let out = sql(
    sess
      .execute_simple(query, TimeoutBudget::empty(), &abort)
      .await,
  )?;
  Ok(match out.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map(|raw| String::from_utf8_lossy(raw).into_owned())
      .unwrap_or_default(),
    _ => String::new(),
  })
}

#[cfg(feature = "builtin_all")]
async fn sess_exec(
  sess: &mut EmbedSqlSession<anydb_mock_kv::spi::ScopedMemKvStore>,
  query: &str,
) -> TestResult {
  let abort = AbortSource::new().token();
  let _ = sql(
    sess
      .execute_simple(query, TimeoutBudget::empty(), &abort)
      .await,
  )?;
  Ok(())
}

#[cfg(feature = "builtin_all")]
async fn sess_assert_undef(
  sess: &mut EmbedSqlSession<anydb_mock_kv::spi::ScopedMemKvStore>,
  query: &str,
) -> TestResult {
  let abort = AbortSource::new().token();
  let res = sess
    .execute_simple(query, TimeoutBudget::empty(), &abort)
    .await
    .map(|_| QueryOutcome::default());
  assert_undefined(res)
}

#[cfg(feature = "builtin_all")]
#[test]
fn pg4_06_uncommitted_extension_is_invisible_and_drop_session_leaves_no_dirty_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let instance = support::new_instance(cfg.clone()).await?;
    let core_a = instance.engine_handle();
    let (org, db, role) = core_a
      .seed("pg406_org", "pg406_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db.clone(), role).identity;
    let org_id = OrgId::new(auth.tenant_id.get());
    let db_id = db.db_id;

    // 1. Session A runs `BEGIN; CREATE EXTENSION hstore;` without committing.
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&core_a), auth.clone());
    sess_exec(&mut sess_a, "BEGIN; CREATE EXTENSION hstore;").await?;

    // Sibling core reloading catalog from KV must NOT observe uncommitted hstore.
    let core_b = Rc::new(core_a.clone_core(&cfg)?);
    core_b.apply_plugin_set(&anydb_plugin::builtin_plugin_set())?;
    let _ = core_b
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&core_b), auth.clone());
    assert_eq!(
      sess_cell(
        &mut sess_b,
        "SELECT count(*) FROM pg_extension WHERE extname = 'hstore'"
      )
      .await?,
      "0"
    );
    sess_assert_undef(&mut sess_b, "SELECT hstore(ARRAY['a', '1'])").await?;

    // 2. Drop Session A directly (disconnect without ROLLBACK).
    drop(sess_a);
    hio::yield_now().await;

    let core_c = Rc::new(core_a.clone_core(&cfg)?);
    core_c.apply_plugin_set(&anydb_plugin::builtin_plugin_set())?;
    let _ = core_c
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_c = EmbedSqlSession::new(Rc::clone(&core_c), auth.clone());
    assert_eq!(
      sess_cell(
        &mut sess_c,
        "SELECT count(*) FROM pg_extension WHERE extname = 'hstore'"
      )
      .await?,
      "0"
    );
    sess_assert_undef(&mut sess_c, "SELECT hstore(ARRAY['a', '1'])").await?;

    let mut sess_a2 = EmbedSqlSession::new(Rc::clone(&core_a), auth.clone());
    assert_eq!(
      sess_cell(
        &mut sess_a2,
        "SELECT count(*) FROM pg_extension WHERE extname = 'hstore'"
      )
      .await?,
      "0"
    );

    // 3. Commit hstore + extra schema, then drop sessions with uncommitted DROP/ALTER EXTENSION.
    sess_exec(&mut sess_a2, "CREATE SCHEMA alt_s; CREATE EXTENSION hstore;").await?;
    let mut sess_drop = EmbedSqlSession::new(Rc::clone(&core_a), auth.clone());
    sess_exec(&mut sess_drop, "BEGIN; DROP EXTENSION hstore;").await?;
    drop(sess_drop);
    hio::yield_now().await;

    let core_d = Rc::new(core_a.clone_core(&cfg)?);
    core_d.apply_plugin_set(&anydb_plugin::builtin_plugin_set())?;
    let _ = core_d
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_d = EmbedSqlSession::new(Rc::clone(&core_d), auth.clone());
    assert_eq!(
      sess_cell(
        &mut sess_d,
        "SELECT count(*) FROM pg_extension WHERE extname = 'hstore'"
      )
      .await?,
      "1"
    );

    let mut sess_alter = EmbedSqlSession::new(Rc::clone(&core_a), auth.clone());
    sess_exec(
      &mut sess_alter,
      "BEGIN; ALTER EXTENSION hstore SET SCHEMA alt_s;",
    )
    .await?;
    drop(sess_alter);
    hio::yield_now().await;

    let core_e = Rc::new(core_a.clone_core(&cfg)?);
    core_e.apply_plugin_set(&anydb_plugin::builtin_plugin_set())?;
    let _ = core_e
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_e = EmbedSqlSession::new(Rc::clone(&core_e), auth);
    assert_eq!(
      sess_cell(
        &mut sess_e,
        "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'hstore'"
      )
      .await?,
      "public"
    );
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn pg4_06_zero_org_id_rejected_instead_of_root_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut reg = PluginRegistry::new();
    let err = instance
      .engine()
      .plugin
      .host
      .restore_db_ext_li(OrgId::new(0), DatabaseId::new(1), &[], &[], &mut reg)
      .expect_err("zero org_id must be rejected instead of defaulting to TenantId::ROOT");
    assert_eq!(err.sqlstate, "22023");
    Ok(())
  })
}
