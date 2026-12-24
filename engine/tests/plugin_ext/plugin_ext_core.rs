//! End-to-end tests for Rust-as-config `PgPlugin`, built-in feature plugins, and PG 19 C-ABI extensions.

use std::{borrow::Cow, error};
#[cfg(feature = "pg_abi")]
use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, write},
  path::{Path, PathBuf},
  process::id as process_id,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "builtin_all")]
use anydb_mock_kv::spi::ScopedMemKvStore;
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::{PgAbiHost, UPSTREAM_EXT_BUILD};
use anydb_pg_engine::{AnyDbBuilder, AnyDbConfig, QueryOutcome};
use anydb_pg_proto::PgResult;
use anydb_spi_plugin::{
  PgPlugin,
  PluginGucDef,
  PluginHost,
  PluginManifest,
  PluginOpDef,
  PluginFuncDef as SpiPluginFuncDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use hio::MockRuntime;

#[cfg(feature = "builtin_all")]
use crate::support;
use crate::support::BuildMock as _;

#[path = "../plugin_ext_suite/mod.rs"]
mod plugin_ext_suite;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[derive(Clone, Default)]
struct CustomMathPlugin;

impl PgPlugin for CustomMathPlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("custom_math", "1.0", "Custom Rust plugin test extension");
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
      "custom_scale_add",
      &[SqlType::Int4, SqlType::Int4],
      SqlType::Int8,
    )];
    FUNCS
  }

  fn op_li(&self) -> &'static [PluginOpDef] {
    const OPS: &[PluginOpDef] = &[PluginOpDef {
      symbol: Cow::Borrowed("#+#"),
      left_ty: Some(SqlType::Int4),
      right_ty: SqlType::Int4,
      ret_ty: SqlType::Int8,
      func_name: Cow::Borrowed("custom_scale_add"),
    }];
    OPS
  }

  fn guc_li(&self) -> &'static [PluginGucDef] {
    const GUCS: &[PluginGucDef] = &[PluginGucDef {
      name: Cow::Borrowed("custom_math.scale"),
      default_val: Cow::Borrowed("3"),
      short_desc: Cow::Borrowed("Scale factor for custom_scale_add"),
    }];
    GUCS
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    if name == "custom_scale_add" {
      return fn_custom_scale_add(arg_li, host);
    }
    Ok(OwnedDatum::Null)
  }

  fn invoke_set(
    &self,
    _name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<Vec<Vec<OwnedDatum>>> {
    Ok(Vec::new())
  }
}

fn fn_custom_scale_add(
  args: &[Datum<'_>],
  ctx: &mut dyn PluginHost,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  let a = match args[0] {
    Datum::Int4(v) => i64::from(v),
    Datum::Int8(v) => v,
    _ => 0,
  };
  let b = match args[1] {
    Datum::Int4(v) => i64::from(v),
    Datum::Int8(v) => v,
    _ => 0,
  };
  let scale = ctx
    .get_guc("custom_math.scale")
    .and_then(|s| s.parse::<i64>().ok())
    .unwrap_or(1);
  Ok(OwnedDatum::Int8((a + b) * scale))
}

#[derive(Clone, Default)]
struct DepBasePlugin;

impl PgPlugin for DepBasePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("dep_base", "1.0", "Dependency target for install checks");
    &MANIFEST
  }

  fn invoke_scalar(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    Ok(OwnedDatum::Null)
  }

  fn invoke_set(
    &self,
    _name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<Vec<Vec<OwnedDatum>>> {
    Ok(Vec::new())
  }
}

#[derive(Clone, Default)]
struct DepUserPlugin;

impl PgPlugin for DepUserPlugin {
  fn manifest(&self) -> &PluginManifest {
    const REQUIRES: &[Cow<'static, str>] = &[Cow::Borrowed("dep_base")];
    static MANIFEST: PluginManifest = PluginManifest {
      name: Cow::Borrowed("dep_user"),
      default_version: Cow::Borrowed("1.0"),
      comment: Cow::Borrowed("Depends on dep_base"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Cow::Borrowed(REQUIRES),
      module_pathname: None,
      feature_name: None,
    };
    &MANIFEST
  }

  fn invoke_scalar(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    Ok(OwnedDatum::Null)
  }

  fn invoke_set(
    &self,
    _name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<Vec<Vec<OwnedDatum>>> {
    Ok(Vec::new())
  }
}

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
async fn ext_count(
  session: &mut anydb_pg_engine::SessionHandle<ScopedMemKvStore>,
  name: &str,
) -> Result<usize, Box<dyn error::Error>> {
  let out = sql(
    session
      .execute(&format!(
        "SELECT count(*) FROM pg_extension WHERE extname = '{name}'"
      ))
      .await,
  )?;
  Ok(cell_text(&out, 0, 0).parse()?)
}

#[cfg(feature = "builtin_all")]
fn assert_undefined(out: PgResult<QueryOutcome>) -> TestResult {
  let diag = out.err().ok_or("statement unexpectedly succeeded")?;
  assert!(
    matches!(diag.sqlstate, "42704" | "42883"),
    "unexpected sqlstate {}: {}",
    diag.sqlstate,
    diag.message
  );
  Ok(())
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
fn assert_feature_not_supported(out: PgResult<QueryOutcome>, context: &str) -> TestResult {
  let diag = out
    .err()
    .ok_or_else(|| format!("{context}: statement unexpectedly succeeded"))?;
  assert_eq!(
    diag.sqlstate, "0A000",
    "{context}: expected 0A000, got {}: {}",
    diag.sqlstate, diag.message
  );
  Ok(())
}

#[cfg(feature = "builtin_all")]
#[test]
fn hstore_srf_projection_and_scalar_contexts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;

    // Single-column projection SRF: skeys(h)
    let skeys_proj = sql(
      session
        .execute("SELECT skeys('\"b\"=>\"2\", \"a\"=>\"1\"'::hstore)")
        .await,
    )?;
    assert_eq!(skeys_proj.row_li.len(), 2);
    assert_eq!(cell_text(&skeys_proj, 0, 0), "a");
    assert_eq!(cell_text(&skeys_proj, 1, 0), "b");

    // Single-column FROM SRF: FROM skeys(h)
    let skeys_from = sql(
      session
        .execute("SELECT k FROM skeys('\"b\"=>\"2\", \"a\"=>\"1\"'::hstore) AS k")
        .await,
    )?;
    assert_eq!(skeys_from.row_li.len(), 2);
    assert_eq!(cell_text(&skeys_from, 0, 0), "a");
    assert_eq!(cell_text(&skeys_from, 1, 0), "b");

    // Multi-column projection SRF: each(h) encoded as Record and rendered as text
    let each_raw = sql(
      session
        .execute("SELECT each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore)")
        .await,
    )?;
    assert_eq!(each_raw.row_li.len(), 2);

    let each_proj = sql(
      session
        .execute(
          "SELECT d::text FROM (SELECT each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore) AS d) s",
        )
        .await,
    )?;
    assert_eq!(each_proj.row_li.len(), 2);
    assert_eq!(cell_text(&each_proj, 0, 0), "(a,hi)");
    assert_eq!(cell_text(&each_proj, 1, 0), "(b,world)");

    // Multi-column FROM SRF: FROM each(h)
    let each_from = sql(
      session
        .execute("SELECT key, value FROM each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore) ORDER BY key")
        .await,
    )?;
    assert_eq!(each_from.row_li.len(), 2);
    assert_eq!(cell_text(&each_from, 0, 0), "a");
    assert_eq!(cell_text(&each_from, 0, 1), "hi");
    assert_eq!(cell_text(&each_from, 1, 0), "b");
    assert_eq!(cell_text(&each_from, 1, 1), "world");

    // Empty and NULL inputs yield zero rows in both SELECT and FROM
    let empty_proj = sql(session.execute("SELECT skeys(''::hstore)").await)?;
    assert!(empty_proj.row_li.is_empty());
    let null_proj = sql(session.execute("SELECT skeys(NULL::hstore)").await)?;
    assert!(null_proj.row_li.is_empty());
    let empty_each = sql(session.execute("SELECT each(''::hstore)").await)?;
    assert!(empty_each.row_li.is_empty());
    let null_each = sql(session.execute("SELECT each(NULL::hstore)").await)?;
    assert!(null_each.row_li.is_empty());
    let empty_from = sql(session.execute("SELECT * FROM each(''::hstore)").await)?;
    assert!(empty_from.row_li.is_empty());
    let null_from = sql(session.execute("SELECT * FROM each(NULL::hstore)").await)?;
    assert!(null_from.row_li.is_empty());

    // Unequal-length set-returning calls align row-by-row with NULL padding
    let aligned = sql(
      session
        .execute(
          "SELECT skeys('\"a\"=>\"1\", \"b\"=>\"2\"'::hstore), skeys('\"x\"=>\"9\"'::hstore)",
        )
        .await,
    )?;
    assert_eq!(aligned.row_li.len(), 2);
    assert_eq!(cell_text(&aligned, 0, 0), "a");
    assert_eq!(cell_text(&aligned, 0, 1), "x");
    assert_eq!(cell_text(&aligned, 1, 0), "b");
    assert!(aligned.row_li[1][1].is_none());

    // LIMIT truncates SRF output early
    let limited = sql(
      session
        .execute("SELECT skeys('\"a\"=>\"1\", \"b\"=>\"2\", \"c\"=>\"3\"'::hstore) LIMIT 2")
        .await,
    )?;
    assert_eq!(limited.row_li.len(), 2);
    assert_eq!(cell_text(&limited, 0, 0), "a");
    assert_eq!(cell_text(&limited, 1, 0), "b");

    // Host/plugin error propagates instead of being swallowed
    let bad = session
      .execute("SELECT skeys('\"unclosed'::hstore)")
      .await;
    assert!(bad.is_err(), "invalid hstore syntax must fail");

    // Non-projection scalar contexts (WHERE / HAVING / ORDER BY) keep 0A000
    sql(
      session
        .execute("CREATE TABLE hs_tbl (id int4 PRIMARY KEY, h hstore)")
        .await,
    )?;
    // Empty table scan produces zero rows without failing
    let empty_tbl = sql(session.execute("SELECT skeys(h) FROM hs_tbl").await)?;
    assert!(empty_tbl.row_li.is_empty());

    sql(
      session
        .execute(
          "INSERT INTO hs_tbl VALUES (1, '\"a\"=>\"1\"'::hstore), (2, NULL), (3, ''::hstore), (4, '\"c\"=>\"3\", \"b\"=>\"2\"'::hstore)",
        )
        .await,
    )?;
    let tbl_proj = sql(
      session
        .execute("SELECT id, skeys(h) FROM hs_tbl ORDER BY id")
        .await,
    )?;
    assert_eq!(tbl_proj.row_li.len(), 3);
    assert_eq!(cell_text(&tbl_proj, 0, 0), "1");
    assert_eq!(cell_text(&tbl_proj, 0, 1), "a");
    assert_eq!(cell_text(&tbl_proj, 1, 0), "4");
    assert_eq!(cell_text(&tbl_proj, 1, 1), "b");
    assert_eq!(cell_text(&tbl_proj, 2, 0), "4");
    assert_eq!(cell_text(&tbl_proj, 2, 1), "c");

    let tbl_each = sql(
      session
        .execute("SELECT id, d::text FROM (SELECT id, each(h) AS d FROM hs_tbl) s ORDER BY id, d::text")
        .await,
    )?;
    assert_eq!(tbl_each.row_li.len(), 3);
    assert_eq!(cell_text(&tbl_each, 0, 1), "(a,1)");
    assert_eq!(cell_text(&tbl_each, 1, 1), "(b,2)");
    assert_eq!(cell_text(&tbl_each, 2, 1), "(c,3)");

    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl WHERE skeys(h) = 'a'")
        .await,
      "WHERE skeys",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl GROUP BY id, h HAVING skeys(h) = 'a'")
        .await,
      "HAVING skeys",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl ORDER BY skeys(h)")
        .await,
      "ORDER BY skeys",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl ORDER BY each(h)")
        .await,
      "ORDER BY each",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl WHERE each(h) IS NOT NULL")
        .await,
      "WHERE each",
    )?;

    Ok(())
  })
}
