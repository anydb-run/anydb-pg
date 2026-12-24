//! Declaration-time type resolution: catalog enums and built-in ranges are
//! accepted, while an unknown name is rejected with `42704` instead of being
//! silently rewritten to `text`.

use std::error;

use anydb_base::{DatabaseId, OrgId, SchemaId, SqlType, TimeoutBudget};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx,
  plugin_host::{EmbedPluginHost, PersistedCFunc, PersistedExtension},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_core::PluginRegistry;
use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, TenantId};
use ddl::new_session;
use ddl_error::run_err;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{ddl, ddl_error};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn unknown_declared_type_is_rejected_and_catalog_types_resolve() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    assert_eq!(
      run_err(&mut session, "CREATE TABLE bad_type (x notarealtype)")
        .await?
        .sqlstate,
      "42704"
    );
    // A catalog enum is a valid declaration even though the static map has no
    // entry for its name.
    run(&mut session, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await?;
    run(&mut session, "CREATE TABLE with_enum (m mood)").await?;
    // Built-in ranges are an explicit part of the static map.
    run(&mut session, "CREATE TABLE with_range (r int4range)").await?;
    Ok(())
  })
}

fn column_of(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
  table: &str,
  column: &str,
) -> Result<anydb_catalog::ColumnMeta, Box<dyn error::Error>> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org, db, table)
    .and_then(|embed| {
      embed
        .meta
        .column_li
        .iter()
        .find(|item| item.name.as_str() == column)
        .cloned()
    })
    .ok_or_else(|| format!("column {table}.{column} is missing").into())
}

#[test]
fn array_modifiers_builtin_types_and_serial_names() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE mod_arrays (a varchar(10)[], b numeric(10, 2)[], c int4[][])",
    )
    .await?;
    let a = column_of(&engine, org_id, db_id, "mod_arrays", "a")?;
    assert_eq!(a.pg_type, SqlType::VarcharArray);
    assert_eq!(a.elem_type, Some(SqlType::Varchar));
    assert_eq!(
      column_of(&engine, org_id, db_id, "mod_arrays", "b")?.pg_type,
      SqlType::NumericArray
    );
    assert_eq!(
      column_of(&engine, org_id, db_id, "mod_arrays", "c")?.pg_type,
      SqlType::Int4Array
    );

    run(
      &mut session,
      "CREATE TABLE builtin_types (v tsvector, q tsquery, m money, x xml)",
    )
    .await?;
    for (name, ty) in [
      ("v", SqlType::TsVector),
      ("q", SqlType::TsQuery),
      ("m", SqlType::Money),
      ("x", SqlType::Xml),
    ] {
      assert_eq!(
        column_of(&engine, org_id, db_id, "builtin_types", name)?.pg_type,
        ty
      );
    }

    run(
      &mut session,
      "CREATE TABLE serials (a serial2, b serial4, c serial8, d bigserial)",
    )
    .await?;
    for (name, ty) in [
      ("a", SqlType::Int2),
      ("b", SqlType::Int4),
      ("c", SqlType::Int8),
      ("d", SqlType::Int8),
    ] {
      assert_eq!(
        column_of(&engine, org_id, db_id, "serials", name)?.pg_type,
        ty
      );
    }
    for sql in [
      "CREATE TABLE bad_serial (x fakeserial)",
      "CREATE TABLE bad_schema (x fakeschema.int4)",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "42704", "{sql}");
    }
    Ok(())
  })
}

#[test]
fn alter_column_type_enum_and_drop_function_enum_argument() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await?;
    run(
      &mut session,
      "CREATE TABLE mood_t (id int8 PRIMARY KEY, m text)",
    )
    .await?;
    run(&mut session, "ALTER TABLE mood_t ALTER COLUMN m TYPE mood").await?;
    let col = column_of(&engine, org_id, db_id, "mood_t", "m")?;
    assert_eq!(col.pg_type, SqlType::Text);
    assert!(col.enum_type_oid.is_some(), "enum oid must be tracked");
    run(&mut session, "ALTER TABLE mood_t ALTER COLUMN m TYPE text").await?;
    assert!(
      column_of(&engine, org_id, db_id, "mood_t", "m")?
        .enum_type_oid
        .is_none()
    );

    run(
      &mut session,
      "CREATE FUNCTION mood_name(mood) RETURNS text AS $$ SELECT $1::text $$ LANGUAGE sql IMMUTABLE",
    )
    .await?;
    // A named argument keeps its type after the first space.
    run(&mut session, "DROP FUNCTION mood_name(m mood)").await?;
    assert_eq!(
      run_err(&mut session, "DROP FUNCTION mood_name(mood)")
        .await?
        .sqlstate,
      "42883"
    );
    // A quoted identifier resolves to the same catalog enum identity.
    assert_eq!(
      run_err(&mut session, "DROP FUNCTION mood_name(\"mood\")")
        .await?
        .sqlstate,
      "42883"
    );
    assert_eq!(
      run_err(&mut session, "DROP FUNCTION mood_name(notarealtype)")
        .await?
        .sqlstate,
      "42704"
    );
    // A non-numeric array dimension is not an array and stays unknown.
    assert_eq!(
      run_err(&mut session, "DROP FUNCTION mood_name(mood[abc])")
        .await?
        .sqlstate,
      "42704"
    );
    run(
      &mut session,
      "CREATE FUNCTION mood_in(m mood) RETURNS text AS $$ SELECT $1::text $$ LANGUAGE sql IMMUTABLE",
    )
    .await?;
    run(&mut session, "DROP FUNCTION mood_in(IN m mood)").await?;

    // A modifier-bearing array type keeps its element type in the identity.
    run(
      &mut session,
      "CREATE FUNCTION arr_fn(varchar(10)[]) RETURNS int8 AS $$ SELECT 1 $$ LANGUAGE sql IMMUTABLE",
    )
    .await?;
    run(&mut session, "DROP FUNCTION arr_fn(varchar(10)[])").await?;
    assert_eq!(
      run_err(&mut session, "DROP FUNCTION arr_fn(varchar(10)[])")
        .await?
        .sqlstate,
      "42883"
    );
    Ok(())
  })
}

#[test]
fn drop_function_named_param_shadowing_enum_type() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await?;
    run(
      &mut session,
      "CREATE FUNCTION mood_param(mood int4) RETURNS int4 AS $$ SELECT 1 $$ LANGUAGE sql IMMUTABLE",
    )
    .await?;
    // The parameter name matches the enum name; truncating at the space would
    // misread the whole argument as the enum and drop the trailing `int4`.
    assert_eq!(
      run_err(&mut session, "DROP FUNCTION mood_param(mood notarealtype)")
        .await?
        .sqlstate,
      "42704"
    );
    run(&mut session, "DROP FUNCTION mood_param(mood int4)").await?;
    assert_eq!(
      run_err(&mut session, "DROP FUNCTION mood_param(mood int4)")
        .await?
        .sqlstate,
      "42883"
    );
    Ok(())
  })
}

#[cfg(feature = "pgvector")]
#[test]
fn plugin_type_rejects_an_uninstalled_schema_qualifier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    // `public` and the extension's own schema qualify the plugin type.
    run(&mut session, "CREATE TABLE ok_vec (emb public.vector(3))").await?;
    assert_eq!(
      run_err(
        &mut session,
        "CREATE TABLE bad_vec (emb fakeschema.vector(3))"
      )
      .await?
      .sqlstate,
      "42704"
    );
    Ok(())
  })
}

#[test]
fn grant_preflight_resolves_an_explicit_schema_outside_search_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE SCHEMA s2").await?;
    run(&mut session, "CREATE TABLE s2.t (id int8)").await?;
    run(&mut session, "CREATE ROLE grantee").await?;
    run(&mut session, "SET search_path = public").await?;
    // Pre-flight must honor the explicit qualifier instead of scanning only
    // the schemas of `search_path`.
    run(
      &mut session,
      "DO $$ BEGIN GRANT SELECT ON s2.t TO grantee; END $$",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn plugin_restore_failure_clears_the_half_registered_scope() -> TestResult {
  let host = EmbedPluginHost::new();
  let mut registry = PluginRegistry::new();
  let (org_id, db_id) = (OrgId::new(7), DatabaseId::new(8));
  let scope = PluginScope::new(
    TenantId::new(7).expect("tenant"),
    AnydbSpiTypeDatabaseId::new(8),
  );
  let ext = PersistedExtension {
    name: String::from("ghost_ext"),
    schema: String::from("public"),
    version: String::from("1.0"),
    relocatable: true,
    comment: String::new(),
    from_native_abi: true,
  };
  let c_func = PersistedCFunc {
    name: String::from("ghost_fn"),
    module_path: String::from("/nonexistent/ghost.so"),
    symbol: String::from("ghost_fn"),
    arg_ty_li: Vec::new(),
    ret_ty: SqlType::Int4,
    returns_set: false,
    strict: false,
    volatility: 0,
  };
  let outcome = host.restore_db_ext_li(
    org_id,
    db_id,
    &[(SchemaId::new(1), 1, ext)],
    &[(SchemaId::new(1), 2, c_func)],
    &mut registry,
  );
  assert!(
    outcome.is_err(),
    "an unloadable C function must fail the restore"
  );
  assert!(
    registry.installed_in(scope, "ghost_ext").is_none(),
    "a failed restore must roll back the partial extension install"
  );
  Ok(())
}
