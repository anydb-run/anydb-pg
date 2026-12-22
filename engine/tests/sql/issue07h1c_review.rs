//! `07h1c`: named-argument routing for routine-backed SRFs and system
//! functions, privilege object checks and catalog vector subscripts.

use anydb_base::TimeoutBudget;
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::exec_all as exec;
use review::cell;
use row::row_li;

use crate::{pl_sql, review, row};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("h1c", "h1c_db").await
}

#[test]
fn lateral_routine_srf_reorders_named_arguments() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(&mut s, "CREATE SCHEMA s").await?;
    exec(&mut s, "CREATE TABLE public.t (id int)").await?;
    exec(&mut s, "INSERT INTO public.t VALUES (7)").await?;
    exec(
      &mut s,
      "CREATE FUNCTION s.set_func(a int, b int) RETURNS SETOF int LANGUAGE sql \
       AS 'SELECT a UNION ALL SELECT b'",
    )
    .await?;
    let row = row_li(
      &mut s,
      "SELECT set_func FROM public.t, LATERAL s.set_func(\"b\" := 2, \"a\" := 1)",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec![Some(String::from("1"))], vec![Some(String::from("2"))]]
    );
    // A misspelled parameter must not fall back to lexical order.
    let abort = AbortSource::new();
    let token = abort.token();
    let bad = s
      .execute_simple(
        "SELECT * FROM public.t, LATERAL s.set_func(\"nope\" := 2, \"a\" := 1)",
        TimeoutBudget::empty(),
        &token,
      )
      .await;
    assert!(bad.is_err(), "unknown named argument must fail");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn system_function_named_arguments_reorder() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    assert_eq!(
      cell(
        &mut s,
        "SELECT set_config(is_local => false, new_value => 'fast', \
         setting_name => 'application_name')"
      )
      .await?,
      "fast"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT current_setting(setting_name => 'application_name')"
      )
      .await?,
      "fast"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn catalog_vector_subscripts_keep_their_element_width() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    assert_eq!(
      cell(&mut s, "SELECT ('1 2'::int2vector)[0]::text").await?,
      "1"
    );
    assert_eq!(
      cell(&mut s, "SELECT ('25 23'::oidvector)[0]::text").await?,
      "25"
    );
    // `pg_proc.proargtypes` is an `oidvector`, so its first element stays an
    // `oid` even when every element is non-negative.
    assert_eq!(
      cell(
        &mut s,
        "SELECT pg_typeof(proargtypes[0])::text FROM pg_proc \
         WHERE proname = 'current_setting' AND pronargs = 1"
      )
      .await?,
      "oid"
    );
    // An all-non-negative `int2vector` (as in `indkey`) keeps the `int2`
    // width instead of being reported as an `oid`.
    assert_eq!(
      cell(&mut s, "SELECT pg_typeof(('1 2'::int2vector)[0])::text").await?,
      "int2"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn routine_default_metadata_counts_are_exported() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(
      &mut s,
      "CREATE FUNCTION pl_dflt(a int, b int DEFAULT 5) RETURNS int LANGUAGE plpgsql \
       AS $$ BEGIN RETURN a + b; END $$",
    )
    .await?;
    assert_eq!(
      cell(
        &mut s,
        "SELECT pronargdefaults FROM pg_proc WHERE proname = 'pl_dflt'"
      )
      .await?,
      "1"
    );
    // PL/pgSQL keeps the count but not the expression text.
    assert_eq!(
      cell(
        &mut s,
        "SELECT proargdefaults IS NULL FROM pg_proc WHERE proname = 'pl_dflt'"
      )
      .await?,
      "t"
    );
    // A `LANGUAGE sql` routine does not retain default metadata at all.
    exec(
      &mut s,
      "CREATE FUNCTION sql_dflt(a int, b int DEFAULT 5) RETURNS int LANGUAGE sql \
       AS 'SELECT a + b'",
    )
    .await?;
    assert_eq!(
      cell(
        &mut s,
        "SELECT pronargdefaults FROM pg_proc WHERE proname = 'sql_dflt'"
      )
      .await?,
      "0"
    );
    // Built-in dictionary rows stay at zero as well.
    assert_eq!(
      cell(
        &mut s,
        "SELECT pronargdefaults FROM pg_proc WHERE proname = 'pg_relation_size'"
      )
      .await?,
      "0"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn superuser_privilege_checks_require_object_existence() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    assert_eq!(
      cell(&mut s, "SELECT has_database_privilege('h1c_db', 'connect')").await?,
      "t"
    );
    for query in [
      "SELECT has_database_privilege('no_such_db', 'connect')",
      "SELECT has_schema_privilege('no_such_schema', 'usage')",
      "SELECT has_function_privilege('no_such_function', 'execute')",
      "SELECT has_sequence_privilege('no_such_sequence', 'usage')",
      "SELECT has_parameter_privilege('no_such_setting', 'set')",
    ] {
      assert_eq!(cell(&mut s, query).await?, "f", "{query}");
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}
