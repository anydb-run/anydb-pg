//! `07h1b`: checked `reg*` resolution, `oidvector` subscripts, view reltype
//! joins, rewrite origins, privilege masks and `parse_ident` folding.

use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::{exec_all as exec, exec_err};
use review::cell;

use crate::{pl_sql, review};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("h1b", "h1b_db").await
}

#[test]
fn oidvector_subscript_and_text_follow_postgres() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    assert_eq!(
      cell(
        &mut s,
        "SELECT proargtypes[0] FROM pg_proc WHERE proname = 'current_setting'"
      )
      .await?,
      "25"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT proargtypes FROM pg_proc WHERE proname = 'has_database_privilege'"
      )
      .await?,
      "26 25"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT proargtypes[0] FROM pg_proc WHERE proname = 'version'"
      )
      .await?,
      ""
    );
    Ok(())
  })
}

#[test]
fn parse_ident_folds_and_rejects_trailing_junk() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    assert_eq!(
      cell(
        &mut s,
        "SELECT array_to_string(parse_ident('  Foo . Bar '), ',')"
      )
      .await?,
      "foo,bar"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT array_to_string(parse_ident('\"Public\".\"T\"'), ',')"
      )
      .await?,
      "Public,T"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT array_to_string(parse_ident('a.', false), ',')"
      )
      .await?,
      "a,"
    );
    assert_eq!(exec_err(&mut s, "SELECT parse_ident('a.')").await?, "22023");
    assert_eq!(
      exec_err(&mut s, "SELECT parse_ident('a..b')").await?,
      "22023"
    );
    Ok(())
  })
}

#[test]
fn views_join_composite_types_and_record_origins() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(
      &mut s,
      "CREATE TABLE it_t (i int4, n text); CREATE VIEW it_v AS SELECT i, n FROM it_t;",
    )
    .await?;
    let join = "SELECT count(*) FROM pg_class c \
                JOIN pg_type t ON t.oid = c.reltype AND t.typrelid = c.oid \
                WHERE c.relname = '{}'";
    assert_eq!(cell(&mut s, &join.replace("{}", "it_t")).await?, "1");
    assert_eq!(cell(&mut s, &join.replace("{}", "it_v")).await?, "1");
    assert_eq!(
      cell(
        &mut s,
        "SELECT pg_relation_is_updatable('it_v'::regclass, true)"
      )
      .await?,
      "28"
    );
    let action = cell(
      &mut s,
      "SELECT ev_action FROM pg_rewrite r \
       JOIN pg_class c ON c.oid = r.ev_class WHERE c.relname = 'it_v'",
    )
    .await?;
    assert!(action.contains(":resorigtbl "), "{action}");
    assert!(!action.contains(":resorigtbl 0 "), "{action}");
    assert!(!action.contains(":resorigcol 0 :resorigcol 0"), "{action}");
    Ok(())
  })
}

#[test]
fn privilege_functions_validate_their_privilege_strings() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    // The seeded administrator is a cluster superuser, so every valid
    // privilege evaluates to true while an unknown string is rejected.
    assert_eq!(
      cell(&mut s, "SELECT has_schema_privilege('public', 'usage')").await?,
      "t"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT has_function_privilege('current_setting(text)', 'execute')"
      )
      .await?,
      "t"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT has_parameter_privilege('search_path', 'set')"
      )
      .await?,
      "t"
    );
    assert_eq!(
      cell(&mut s, "SELECT has_database_privilege('h1b_db', 'connect')").await?,
      "t"
    );
    assert_eq!(
      exec_err(&mut s, "SELECT has_schema_privilege('public', 'bogus')").await?,
      "22023"
    );
    assert_eq!(
      exec_err(
        &mut s,
        "SELECT has_function_privilege('current_setting(text)', 'select')"
      )
      .await?,
      "22023"
    );
    Ok(())
  })
}

#[test]
fn reg_casts_check_oids_and_preserve_quoting() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(&mut s, "CREATE TABLE rt_t (i int4);").await?;
    assert_eq!(cell(&mut s, "SELECT '114'::regtype::text").await?, "json");
    assert_eq!(
      cell(&mut s, "SELECT 'integer'::regtype::text").await?,
      "integer"
    );
    assert_eq!(
      cell(&mut s, "SELECT 'current_setting(text)'::regproc::text").await?,
      "current_setting"
    );
    assert_eq!(
      cell(&mut s, "SELECT 'public'::regnamespace::text").await?,
      "public"
    );
    assert_eq!(
      cell(&mut s, "SELECT 'public.rt_t'::regclass::text").await?,
      "rt_t"
    );
    assert_eq!(exec_err(&mut s, "SELECT '999999'::regtype").await?, "42704");
    assert_eq!(
      exec_err(&mut s, "SELECT '\"JSON\"'::regtype").await?,
      "42704"
    );
    assert_eq!(
      exec_err(&mut s, "SELECT '999999'::regnamespace").await?,
      "42704"
    );
    Ok(())
  })
}
