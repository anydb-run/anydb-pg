//! Regression coverage for issue 07f3e2c: a qualified routine target must not
//! depend on the session `search_path`, and an empty `search_path` resolves no
//! unqualified routine at all.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_engine::AnyDbConfig;
use auth::login;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{auth, pl_sql, support};

type TestResult = Result<(), String>;

async fn session(org: &str) -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine =
    Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|err| err.to_string())?);
  engine
    .seed(org, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org)).map_err(|err| err.to_string())?;
  let id = login(&auth, org, "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, id))
}

#[test]
fn qualified_create_ignores_empty_search_path() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = session("rev07f3e2c_create").await?;
    exec_all(&mut session, "CREATE SCHEMA s;").await?;
    exec_all(&mut session, "SET search_path = '';").await?;
    exec_all(
      &mut session,
      r#"
      CREATE FUNCTION s.f() RETURNS int LANGUAGE sql AS 'SELECT 1';
      CREATE OR REPLACE PROCEDURE s.p() LANGUAGE plpgsql AS $$ BEGIN NULL; END $$;
      CREATE FUNCTION s.h() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$;
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut session, "SELECT s.f();").await?.as_deref(),
      Some("1")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT s.h();").await?.as_deref(),
      Some("2")
    );
    exec_all(&mut session, "CALL s.p();").await?;
    assert_eq!(
      exec_err(
        &mut session,
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1';",
      )
      .await?,
      "3F000"
    );
    assert_eq!(
      exec_err(
        &mut session,
        "CREATE FUNCTION h() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$;",
      )
      .await?,
      "3F000"
    );
    Ok(())
  })
}

#[test]
fn qualified_create_lands_in_named_schema_not_search_path() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = session("rev07f3e2c_target").await?;
    exec_all(&mut session, "CREATE SCHEMA target_s;").await?;
    exec_all(&mut session, "SET search_path = public;").await?;
    exec_all(
      &mut session,
      "CREATE FUNCTION target_s.only_target() RETURNS int LANGUAGE sql AS 'SELECT 7';",
    )
    .await?;
    assert_eq!(
      cell_str(&mut session, "SELECT target_s.only_target();")
        .await?
        .as_deref(),
      Some("7")
    );
    assert_eq!(
      exec_err(&mut session, "SELECT public.only_target();").await?,
      "42883"
    );
    Ok(())
  })
}

#[test]
fn empty_search_path_resolves_no_unqualified_routine() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = session("rev07f3e2c_call").await?;
    exec_all(&mut session, "CREATE SCHEMA alt_s;").await?;
    exec_all(
      &mut session,
      r#"
      CREATE FUNCTION public.unqualified_sql() RETURNS int LANGUAGE sql AS 'SELECT 11';
      CREATE FUNCTION alt_s.unqualified_pl() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 12; END $$;
      "#,
    )
    .await?;
    exec_all(&mut session, "SET search_path = '';").await?;
    assert_eq!(
      exec_err(&mut session, "SELECT unqualified_sql();").await?,
      "42883"
    );
    assert_eq!(
      exec_err(&mut session, "SELECT unqualified_pl();").await?,
      "42883"
    );
    assert_eq!(
      cell_str(&mut session, "SELECT public.unqualified_sql();")
        .await?
        .as_deref(),
      Some("11")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT alt_s.unqualified_pl();")
        .await?
        .as_deref(),
      Some("12")
    );
    Ok(())
  })
}
