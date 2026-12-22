//! Regression coverage for the sequence step change (07f3e4a) and the single
//! evaluation of a builtin wrapped extension call (07f3e4c).

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{OwnedDatum, SqlType, TimeoutCeiling};
use anydb_engine_spi::{PluginFuncDef, PluginScope, PluginVolatility};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use statement::{cell_str, exec_all};

use crate::{statement, support};

type TestResult = Result<(), String>;

/// Builds one session over the simulator engine.
async fn session(org: &str, database: &str) -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, db, role) = engine
    .seed(org, database, "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  Ok(EmbedSqlSession::new(
    Rc::clone(&engine),
    auth_lookup(org, db, role).identity,
  ))
}

#[test]
fn altered_increment_changes_every_following_value() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = session("seq_step_t", "seq_step_db").await?;
    exec_all(&mut session, "CREATE SEQUENCE step_seq").await?;
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('step_seq')")
        .await?
        .as_deref(),
      Some("1")
    );
    exec_all(&mut session, "ALTER SEQUENCE step_seq INCREMENT BY 3").await?;
    let first = cell_str(&mut session, "SELECT nextval('step_seq')")
      .await?
      .ok_or("nextval returned NULL")?
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert!(
      first > 1,
      "the cached window must be dropped without rewinding the watermark: {first}"
    );
    let second = cell_str(&mut session, "SELECT nextval('step_seq')")
      .await?
      .ok_or("nextval returned NULL")?
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert_eq!(
      second - first,
      3,
      "every later value must advance by the new step"
    );
    Ok(())
  })
}

#[test]
fn builtin_wrapped_extension_call_runs_exactly_once_per_statement() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed(
        "eval_once_t",
        "eval_once_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let hit_cnt = Rc::new(Cell::new(0_u32));
    let hit_cnt_fn = Rc::clone(&hit_cnt);
    engine.probe().plugin_reg.borrow_mut().register_func_in(
      PluginScope::new(org.org_id, db.db_id),
      PluginFuncDef::scalar(
        "count_ping",
        Vec::new(),
        SqlType::Int4,
        Rc::new(move |_arg_li, _ctx| {
          hit_cnt_fn.set(hit_cnt_fn.get().saturating_add(1));
          Ok(OwnedDatum::Int4(1))
        }),
      )
      .with_volatility(PluginVolatility::Volatile),
    );
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    exec_all(
      &mut session,
      "CREATE FUNCTION outer_ping() RETURNS int4 LANGUAGE sql AS $$ SELECT abs(count_ping()) $$;",
    )
    .await?;
    assert_eq!(
      hit_cnt.get(),
      0,
      "creating the routine must not evaluate the wrapped call"
    );
    assert_eq!(
      cell_str(&mut session, "SELECT outer_ping()")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      hit_cnt.get(),
      1,
      "a top-level call must evaluate the wrapped extension exactly once"
    );
    assert_eq!(
      cell_str(&mut session, "SELECT outer_ping() + 0")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      hit_cnt.get(),
      2,
      "a nested expression must evaluate the wrapped extension exactly once"
    );
    assert_eq!(
      cell_str(&mut session, "SELECT abs(outer_ping())")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      hit_cnt.get(),
      3,
      "a builtin around the routine must evaluate the wrapped extension exactly once"
    );
    Ok(())
  })
}
