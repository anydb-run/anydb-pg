//! Regression coverage for the sequence step change (07f3e4a) and the single
//! evaluation of a builtin wrapped extension call (07f3e4c).

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_plugin_core::PluginFuncDef;
use anydb_spi_plugin::{PluginScope, PluginVolatility};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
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
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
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
    thread_local! {
      static HIT_CNT: Cell<u32> = const { Cell::new(0) };
    }
    fn count_ping_fn(
      _arg_li: &[anydb_spi_type::Datum<'_>],
      _ctx: &mut dyn anydb_spi_plugin::PluginHost,
    ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
      HIT_CNT.with(|c| c.set(c.get().saturating_add(1)));
      Ok(OwnedDatum::Int4(1))
    }
    HIT_CNT.with(|c| c.set(0));
    let scope_tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    let scope_did = DatabaseId::new(db.db_id.get());
    engine.probe().plugin_reg.borrow_mut().register_func_in(
      PluginScope::new(scope_tid, scope_did),
      PluginFuncDef::scalar(
        "count_ping",
        Vec::new(),
        SqlType::Int4,
        Rc::new(count_ping_fn),
      )
      .with_volatility(PluginVolatility::Volatile),
    );
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut session,
      "CREATE FUNCTION outer_ping() RETURNS int4 LANGUAGE sql AS $$ SELECT abs(count_ping()) $$;",
    )
    .await?;
    assert_eq!(
      HIT_CNT.with(Cell::get),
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
      HIT_CNT.with(Cell::get),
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
      HIT_CNT.with(Cell::get),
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
      HIT_CNT.with(Cell::get),
      3,
      "a builtin around the routine must evaluate the wrapped extension exactly once"
    );
    Ok(())
  })
}
