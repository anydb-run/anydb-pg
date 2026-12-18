//! r7a2c: CPU budget checks across PL/pgSQL, triggers, roles and plugins.

use std::{error, num::NonZeroU32, rc::Rc};

use anydb_base::{OwnedDatum, SQLSTATE_QUERY_CANCELED, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{SqlSessionSpi, TransactionStatus};
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginHost, PluginManifest, PluginSet, PluginSpec,
};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

use crate::{encoded, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
  budget: TimeoutBudget,
  token: &AbortToken,
) -> TestResult {
  session
    .execute_simple(sql, budget, token)
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn expect_cpu_error(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
  budget: TimeoutBudget,
  token: &AbortToken,
) -> TestResult {
  let err = session
    .execute_simple(sql, budget, token)
    .await
    .err()
    .ok_or_else(|| format!("expected a CPU limit for: {sql}"))?;
  assert_eq!(err.sqlstate, "57014", "{err:?}");
  assert!(err.message.contains("CPU"), "{err:?}");
  Ok(())
}

fn set_limit(engine: &Rc<anydb_pg_engine::EngineCtx<MockTiKvClient>>, ms: u32) {
  engine
    .cpu_policy()
    .set_default(NonZeroU32::new(ms).unwrap());
}

#[test]
fn plpgsql_trigger_and_role_keep_the_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    set_limit(&engine, 100);

    for sql_text in [
      "CREATE FUNCTION cpu_spin() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN LOOP PERFORM 1; END LOOP; END $$",
      "CREATE FUNCTION cpu_guarded() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         BEGIN \
           PERFORM sum(i) FROM generate_series(1, 500000) AS t(i); \
         EXCEPTION WHEN OTHERS THEN RETURN 42; \
         END; \
         RETURN 1; \
       END $$",
      "CREATE FUNCTION cpu_inner() RETURNS bigint LANGUAGE sql AS $$ \
       SELECT count(*) FROM generate_series(1, 50000) AS t(i) $$",
      "CREATE FUNCTION cpu_outer() RETURNS bigint LANGUAGE plpgsql AS $$ \
       BEGIN RETURN cpu_inner(); END $$",
      "CREATE FUNCTION cpu_retry() RETURNS int LANGUAGE plpgsql AS $$ \
       DECLARE n int := 0; \
       BEGIN \
         FOR i IN 1..100000000 LOOP \
           BEGIN RAISE EXCEPTION 'retry'; \
           EXCEPTION WHEN OTHERS THEN n := n + 1; END; \
         END LOOP; \
         RETURN n; \
       END $$",
      "CREATE TABLE cpu_guard_t (id int)",
      "CREATE FUNCTION cpu_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         BEGIN \
           PERFORM sum(i) FROM generate_series(1, 500000) AS t(i); \
         EXCEPTION WHEN OTHERS THEN RETURN NEW; \
         END; \
         RETURN NEW; \
       END $$",
      "CREATE TRIGGER cpu_guard_tg BEFORE INSERT ON cpu_guard_t \
       FOR EACH ROW EXECUTE FUNCTION cpu_trg()",
      "CREATE ROLE bob",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }

    // Verify the nested call resolves before a tighter budget can cancel binding.
    set_limit(&engine, 5_000);
    let rows = encoded::run_row_li(&mut session, "SELECT cpu_outer()").await?;
    assert_eq!(rows, [vec![Some(b"50000".to_vec())]]);
    set_limit(&engine, 1);
    for sql_text in [
      "SELECT cpu_spin()",
      "SELECT cpu_guarded()",
      "SELECT cpu_outer()",
      "SELECT cpu_retry()",
      "INSERT INTO cpu_guard_t VALUES (1)",
    ] {
      expect_cpu_error(&mut session, sql_text, budget, &token).await?;
    }

    // Explicit transaction failure rolls back to a reusable session.
    set_limit(&engine, 100);
    run_sql(&mut session, "BEGIN", budget, &token).await?;
    set_limit(&engine, 1);
    expect_cpu_error(&mut session, "SELECT cpu_spin()", budget, &token).await?;
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    set_limit(&engine, 100);
    run_sql(&mut session, "ROLLBACK", budget, &token).await?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;

    // Switching role changes authorization only, never the login CPU policy.
    run_sql(&mut session, "SET ROLE bob", budget, &token).await?;
    set_limit(&engine, 1);
    expect_cpu_error(
      &mut session,
      "SELECT sum(i) FROM generate_series(1, 500000) AS t(i)",
      budget,
      &token,
    )
    .await?;
    set_limit(&engine, 100);
    run_sql(&mut session, "RESET ROLE", budget, &token).await?;
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn plugin_spin(
  _args: &[OwnedDatum],
  host: &mut dyn PluginHost,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  let mut step = 0u64;
  while step < 5_000_000 {
    if host.is_aborted() {
      return Err(anydb_plugin_spi::plugin_err(
        SQLSTATE_QUERY_CANCELED,
        "query CPU time limit exceeded",
      ));
    }
    step = step.saturating_add(1);
  }
  Ok(OwnedDatum::Int8(i64::try_from(step).unwrap_or(i64::MAX)))
}

#[derive(Clone, Default)]
struct CpuSpinPlugin;

impl PgPlugin for CpuSpinPlugin {
  fn spec(&self) -> PluginSpec {
    PluginSpec::new(PluginManifest::simple(
      "cpu_spin_ext",
      "1.0",
      "Long CPU plugin loop",
    ))
    .with_func_li(vec![PluginFuncDef::scalar_fn(
      "cpu_spin_plugin",
      Vec::new(),
      SqlType::Int8,
      plugin_spin,
    )])
  }
}

#[test]
fn plugin_loop_observes_the_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine.apply_plugin_set(&PluginSet::new().with_plugin(CpuSpinPlugin))?;
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    set_limit(&engine, 100);
    run_sql(
      &mut session,
      "CREATE EXTENSION cpu_spin_ext",
      budget,
      &token,
    )
    .await?;
    set_limit(&engine, 1);
    expect_cpu_error(&mut session, "SELECT cpu_spin_plugin()", budget, &token).await?;
    set_limit(&engine, 100);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
