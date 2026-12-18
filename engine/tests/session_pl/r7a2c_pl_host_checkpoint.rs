//! r7a2c: CPU checkpoints across pl_host plan evaluation, SPI, cursors and roles.

use core::cell::{Cell, RefCell};
use std::{
  error,
  num::NonZeroU32,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginHost, PluginManifest, PluginSet, PluginSpec, PluginVolatility,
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
fn language_sql_udf_and_cursor_observe_cpu_limit() -> TestResult {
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
    set_limit(&engine, 5_000);
    for sql_text in [
      "CREATE FUNCTION cpu_sql_count() RETURNS bigint LANGUAGE sql AS $$ \
       SELECT count(*) FROM generate_series(1, 200000) AS t(i) $$",
      "CREATE FUNCTION cpu_cursor() RETURNS bigint LANGUAGE plpgsql AS $$ \
       DECLARE \
         r bigint; \
         total bigint := 0; \
       BEGIN \
         FOR r IN SELECT i FROM generate_series(1, 200000) AS t(i) LOOP \
           total := total + r; \
         END LOOP; \
         RETURN total; \
       END $$",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    set_limit(&engine, 1);
    for sql_text in ["SELECT cpu_sql_count()", "SELECT cpu_cursor()"] {
      expect_cpu_error(&mut session, sql_text, budget, &token).await?;
    }
    set_limit(&engine, 5_000);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn spi_count_fn(
  _args: &[OwnedDatum],
  host: &mut dyn PluginHost,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  let out = host.exec_sql("SELECT count(*) FROM cpu_spi_t", true, 0)?;
  let value = out
    .row_li
    .first()
    .and_then(|row| row.value_li.first())
    .cloned();
  Ok(match value {
    Some(value) => value,
    None => OwnedDatum::Null,
  })
}

thread_local! {
  /// Cancellation source the test probe extension aborts when called.
  static TEST_ABORT_SOURCE: RefCell<Option<Rc<AbortSource>>> = const { RefCell::new(None) };
  /// Invocation count of the SPI cancellation probe for one statement.
  static SPI_CANCEL_CALL: Cell<u32> = const { Cell::new(0) };
}

fn abort_probe_fn(
  _args: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  TEST_ABORT_SOURCE.with(|slot| {
    if let Some(source) = slot.borrow().as_ref() {
      source.abort();
    }
  });
  Ok(OwnedDatum::Int4(0))
}

fn spi_cancel_count_fn(
  _args: &[OwnedDatum],
  host: &mut dyn PluginHost,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  let call = SPI_CANCEL_CALL.with(|cnt| {
    let next = cnt.get().saturating_add(1);
    cnt.set(next);
    next
  });
  if call > 1 {
    TEST_ABORT_SOURCE.with(|slot| {
      if let Some(source) = slot.borrow().as_ref() {
        source.abort();
      }
    });
  }
  let out = host.exec_sql("SELECT count(*) FROM cpu_spi_t WHERE i > 0", true, 0)?;
  let value = out
    .row_li
    .first()
    .and_then(|row| row.value_li.first())
    .cloned();
  Ok(match value {
    Some(value) => value,
    None => OwnedDatum::Null,
  })
}

fn spi_loop_fn(
  _args: &[OwnedDatum],
  host: &mut dyn PluginHost,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  let mut total = 0i64;
  for _ in 0..200 {
    let out = host.exec_sql("SELECT count(*) FROM cpu_spi_t WHERE i > 0", true, 0)?;
    if let Some(row) = out.row_li.first()
      && let Some(OwnedDatum::Int8(value)) = row.value_li.first()
    {
      total = total.saturating_add(*value);
    }
  }
  Ok(OwnedDatum::Int8(total))
}

#[derive(Clone, Default)]
struct CpuSpiPlugin;

impl PgPlugin for CpuSpiPlugin {
  fn spec(&self) -> PluginSpec {
    PluginSpec::new(PluginManifest::simple(
      "cpu_spi_ext",
      "1.0",
      "SPI CPU checkpoint probe",
    ))
    .with_func_li(vec![
      PluginFuncDef::scalar_fn("cpu_spi_count", Vec::new(), SqlType::Int8, spi_count_fn)
        .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "cpu_spi_cancel_count",
        Vec::new(),
        SqlType::Int8,
        spi_cancel_count_fn,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn("cpu_spi_loop", Vec::new(), SqlType::Int8, spi_loop_fn)
        .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn("abort_probe", Vec::new(), SqlType::Int4, abort_probe_fn)
        .with_volatility(PluginVolatility::Volatile),
    ])
  }
}

#[test]
fn warm_spi_execute_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine.apply_plugin_set(&PluginSet::new().with_plugin(CpuSpiPlugin))?;
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    set_limit(&engine, 5_000);
    for sql_text in [
      "CREATE TABLE cpu_spi_t (i bigint)",
      "INSERT INTO cpu_spi_t SELECT i FROM generate_series(1, 50000) AS t(i)",
      "CREATE EXTENSION cpu_spi_ext",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    // Warm the SPI relation cache so the limited call runs the synchronous scan.
    run_sql(&mut session, "SELECT cpu_spi_count()", budget, &token).await?;
    set_limit(&engine, 1);
    expect_cpu_error(&mut session, "SELECT cpu_spi_count()", budget, &token).await?;
    set_limit(&engine, 5_000);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn security_definer_nested_call_keeps_the_budget() -> TestResult {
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
    set_limit(&engine, 5_000);
    for sql_text in [
      "CREATE ROLE bob",
      "CREATE FUNCTION cpu_inner() RETURNS bigint LANGUAGE sql AS $$ \
       SELECT count(*) FROM generate_series(1, 50000) AS t(i) $$",
      "CREATE FUNCTION cpu_definer() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER AS $$ \
       BEGIN RETURN cpu_inner(); END $$",
      "GRANT EXECUTE ON FUNCTION cpu_definer() TO bob",
      "SET ROLE bob",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    let rows = encoded::run_row_li(&mut session, "SELECT cpu_definer()").await?;
    assert_eq!(rows, [vec![Some(b"50000".to_vec())]]);
    set_limit(&engine, 1);
    expect_cpu_error(&mut session, "SELECT cpu_definer()", budget, &token).await?;
    set_limit(&engine, 5_000);
    run_sql(&mut session, "RESET ROLE", budget, &token).await?;
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn login_role_policy_survives_set_role() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let login = auth_lookup(org, db, role).identity;
    let login_org = login.org_id;
    let login_role = login.role_id;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), login);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    set_limit(&engine, 5_000);
    run_sql(&mut session, "CREATE ROLE bob", budget, &token).await?;
    run_sql(&mut session, "SET ROLE bob", budget, &token).await?;
    let group_limit = NonZeroU32::new(1_000).ok_or("login role limit")?;
    let group = Rc::new(Cell::new(group_limit));
    engine.cpu_policy().bind(login_org, login_role, Some(group));
    // The current role falls back to 1 ms; the binding on the login role wins.
    set_limit(&engine, 1);
    run_sql(
      &mut session,
      "SELECT sum(i) FROM generate_series(1, 50000) AS t(i)",
      budget,
      &token,
    )
    .await?;
    engine.cpu_policy().bind(login_org, login_role, None);
    set_limit(&engine, 5_000);
    run_sql(&mut session, "RESET ROLE", budget, &token).await?;
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn language_sql_udf_observes_cancel_and_statement_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine.apply_plugin_set(&PluginSet::new().with_plugin(CpuSpiPlugin))?;
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    set_limit(&engine, 5_000);
    for sql_text in [
      "CREATE EXTENSION cpu_spi_ext",
      "CREATE FUNCTION cpu_sql_abort() RETURNS bigint LANGUAGE sql AS $$ \
       SELECT count(*) FROM generate_series(1, 50000) AS t(i) \
       WHERE abort_probe() = 0 $$",
      "CREATE FUNCTION cpu_sql_loop() RETURNS bigint LANGUAGE sql AS $$ \
       SELECT count(*) FROM generate_series(1, 10000000) AS t(i) \
       WHERE i > 0 $$",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    let cancel_source = Rc::new(AbortSource::new());
    let cancel_token = cancel_source.token();
    SPI_CANCEL_CALL.with(|cnt| cnt.set(0));
    TEST_ABORT_SOURCE.with(|slot| {
      *slot.borrow_mut() = Some(Rc::clone(&cancel_source));
    });
    let err = session
      .execute_simple("SELECT cpu_sql_abort()", budget, &cancel_token)
      .await
      .err()
      .ok_or("expected SQL UDF cancellation")?;
    TEST_ABORT_SOURCE.with(|slot| {
      *slot.borrow_mut() = None;
    });
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("canceling"), "{err:?}");

    let expired = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(25)), None, None);
    let err = session
      .execute_simple("SELECT cpu_sql_loop()", expired, &token)
      .await
      .err()
      .ok_or("expected SQL UDF statement timeout")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("timeout"), "{err:?}");
    set_limit(&engine, 5_000);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn spi_scan_observes_cancel_and_statement_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine.apply_plugin_set(&PluginSet::new().with_plugin(CpuSpiPlugin))?;
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    set_limit(&engine, 5_000);
    for sql_text in [
      "CREATE TABLE cpu_spi_t (i bigint)",
      "INSERT INTO cpu_spi_t SELECT i FROM generate_series(1, 50000) AS t(i)",
      "CREATE EXTENSION cpu_spi_ext",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    run_sql(&mut session, "SELECT cpu_spi_count()", budget, &token).await?;
    let cancel_source = Rc::new(AbortSource::new());
    let cancel_token = cancel_source.token();
    SPI_CANCEL_CALL.with(|cnt| cnt.set(0));
    TEST_ABORT_SOURCE.with(|slot| {
      *slot.borrow_mut() = Some(Rc::clone(&cancel_source));
    });
    let err = session
      .execute_simple("SELECT cpu_spi_cancel_count()", budget, &cancel_token)
      .await
      .err()
      .ok_or("expected SPI cancellation")?;
    TEST_ABORT_SOURCE.with(|slot| {
      *slot.borrow_mut() = None;
    });
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("canceling"), "{err:?}");

    let expired = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(25)), None, None);
    let err = session
      .execute_simple("SELECT cpu_spi_loop()", expired, &token)
      .await
      .err()
      .ok_or("expected SPI statement timeout")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("timeout"), "{err:?}");
    set_limit(&engine, 5_000);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cold_spi_load_observes_cpu_limit_and_cancel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine.apply_plugin_set(&PluginSet::new().with_plugin(CpuSpiPlugin))?;
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    set_limit(&engine, 5_000);
    for sql_text in [
      "CREATE TABLE cpu_spi_t (i bigint)",
      "INSERT INTO cpu_spi_t SELECT i FROM generate_series(1, 50000) AS t(i)",
      "CREATE EXTENSION cpu_spi_ext",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    let cancel_source = Rc::new(AbortSource::new());
    let cancel_token = cancel_source.token();
    TEST_ABORT_SOURCE.with(|slot| {
      *slot.borrow_mut() = Some(Rc::clone(&cancel_source));
    });
    let err = session
      .execute_simple(
        "SELECT CASE WHEN abort_probe() = 0 THEN cpu_spi_count() ELSE 0 END",
        budget,
        &cancel_token,
      )
      .await
      .err()
      .ok_or("expected cold SPI load cancellation")?;
    TEST_ABORT_SOURCE.with(|slot| {
      *slot.borrow_mut() = None;
    });
    assert_eq!(err.sqlstate, "57014", "{err:?}");

    set_limit(&engine, 1);
    let err = session
      .execute_simple("SELECT cpu_spi_cancel_count()", budget, &token)
      .await
      .err()
      .ok_or("expected cold SPI load CPU limit")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    set_limit(&engine, 5_000);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn nested_plpgsql_calls_and_security_definer_observe_cpu_budget_and_cleanup() -> TestResult {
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
    set_limit(&engine, 5_000);
    for sql_text in [
      "CREATE ROLE bob",
      "CREATE FUNCTION pl_inner() RETURNS bigint LANGUAGE plpgsql AS $$ \
       BEGIN \
         RETURN (SELECT sum(i) FROM generate_series(1, 500000) AS t(i)); \
       END $$",
      "CREATE FUNCTION pl_outer() RETURNS bigint LANGUAGE plpgsql AS $$ \
       BEGIN RETURN pl_inner(); END $$",
      "CREATE FUNCTION pl_definer() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER AS $$ \
       BEGIN RETURN pl_inner(); END $$",
      "CREATE FUNCTION sql_mid() RETURNS bigint LANGUAGE sql AS $$ SELECT pl_inner() $$",
      "CREATE FUNCTION pl_via_sql() RETURNS bigint LANGUAGE plpgsql AS $$ \
       BEGIN RETURN sql_mid(); END $$",
      "GRANT EXECUTE ON FUNCTION pl_definer() TO bob",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }

    let rows = encoded::run_row_li(&mut session, "SELECT pl_outer()").await?;
    assert_eq!(rows, [vec![Some(b"125000250000".to_vec())]]);
    let via_sql = encoded::run_row_li(&mut session, "SELECT pl_via_sql()").await?;
    assert_eq!(via_sql, [vec![Some(b"125000250000".to_vec())]]);

    set_limit(&engine, 1);
    expect_cpu_error(&mut session, "SELECT pl_outer()", budget, &token).await?;
    set_limit(&engine, 5_000);
    run_sql(&mut session, "SELECT 1", budget, &token).await?;

    run_sql(&mut session, "SET ROLE bob", budget, &token).await?;
    let def_rows = encoded::run_row_li(&mut session, "SELECT pl_definer()").await?;
    assert_eq!(def_rows, [vec![Some(b"125000250000".to_vec())]]);

    set_limit(&engine, 1);
    expect_cpu_error(&mut session, "SELECT pl_definer()", budget, &token).await?;
    set_limit(&engine, 5_000);
    let who = encoded::run_row_li(&mut session, "SELECT current_user").await?;
    assert_eq!(who, [vec![Some(b"bob".to_vec())]]);

    run_sql(&mut session, "RESET ROLE", budget, &token).await?;
    for sql_text in [
      "REVOKE EXECUTE ON FUNCTION pl_definer() FROM PUBLIC",
      "REVOKE EXECUTE ON FUNCTION pl_definer() FROM bob",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    run_sql(&mut session, "SET ROLE bob", budget, &token).await?;
    let err = session
      .execute_simple("SELECT pl_definer()", budget, &token)
      .await
      .err()
      .ok_or("expected 42501 after REVOKE EXECUTE")?;
    assert_eq!(err.sqlstate, "42501", "{err:?}");
    run_sql(&mut session, "RESET ROLE", budget, &token).await?;

    for sql_text in [
      "CREATE SCHEMA s1",
      "CREATE SCHEMA s2",
      "CREATE FUNCTION s1.pick() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 101; END $$",
      "CREATE FUNCTION s2.pick() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 202; END $$",
      "CREATE FUNCTION caller_pick() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN pick(); END $$",
      "SET search_path = s1",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    let r1 = encoded::run_row_li(&mut session, "SELECT public.caller_pick()").await?;
    assert_eq!(r1, [vec![Some(b"101".to_vec())]]);
    run_sql(&mut session, "SET search_path = s2", budget, &token).await?;
    let r2 = encoded::run_row_li(&mut session, "SELECT public.caller_pick()").await?;
    assert_eq!(r2, [vec![Some(b"202".to_vec())]]);
    run_sql(&mut session, "SET search_path = public", budget, &token).await?;

    run_sql(
      &mut session,
      "CREATE FUNCTION rec_pl(n int) RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         IF n <= 0 THEN RETURN 0; END IF; \
         RETURN rec_pl(n - 1) + 1; \
       END $$",
      budget,
      &token,
    )
    .await?;
    let rec_ok = encoded::run_row_li(&mut session, "SELECT rec_pl(8)").await?;
    assert_eq!(rec_ok, [vec![Some(b"8".to_vec())]]);
    let rec_err = session
      .execute_simple("SELECT rec_pl(300)", budget, &token)
      .await
      .err()
      .ok_or("expected 54001 for deep PL/pgSQL recursion")?;
    assert_eq!(rec_err.sqlstate, "54001", "{rec_err:?}");
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
