//! Regression coverage for the r4e2a1 security, concurrency and SPI fixes:
//! - A failing `SECURITY DEFINER` trigger restores the invoker identity
//!   through the RAII guard and unmounts its transition-table aliases
//! - A plain role cannot widen its own role attributes with `ALTER ROLE self`
//! - Nested `LANGUAGE sql` routines persist `set_config` into the real session
//! - Concurrent SQL SRF statements never share a depth counter, so overlapping
//!   fibers cannot fabricate a `54001` recursion failure
//! - Synchronous SPI rejects writes, serves its replayed relation load, and a
//!   `nextval` inside an SPI-replayed statement is consumed exactly once
//! - `pg_sleep` stays inside the statement deadline domain

use core::mem::take;
use std::{
  cell::RefCell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_plugin::{
  PgPlugin, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginSetBuf,
};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::{
  EngineId, OwnedDatum as AnydbSpiTypeOwnedDatum, SqlType as AnydbSpiTypeSqlType,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::BuildMock as _;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Shared completion sink of the concurrent SRF fibers.
type SrfOutcomes = Rc<RefCell<Vec<Result<String, String>>>>;

/// Unwraps one statement result into a test error.
fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

/// Runs one statement batch and fails the test on error.
async fn run(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  batch: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = sql(
    session
      .execute_simple(batch, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

/// Runs one statement expected to fail and returns its `SQLSTATE`.
async fn fail_state(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<String, Box<dyn error::Error>> {
  fail_message(session, text).await.map(|(state, _)| state)
}

/// Runs one statement expected to fail and returns its `SQLSTATE` and message.
async fn fail_message(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<(String, String), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected failure: {text}").into()),
    Err(diag) => Ok((diag.sqlstate.to_owned(), diag.message.to_string())),
  }
}

/// Returns the first cell of one query as UTF-8 text.
async fn cell(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let ExecOutput::RowSet(batch) = out.pop().ok_or("no statement output")? else {
    return Err("statement returned no row set".into());
  };
  let row = batch.row_li.first().ok_or("query returned no row")?;
  let val = row.first().ok_or("query returned no column")?;
  Ok(
    val
      .as_deref()
      .map(|raw| String::from_utf8_lossy(raw).into_owned())
      .unwrap_or_default(),
  )
}

/// Resolves one plain login of the seeded org through the auth plane.
async fn login_as(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
  org: &str,
  role: &str,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let auth = PgOrgAuth::new(Rc::clone(engine), Some(org));
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: "acme_db",
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  };
  let abort = AbortSource::new();
  let lookup = auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map_err(|err| format!("login {role}: {err:?}"))?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), lookup.identity))
}

/// Admin session and engine of one seeded simulator instance.
struct Suite {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  admin: EmbedSqlSession<ScopedMemKvStore>,
}

async fn build_suite(plugin: bool) -> Result<Suite, Box<dyn error::Error>> {
  let builder = AnyDbBuilder::new(AnyDbConfig::default());
  let instance = if plugin {
    builder
      .with_auto_plugin(SpiProbePlugin)
      .build_mock()
      .await?
  } else {
    builder.build_mock().await?
  };
  let engine = instance.engine_handle();
  let (org_meta, db_meta, role_meta) = engine
    .seed("acme", "acme_db", "anydb", TimeoutCeiling::default())
    .await
    .map_err(|err| format!("seed: {err:?}"))?;
  let auth = try_auth_lookup(org_meta, db_meta, role_meta)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  Ok(Suite {
    engine: Rc::clone(&engine),
    admin: EmbedSqlSession::new(engine, auth),
  })
}

/// Probe extension of the SPI suite: every function drives a synchronous
/// `SPI_execute` against a relation the surrounding statement never names.
#[derive(Clone, Default)]
struct SpiProbePlugin;

fn spi_read_fn<H: PluginHost + ?Sized>(
  _args: &[anydb_spi_type::Datum<'_>],
  ctx: &mut H,
) -> anydb_spi_plugin::PluginResult<anydb_spi_type::OwnedDatum> {
  let out = ctx.exec_sql("SELECT count(*) FROM r4_spi_t", true, 0)?;
  Ok(
    out
      .row_li
      .first()
      .and_then(|row| row.value_li.first().cloned())
      .unwrap_or(AnydbSpiTypeOwnedDatum::Int8(0)),
  )
}

fn spi_write_ro_fn<H: PluginHost + ?Sized>(
  _args: &[anydb_spi_type::Datum<'_>],
  ctx: &mut H,
) -> anydb_spi_plugin::PluginResult<anydb_spi_type::OwnedDatum> {
  ctx.exec_sql("INSERT INTO r4_spi_t VALUES (99)", true, 0)?;
  Ok(AnydbSpiTypeOwnedDatum::Int8(0))
}

fn spi_write_rw_fn<H: PluginHost + ?Sized>(
  _args: &[anydb_spi_type::Datum<'_>],
  ctx: &mut H,
) -> anydb_spi_plugin::PluginResult<anydb_spi_type::OwnedDatum> {
  ctx.exec_sql("INSERT INTO r4_spi_t VALUES (99)", false, 0)?;
  Ok(AnydbSpiTypeOwnedDatum::Int8(0))
}

fn spi_explain_insert_fn<H: PluginHost + ?Sized>(
  _args: &[anydb_spi_type::Datum<'_>],
  ctx: &mut H,
) -> anydb_spi_plugin::PluginResult<anydb_spi_type::OwnedDatum> {
  ctx.exec_sql("EXPLAIN ANALYZE INSERT INTO r4_spi_t VALUES (99)", true, 0)?;
  Ok(AnydbSpiTypeOwnedDatum::Int8(0))
}

fn spi_echo_fn<H: PluginHost + ?Sized>(
  args: &[anydb_spi_type::Datum<'_>],
  _ctx: &mut H,
) -> anydb_spi_plugin::PluginResult<anydb_spi_type::OwnedDatum> {
  Ok(args.first().map_or(
    AnydbSpiTypeOwnedDatum::Null,
    anydb_spi_type::Datum::to_owned,
  ))
}

impl PgPlugin for SpiProbePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "r4_spi_probe",
      "1.0",
      "r4e2a1 synchronous SPI probe extension",
    );
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[
      SpiPluginFuncDef::static_scalar("r4_spi_read", &[], AnydbSpiTypeSqlType::Int8),
      SpiPluginFuncDef::static_scalar("r4_spi_write_ro", &[], AnydbSpiTypeSqlType::Int8),
      SpiPluginFuncDef::static_scalar("r4_spi_write_rw", &[], AnydbSpiTypeSqlType::Int8),
      SpiPluginFuncDef::static_scalar("r4_spi_explain_insert", &[], AnydbSpiTypeSqlType::Int8),
      SpiPluginFuncDef::static_scalar(
        "r4_spi_echo",
        &[AnydbSpiTypeSqlType::Int8],
        AnydbSpiTypeSqlType::Int8,
      ),
    ];
    FUNCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[anydb_spi_type::Datum<'_>],
    host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<AnydbSpiTypeOwnedDatum> {
    match name {
      "r4_spi_read" => spi_read_fn(arg_li, host),
      "r4_spi_write_ro" => spi_write_ro_fn(arg_li, host),
      "r4_spi_write_rw" => spi_write_rw_fn(arg_li, host),
      "r4_spi_explain_insert" => spi_explain_insert_fn(arg_li, host),
      "r4_spi_echo" => spi_echo_fn(arg_li, host),
      _ => Ok(AnydbSpiTypeOwnedDatum::Null),
    }
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[anydb_spi_type::Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> anydb_spi_plugin::PluginResult<()> {
    Ok(())
  }
}

#[test]
fn definer_trigger_failure_restores_invoker() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut suite = build_suite(false).await?;
    for stmt in [
      "CREATE ROLE r4_owner LOGIN PASSWORD 'p' NOSUPERUSER;",
      "CREATE ROLE r4_invoker LOGIN PASSWORD 'p' NOSUPERUSER;",
      "GRANT CONNECT ON DATABASE acme_db TO r4_owner, r4_invoker;",
      "CREATE SCHEMA r4_own;",
      "ALTER SCHEMA r4_own OWNER TO r4_owner;",
      "CREATE TABLE pub_t (id int8 PRIMARY KEY);",
      "CREATE TABLE pub_t2 (id int8 PRIMARY KEY);",
      "CREATE TABLE pub_t3 (id int8 PRIMARY KEY);",
      "GRANT INSERT ON TABLE pub_t3 TO r4_invoker;",
      "CREATE TABLE audit_log (who text);",
      "GRANT INSERT ON TABLE pub_t, pub_t2, pub_t3 TO r4_invoker;",
      "GRANT SELECT ON TABLE audit_log TO r4_owner, r4_invoker;",
      "GRANT INSERT ON TABLE audit_log TO r4_owner, r4_invoker;",
      "SET ROLE r4_owner;",
      "CREATE FUNCTION r4_own.trig_fail() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ \
       DECLARE who text; \
       BEGIN EXECUTE 'SELECT current_user' INTO who; \
       RAISE EXCEPTION 'definer=%', who; END $$;",
      "RESET ROLE;",
      "CREATE FUNCTION trig_who() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE who text; \
       BEGIN EXECUTE 'SELECT current_user' INTO who; \
       RAISE EXCEPTION 'invoker=%', who; END $$;",
      "CREATE FUNCTION st_fail() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ \
       BEGIN RAISE EXCEPTION 'statement boom'; END $$;",
      "GRANT EXECUTE ON FUNCTION r4_own.trig_fail() TO r4_invoker;",
      "GRANT EXECUTE ON FUNCTION trig_who() TO r4_invoker;",
      "GRANT EXECUTE ON FUNCTION st_fail() TO r4_invoker;",
      "CREATE TRIGGER row_fail BEFORE INSERT ON pub_t FOR EACH ROW \
       EXECUTE FUNCTION r4_own.trig_fail();",
      "CREATE TRIGGER row_who BEFORE INSERT ON pub_t3 FOR EACH ROW \
       EXECUTE FUNCTION trig_who();",
      "CREATE TRIGGER stmt_fail AFTER INSERT ON pub_t2 REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION st_fail();",
    ] {
      run(&mut suite.admin, stmt).await?;
    }
    let mut invoker = login_as(&suite.engine, "acme", "r4_invoker").await?;

    // The row trigger runs under the definer owner and reports that identity
    // through its exception; the statement must surface the failure.
    let (state, message) = fail_message(&mut invoker, "INSERT INTO pub_t VALUES (1);").await?;
    assert_eq!(state, "P0001", "trigger exception should abort the insert");
    assert!(
      message.contains("definer=r4_owner"),
      "the definer identity must be active inside the trigger body: {message}"
    );

    // RAII restore: the follow-up invoker statement must not leak the
    // definer identity into the plain invoker trigger.
    let (state, message) = fail_message(&mut invoker, "INSERT INTO pub_t3 VALUES (3);").await?;
    assert_eq!(state, "P0001");
    assert!(
      message.contains("invoker=r4_invoker"),
      "the invoker identity must be restored: {message}"
    );

    // The statement trigger mounts `new_rows` and fails inside the definer;
    // the transition alias must be unmounted even on the failure path.
    let state = fail_state(&mut invoker, "INSERT INTO pub_t2 VALUES (2);").await?;
    assert_eq!(state, "P0001");
    let state = fail_state(&mut invoker, "SELECT * FROM new_rows;").await?;
    assert_eq!(
      state, "42P01",
      "a failed transition mount must roll back its alias"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_role_self_attribute_is_denied() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut suite = build_suite(false).await?;
    for stmt in [
      "CREATE ROLE r4_plain LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;",
      "GRANT CONNECT ON DATABASE acme_db TO r4_plain;",
    ] {
      run(&mut suite.admin, stmt).await?;
    }
    let mut plain = login_as(&suite.engine, "acme", "r4_plain").await?;

    for attr in ["CREATEROLE", "CREATEDB", "REPLICATION", "NOLOGIN", "LOGIN"] {
      let state = fail_state(&mut plain, &format!("ALTER ROLE r4_plain {attr};")).await?;
      assert_eq!(state, "42501", "self grant of {attr} must be denied");
    }
    // Non-privilege self-maintenance stays available.
    run(&mut plain, "ALTER ROLE r4_plain PASSWORD 'p2';").await?;
    // The superuser keeps full control of the same role.
    run(&mut suite.admin, "ALTER ROLE r4_plain CREATEROLE;").await?;
    run(&mut suite.admin, "ALTER ROLE r4_plain NOCREATEROLE;").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn nested_sql_udf_persists_session_guc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut suite = build_suite(false).await?;
    for stmt in [
      "CREATE FUNCTION r4_guc_inner() RETURNS text LANGUAGE sql AS \
       $$ SELECT set_config('r4e2a1.guc', 'deep', false) $$;",
      "CREATE FUNCTION r4_guc_outer() RETURNS text LANGUAGE sql AS \
       $$ SELECT r4_guc_inner() $$;",
    ] {
      run(&mut suite.admin, stmt).await?;
    }
    let shown = cell(&mut suite.admin, "SELECT r4_guc_outer();").await?;
    assert_eq!(shown, "deep", "set_config reports the applied value");
    // A following statement of the same session observes the write, which
    // proves the nested body staged through the real session sink instead of
    // a discarded local buffer.
    let again = cell(&mut suite.admin, "SELECT current_setting('r4e2a1.guc');").await?;
    assert_eq!(again, "deep");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn concurrent_sql_srf_never_cross_poisons_depth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut suite = build_suite(false).await?;
    run(
      &mut suite.admin,
      "CREATE FUNCTION r4_gen(n int4) RETURNS SETOF int4 LANGUAGE sql AS \
       $$ SELECT * FROM generate_series(1, 200) $$;",
    )
    .await?;
    // Many concurrent fibers each evaluate SRF statements; a shared depth
    // counter would inflate across fibers and fabricate a `54001` failure.
    let outcomes: SrfOutcomes = Rc::default();
    let mut handle_li = Vec::new();
    for _ in 0..32 {
      let mut session = login_as(&suite.engine, "acme", "anydb").await?;
      let sink = Rc::clone(&outcomes);
      handle_li.push(hio::spawn_local(async move {
        let mut last = Ok(String::new());
        for _ in 0..4 {
          last = cell(&mut session, "SELECT count(*) FROM r4_gen(200);")
            .await
            .map_err(|err| err.to_string());
        }
        sink.borrow_mut().push(last);
      }));
    }
    for handle in handle_li {
      handle.await.map_err(|err| format!("task: {err:?}"))?;
    }
    let done = take(&mut *outcomes.borrow_mut());
    assert_eq!(done.len(), 32, "every concurrent fiber must finish");
    for out in done {
      let cnt = out.map_err(|err| -> Box<dyn error::Error> { err.into() })?;
      assert_eq!(cnt, "200", "concurrent SRF must not report a false 54001");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn mutually_recursive_table_srf_reports_54001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut suite = build_suite(false).await?;
    // `a` and `b` read each other through table-function SRF calls. The depth
    // must follow the nested routine bodies across await points; otherwise the
    // single statement recurses without any bound.
    for stmt in [
      "CREATE FUNCTION r4_rec_a() RETURNS SETOF int4 LANGUAGE sql AS $$ SELECT 1 $$;",
      "CREATE FUNCTION r4_rec_b() RETURNS SETOF int4 LANGUAGE sql AS $$ SELECT * FROM r4_rec_a() $$;",
      "CREATE OR REPLACE FUNCTION r4_rec_a() RETURNS SETOF int4 LANGUAGE sql AS \
       $$ SELECT * FROM r4_rec_b() $$;",
    ] {
      run(&mut suite.admin, stmt).await?;
    }
    let state = fail_state(&mut suite.admin, "SELECT * FROM r4_rec_a();").await?;
    assert_eq!(
      state, "54001",
      "mutual table-reading SQL SRFs must stop at the recursion limit"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn spi_rejects_write_and_consumes_nextval_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut suite = build_suite(true).await?;
    run(
      &mut suite.admin,
      "CREATE TABLE r4_spi_t (id int8 PRIMARY KEY); \
       INSERT INTO r4_spi_t VALUES (1), (2), (3); \
       CREATE SEQUENCE r4_seq;",
    )
    .await?;

    // Read-only SPI across a relation the statement does not name: the first
    // attempt records the relation, the replay serves the real count.
    let cnt = cell(&mut suite.admin, "SELECT r4_spi_read();").await?;
    assert_eq!(cnt, "3", "SPI relation replay must serve the real rows");

    // A read-only call must never stage a write.
    let state = fail_state(&mut suite.admin, "SELECT r4_spi_write_ro();").await?;
    assert_eq!(state, "25006", "read-only SPI write must be rejected");
    // Neither may a write-capable call through the synchronous cache.
    let state = fail_state(&mut suite.admin, "SELECT r4_spi_write_rw();").await?;
    assert_eq!(state, "0A000", "synchronous SPI cannot execute INSERT");
    // An `EXPLAIN ANALYZE` whose inner plan writes is still a write.
    let state = fail_state(&mut suite.admin, "SELECT r4_spi_explain_insert();").await?;
    assert_eq!(
      state, "25006",
      "read-only SPI must reject an explained writing statement"
    );

    // `nextval` feeding an SPI-replayed statement is consumed exactly once:
    // the echoed value and the next sequence value must be adjacent.
    let first = cell(&mut suite.admin, "SELECT nextval('r4_seq');").await?;
    let first: i64 = first.parse().map_err(|err| format!("bad lsn: {err}"))?;
    let echoed = cell(&mut suite.admin, "SELECT r4_spi_echo(nextval('r4_seq'));").await?;
    let echoed: i64 = echoed.parse().map_err(|err| format!("bad echo: {err}"))?;
    assert_eq!(
      echoed,
      first + 1,
      "the replay must reuse the reserved value"
    );
    let third = cell(&mut suite.admin, "SELECT nextval('r4_seq');").await?;
    let third: i64 = third.parse().map_err(|err| format!("bad lsn: {err}"))?;
    assert_eq!(
      third,
      echoed + 1,
      "no sequence value may be stolen by the SPI replay"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_sleep_is_interrupted_by_statement_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let suite = build_suite(false).await?;
    let mut session = login_as(&suite.engine, "acme", "anydb").await?;
    // Without a deadline the sleep terminates on its own instead of hanging.
    run(&mut session, "SELECT pg_sleep(30);").await?;
    // An exhausted statement deadline interrupts the sleep with the matching
    // diagnostic: the sleep never outlives its statement.
    let budget = TimeoutBudget::new(Some(Instant::now() - Duration::from_millis(1)), None, None);
    let abort = AbortSource::new();
    let token = abort.token();
    let started = Instant::now();
    let outcome = session
      .execute_simple("SELECT pg_sleep(30);", budget, &token)
      .await;
    let elapsed = started.elapsed();
    let diag = outcome.err().ok_or("pg_sleep must honor the deadline")?;
    assert_eq!(
      diag.sqlstate, "57014",
      "statement timeout cancels the sleep"
    );
    assert!(
      elapsed < Duration::from_secs(5),
      "the sleep must end at the deadline, not after {elapsed:?}"
    );
    // The session stays usable after the timed-out sleep.
    run(&mut session, "SELECT 1;").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
