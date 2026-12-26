//! r7a2c: row-expression statement state and execution-scoped ambient checkpoints.

use core::cell::RefCell;
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling, TimeoutKind};
use anydb_exec::SyncCheckpoint;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi, TransactionStatus};
use anydb_plugin_core::{PluginSet, plugin_err};
use anydb_spi_plugin::{
  PgPlugin, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginSetBuf,
  PluginVolatility,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

thread_local! {
  /// Cancellation source aborted by the row-expression probe extension.
  static ROW_ABORT_SOURCE: RefCell<Option<Rc<AbortSource>>> = const { RefCell::new(None) };
}

fn set_abort_source(source: Option<Rc<AbortSource>>) {
  ROW_ABORT_SOURCE.with(|slot| *slot.borrow_mut() = source);
}

fn row_abort_probe<H: PluginHost + ?Sized>(
  _args: &[Datum<'_>],
  _host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  ROW_ABORT_SOURCE.with(|slot| {
    if let Some(source) = slot.borrow().as_ref() {
      source.abort();
    }
  });
  Ok(OwnedDatum::Int4(0))
}

fn row_plugin_spin<H: PluginHost + ?Sized>(
  _args: &[Datum<'_>],
  host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  ROW_ABORT_SOURCE.with(|slot| {
    if let Some(source) = slot.borrow().as_ref() {
      source.abort();
    }
  });
  let mut step = 0u64;
  while step < 5_000_000 {
    if host.is_aborted() {
      let msg = if host.abort_token().is_aborted() {
        "canceling statement due to user request"
      } else {
        "canceling statement due to statement timeout"
      };
      return Err(plugin_err("57014", msg));
    }
    step = step.saturating_add(1);
  }
  Ok(OwnedDatum::Int8(1))
}

#[derive(Clone, Default)]
struct RowProbePlugin;

impl PgPlugin for RowProbePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "row_probe_ext",
      "1.0",
      "Row-expression cancellation and timeout probe",
    );
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[
      SpiPluginFuncDef::static_scalar("row_abort_probe", &[], SqlType::Int4)
        .with_volatility(PluginVolatility::Volatile),
      SpiPluginFuncDef::static_scalar("row_plugin_spin", &[], SqlType::Int8)
        .with_volatility(PluginVolatility::Volatile),
    ];
    FUNCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    match name {
      "row_abort_probe" => row_abort_probe(arg_li, host),
      "row_plugin_spin" => row_plugin_spin(arg_li, host),
      _ => Ok(OwnedDatum::Null),
    }
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> anydb_spi_plugin::PluginResult<()> {
    Ok(())
  }
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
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

fn expired_budget() -> TimeoutBudget {
  let past = Instant::now() - Duration::from_millis(1);
  TimeoutBudget::new(Some(past), None, None)
}

fn soon_budget() -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(25)), None, None)
}

#[test]
fn row_expressions_observe_cancel_and_statement_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine.apply_plugin_set(&PluginSet::new().with_plugin(RowProbePlugin))?;
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    for sql_text in [
      "CREATE EXTENSION row_probe_ext",
      "CREATE FUNCTION row_noop() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN RETURN NEW; END $$",
      "CREATE FUNCTION row_sql_spin() RETURNS bigint LANGUAGE sql AS $$ \
       SELECT count(*) FROM generate_series(1, 10000000) AS t(i) \
       WHERE row_abort_probe() = 0 $$",
      "CREATE TABLE row_def_sql (id bigint, v bigint DEFAULT row_sql_spin())",
      "CREATE TABLE row_chk_sql (v bigint CHECK (row_sql_spin() > 0))",
      "CREATE TABLE row_when_sql (v bigint)",
      "CREATE TRIGGER row_when_sql_tg BEFORE INSERT ON row_when_sql \
       FOR EACH ROW WHEN (row_sql_spin() > 0) EXECUTE FUNCTION row_noop()",
      "CREATE TABLE row_def_plug (id bigint, v bigint DEFAULT row_plugin_spin())",
      "CREATE TABLE row_chk_plug (v bigint CHECK (row_plugin_spin() > 0))",
      "CREATE TABLE row_when_plug (v bigint)",
      "CREATE TRIGGER row_when_plug_tg BEFORE INSERT ON row_when_plug \
       FOR EACH ROW WHEN (row_plugin_spin() > 0) EXECUTE FUNCTION row_noop()",
      "CREATE TABLE row_gen_sql (id bigint, base bigint, \
       v bigint GENERATED ALWAYS AS (CASE WHEN base > 100 \
       THEN base + row_sql_spin() ELSE base END) STORED)",
      "CREATE TABLE row_gen_plug (id bigint, base bigint, \
       v bigint GENERATED ALWAYS AS (CASE WHEN base > 100 \
       THEN base + row_plugin_spin() ELSE base END) STORED)",
      "INSERT INTO row_gen_sql (id, base) VALUES (1, 1)",
      "INSERT INTO row_gen_plug (id, base) VALUES (1, 1)",
    ] {
      run_sql(&mut session, sql_text, budget, &token).await?;
    }
    let case_li = [
      "INSERT INTO row_def_sql (id) VALUES (1)",
      "INSERT INTO row_chk_sql VALUES (1)",
      "INSERT INTO row_when_sql VALUES (1)",
      "INSERT INTO row_def_plug (id) VALUES (1)",
      "INSERT INTO row_chk_plug VALUES (1)",
      "INSERT INTO row_when_plug VALUES (1)",
      "INSERT INTO row_gen_sql (id, base) VALUES (101, 200)",
      "UPDATE row_gen_sql SET base = 200 WHERE id = 1",
      "INSERT INTO row_gen_plug (id, base) VALUES (101, 200)",
      "UPDATE row_gen_plug SET base = 200 WHERE id = 1",
    ];
    for sql_text in case_li {
      let cancel_source = Rc::new(AbortSource::new());
      let cancel_token = cancel_source.token();
      set_abort_source(Some(Rc::clone(&cancel_source)));
      let err = session
        .execute_simple(sql_text, budget, &cancel_token)
        .await
        .err()
        .ok_or_else(|| format!("expected cancellation for: {sql_text}"))?;
      set_abort_source(None);
      assert_eq!(err.sqlstate, "57014", "{sql_text}: {err:?}");
      assert_eq!(
        err.message, "canceling statement due to user request",
        "{sql_text}: {err:?}"
      );
      assert!(
        cancel_token.is_aborted(),
        "{sql_text}: token was not aborted"
      );

      let err = session
        .execute_simple(sql_text, soon_budget(), &token)
        .await
        .err()
        .ok_or_else(|| format!("expected statement timeout for: {sql_text}"))?;
      assert_eq!(err.sqlstate, "57014", "{sql_text}: {err:?}");
      assert_eq!(
        err.message,
        TimeoutKind::Statement.message(),
        "{sql_text}: {err:?}"
      );

      let err = session
        .execute_simple(sql_text, expired_budget(), &token)
        .await
        .err()
        .ok_or_else(|| format!("expected expired budget for: {sql_text}"))?;
      assert_eq!(err.sqlstate, "57014", "{sql_text}: {err:?}");
      assert_eq!(
        err.message,
        TimeoutKind::Statement.message(),
        "{sql_text}: {err:?}"
      );
    }
    run_sql(&mut session, "SELECT 1", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

async fn setup_ambient_tables(
  _engine: &Rc<anydb_pg_engine::EngineCtx<ScopedMemKvStore>>,
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  token: &AbortToken,
) -> TestResult {
  let budget = TimeoutBudget::empty();
  for sql_text in [
    "CREATE TABLE ambient_src (id int8)",
    "INSERT INTO ambient_src VALUES (1),(2),(3),(4),(5)",
    "CREATE FUNCTION ambient_default_value() RETURNS bigint LANGUAGE sql AS $$ SELECT 42 $$",
    "CREATE TABLE ambient_target (id int8, v bigint DEFAULT ambient_default_value())",
    "CREATE FUNCTION ambient_stmt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
     BEGIN PERFORM ambient_default_value(); RETURN NULL; END $$",
    "CREATE TRIGGER ambient_target_stmt BEFORE INSERT ON ambient_target \
     FOR EACH STATEMENT EXECUTE FUNCTION ambient_stmt_trg()",
  ] {
    run_sql(session, sql_text, budget, token).await?;
  }
  Ok(())
}

async fn suspend_portal(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  portal: &str,
  token: &AbortToken,
) -> TestResult {
  let budget = TimeoutBudget::empty();
  session
    .parse(
      portal,
      "SELECT id FROM ambient_src ORDER BY id",
      &[],
      budget,
      token,
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  session
    .bind(BindReq {
      portal,
      stmt: portal,
      param_format_li: &[],
      param_val_li: &[],
      result_format_li: &[],
    })
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let out = session
    .execute_portal(portal, 1, budget, token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  match out {
    ExecOutput::RowSet(batch) => {
      assert_eq!(batch.row_li.len(), 1);
      assert!(batch.suspended, "portal must suspend after one row");
    }
    other => return Err(format!("expected suspended rowset, got {other:?}").into()),
  }
  Ok(())
}

#[test]
fn suspended_portal_leaves_no_ambient_into_insert_default_and_trigger() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let portal_source = AbortSource::new();
    let portal_token = portal_source.token();
    let setup_source = AbortSource::new();
    setup_ambient_tables(&engine, &mut session, &setup_source.token()).await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    run_sql(&mut session, "BEGIN", budget, &token).await?;
    suspend_portal(&mut session, "ambient_portal", &portal_token).await?;
    assert!(
      SyncCheckpoint::current().is_none(),
      "a suspended portal must not keep its checkpoint published"
    );
    portal_source.abort();
    run_sql(
      &mut session,
      "INSERT INTO ambient_target (id) VALUES (1)",
      budget,
      &token,
    )
    .await?;
    assert!(SyncCheckpoint::current().is_none());
    let next = session
      .execute_portal("ambient_portal", 2, budget, &token)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    match next {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 2);
        assert!(batch.suspended, "portal must still suspend after two rows");
      }
      other => return Err(format!("expected resumed rowset, got {other:?}").into()),
    }
    assert!(SyncCheckpoint::current().is_none());
    let tail = session
      .execute_portal("ambient_portal", 0, budget, &token)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    match tail {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 2);
        assert!(!batch.suspended, "final fetch must complete the portal");
      }
      other => return Err(format!("expected tail rowset, got {other:?}").into()),
    }
    match session
      .execute_simple("SELECT v FROM ambient_target", budget, &token)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?
      .as_slice()
    {
      [ExecOutput::RowSet(batch)] => {
        assert_eq!(batch.row_li.len(), 1);
        assert_eq!(batch.row_li[0][0], Some(b"42".as_slice()));
      }
      other => return Err(format!("expected rowset, got {other:?}").into()),
    }
    run_sql(&mut session, "COMMIT", budget, &token).await?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn interleaved_sessions_keep_their_own_ambient_checkpoint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let setup_source = AbortSource::new();
    setup_ambient_tables(&engine, &mut session_a, &setup_source.token()).await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    let portal_source = AbortSource::new();
    run_sql(&mut session_a, "BEGIN", budget, &token).await?;
    suspend_portal(&mut session_a, "ambient_portal", &portal_source.token()).await?;
    assert!(SyncCheckpoint::current().is_none());

    let b_source = AbortSource::new();
    let b_token = b_source.token();
    run_sql(
      &mut session_b,
      "INSERT INTO ambient_target (id) VALUES (1)",
      budget,
      &b_token,
    )
    .await?;
    assert!(SyncCheckpoint::current().is_none());

    let b_cancel = AbortSource::new();
    b_cancel.abort();
    let err = session_b
      .execute_simple(
        "INSERT INTO ambient_target (id) VALUES (2)",
        budget,
        &b_cancel.token(),
      )
      .await
      .err()
      .ok_or("session B must observe its own cancellation")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");

    portal_source.abort();
    run_sql(
      &mut session_a,
      "INSERT INTO ambient_target (id) VALUES (3)",
      budget,
      &token,
    )
    .await?;
    run_sql(&mut session_a, "COMMIT", budget, &token).await?;
    run_sql(&mut session_b, "SELECT 1", budget, &b_token).await?;
    assert!(SyncCheckpoint::current().is_none());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn resumed_portal_publishes_its_new_statement_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let setup_source = AbortSource::new();
    setup_ambient_tables(&engine, &mut session, &setup_source.token()).await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    let portal_source = AbortSource::new();
    run_sql(&mut session, "BEGIN", budget, &token).await?;
    suspend_portal(&mut session, "resume_portal", &portal_source.token()).await?;
    assert!(SyncCheckpoint::current().is_none());
    let err = session
      .execute_portal("resume_portal", 1, expired_budget(), &token)
      .await
      .err()
      .ok_or("expected resumed portal to observe its new deadline")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("timeout"), "{err:?}");
    assert!(SyncCheckpoint::current().is_none());
    run_sql(&mut session, "ROLLBACK", budget, &token).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn row_expr_like_and_ilike_handle_utf8_empty_null_and_trailing_escape() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity);
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    run_sql(
      &mut session,
      "CREATE TABLE row_like_t (id int8 PRIMARY KEY, v text CHECK (v LIKE '中_示例%' AND v ILIKE '中%EXAMPLE'))",
      budget,
      &token,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO row_like_t VALUES (1, '中文示例example'), (2, NULL)",
      budget,
      &token,
    )
    .await?;
    let check_miss = session
      .execute_simple("INSERT INTO row_like_t VALUES (3, '')", budget, &token)
      .await
      .err()
      .ok_or("empty string must fail CHECK LIKE")?;
    assert_eq!(check_miss.sqlstate, "23514");

    run_sql(
      &mut session,
      "CREATE TABLE row_like_bad (v text CHECK (v LIKE 'abc\\'))",
      budget,
      &token,
    )
    .await?;
    let bad_escape = session
      .execute_simple("INSERT INTO row_like_bad VALUES ('abc')", budget, &token)
      .await
      .err()
      .ok_or("trailing escape in CHECK LIKE must fail")?;
    assert_eq!(bad_escape.sqlstate, "22023");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
