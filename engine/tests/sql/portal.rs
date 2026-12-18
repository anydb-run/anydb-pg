//! Extended-protocol portal limits and command/rowset separation.

use std::{error, rc::Rc};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbInstance, EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, SqlSessionSpi, TransactionStatus};
use anydb_plugin_spi::{PgPlugin, PluginFuncDef, PluginHost, PluginManifest, PluginSpec};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{support, support::BuildMock as _};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn spi_count_fn(
  _args: &[OwnedDatum],
  ctx: &mut dyn PluginHost,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  let out = ctx.exec_sql("SELECT count(*) FROM spi_items", true, 0)?;
  let val = out
    .row_li
    .first()
    .and_then(|row| row.value_li.first())
    .cloned()
    .unwrap_or(OwnedDatum::Int8(0));
  let cnt = match val {
    OwnedDatum::Int8(v) => v,
    OwnedDatum::Int4(v) => i64::from(v),
    _ => 0,
  };
  Ok(OwnedDatum::Int8(cnt))
}

#[derive(Clone, Default)]
struct PortalSpiPlugin;

impl PgPlugin for PortalSpiPlugin {
  fn spec(&self) -> PluginSpec {
    PluginSpec::new(PluginManifest::simple(
      "portal_spi_ext",
      "1.0",
      "Portal SPI test plugin",
    ))
    .with_func_li(vec![PluginFuncDef::scalar_fn(
      "portal_spi_cnt",
      Vec::new(),
      SqlType::Int8,
      spi_count_fn,
    )])
  }
}

#[test]
fn portal_stream_errors_and_extension_spi_keep_txn_clean() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::builder(AnyDbConfig::default())
      .with_auto_plugin(PortalSpiPlugin)
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);
    let token = AbortSource::new().token();

    sql(
      session
        .execute_simple(
          "CREATE TABLE spi_items (id int); INSERT INTO spi_items VALUES (1), (2), (3);",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;

    // Extension query via extended portal must use two-pass SpiCache reload.
    sql(
      session
        .parse(
          "s_spi",
          "SELECT portal_spi_cnt()",
          &[],
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_spi",
          stmt: "s_spi",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    match sql(
      session
        .execute_portal("p_spi", 0, TimeoutBudget::empty(), &token)
        .await,
    )? {
      ExecOutput::RowSet(b) => {
        assert_eq!(b.row_li[0][0], Some(b"3".as_slice()));
      }
      other => panic!("expected RowSet from extension portal, got {other:?}"),
    }

    // Autocommit finish_portal_stream failure (`pg_notify('', 'bad')`) must
    // discard the idle txn cleanly so the next autocommit statement works.
    sql(
      session
        .parse(
          "s_bad_notify",
          "SELECT pg_notify('', 'bad')",
          &[],
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_bad_auto",
          stmt: "s_bad_notify",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    assert!(
      session
        .execute_portal("p_bad_auto", 0, TimeoutBudget::empty(), &token)
        .await
        .is_err()
    );
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    sql(
      session
        .execute_simple("SELECT 1", TimeoutBudget::empty(), &token)
        .await,
    )?;

    // Explicit txn finish_portal_stream failure must mark FailedTransaction.
    sql(
      session
        .execute_simple("BEGIN", TimeoutBudget::empty(), &token)
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_bad_explicit",
          stmt: "s_bad_notify",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    assert!(
      session
        .execute_portal("p_bad_explicit", 0, TimeoutBudget::empty(), &token)
        .await
        .is_err()
    );
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    sql(
      session
        .execute_simple("ROLLBACK", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    // Binary parameter decode failure inside explicit BEGIN must mark FailedTransaction.
    sql(
      session
        .execute_simple("BEGIN", TimeoutBudget::empty(), &token)
        .await,
    )?;
    sql(
      session
        .parse(
          "s_param",
          "SELECT $1::int4",
          &[],
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_bad_param",
          stmt: "s_param",
          param_format_li: &[FormatCode::Binary],
          param_val_li: &[Some([1_u8, 2].as_slice())],
          result_format_li: &[],
        })
        .await,
    )?;
    let err = session
      .execute_portal("p_bad_param", 0, TimeoutBudget::empty(), &token)
      .await
      .err()
      .ok_or("expected integer decode failure")?;
    assert_eq!(err.sqlstate, "22023");
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    sql(
      session
        .execute_simple("ROLLBACK", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn zero_max_row_means_unlimited_not_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);
    sql(
      session
        .parse(
          "s",
          "SELECT 1 AS one",
          &[],
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    let abort = AbortSource::new();
    let out = sql(
      session
        .execute_portal("p", 0, TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    match out {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert!(!batch.suspended);
        assert_eq!(batch.col_li.len(), 1);
      }
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn command_after_select_does_not_reuse_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new();
    let token = abort.token();
    let first = sql(
      session
        .execute_simple("SELECT 1", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(matches!(first.as_slice(), [ExecOutput::RowSet(_)]));
    let second = sql(
      session
        .execute_simple("SET search_path = public", TimeoutBudget::empty(), &token)
        .await,
    )?;
    match second.as_slice() {
      [ExecOutput::Command { cmd_tag }] => assert_eq!(cmd_tag, "SET"),
      other => panic!("expected a command, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn portal_streams_incrementally_and_sync_respects_explicit_txn() -> TestResult {
  use anydb_pg_proto::TransactionStatus;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new();
    let token = abort.token();

    // Create source rows, then stream 5 rows 2-at-a-time through a portal.
    sql(
      session
        .execute_simple(
          "CREATE TABLE p_items (id int8 PRIMARY KEY); INSERT INTO p_items VALUES (1),(2),(3),(4),(5);",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;

    sql(session.execute_simple("BEGIN", TimeoutBudget::empty(), &token).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);

    sql(
      session
        .parse(
          "s_stream",
          "SELECT id FROM p_items ORDER BY id",
          &[],
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_stream",
          stmt: "s_stream",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;

    let batch1 = sql(
      session
        .execute_portal("p_stream", 2, TimeoutBudget::empty(), &token)
        .await,
    )?;
    match batch1 {
      ExecOutput::RowSet(b) => {
        assert_eq!(b.row_li.len(), 2);
        assert!(b.suspended, "first 2-row fetch must suspend the portal");
      }
      other => panic!("expected first suspended RowSet, got {other:?}"),
    }

    // Explicit `BEGIN` transaction survives `sync(true)` / `sync(false)`.
    sql(session.sync(false).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);

    let batch2 = sql(
      session
        .execute_portal("p_stream", 2, TimeoutBudget::empty(), &token)
        .await,
    )?;
    match batch2 {
      ExecOutput::RowSet(b) => {
        assert_eq!(b.row_li.len(), 2);
        assert!(b.suspended, "second 2-row fetch must suspend with 1 row left");
      }
      other => panic!("expected second suspended RowSet, got {other:?}"),
    }

    let batch3 = sql(
      session
        .execute_portal("p_stream", 2, TimeoutBudget::empty(), &token)
        .await,
    )?;
    match batch3 {
      ExecOutput::RowSet(b) => {
        assert_eq!(b.row_li.len(), 1);
        assert!(!b.suspended, "final 1-row fetch must complete the portal");
      }
      other => panic!("expected final RowSet, got {other:?}"),
    }

    sql(session.execute_simple("COMMIT", TimeoutBudget::empty(), &token).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    // Implicit pipeline batch: `sync(false)` rolls back uncommitted DML and clears portal.
    sql(session.begin_simple_batch(TimeoutBudget::empty(), &token).await)?;
    sql(
      session
        .execute_simple("INSERT INTO p_items VALUES (99)", TimeoutBudget::empty(), &token)
        .await,
    )?;
    sql(session.sync(false).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    let verify = sql(
      session
        .execute_simple("SELECT count(*) FROM p_items", TimeoutBudget::empty(), &token)
        .await,
    )?;
    match verify.as_slice() {
      [ExecOutput::RowSet(b)] => {
        assert_eq!(b.row_li[0][0], Some(b"5".as_slice()));
      }
      other => panic!("expected count rowset, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
