//! `DISCARD` sequence state and `DEALLOCATE` isolation between SQL and extended-protocol statements.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn seed_session(
  org_name: &str,
  db_name: &str,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed(org_name, db_name, "postgres", TimeoutCeiling::default())
    .await?;
  Ok(EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  ))
}

#[test]
fn discard_all_and_sequences_clear_session_sequence_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = seed_session("ds_org", "ds_db").await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();

    assert!(sess.can_dehydrate());
    sess
      .execute_simple(
        "CREATE SEQUENCE seq_u; SELECT nextval('seq_u');",
        budget,
        &token,
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert!(
      !sess.can_dehydrate(),
      "nextval must pin session sequence state"
    );

    sess
      .execute_simple("DISCARD SEQUENCES", budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert!(
      sess.can_dehydrate(),
      "DISCARD SEQUENCES must clear session sequence state"
    );

    sess
      .execute_simple("SELECT nextval('seq_u')", budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert!(!sess.can_dehydrate());
    sess
      .execute_simple("DISCARD ALL", budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert!(
      sess.can_dehydrate(),
      "DISCARD ALL must clear session sequence state"
    );
    Ok(())
  })
}

#[test]
fn deallocate_all_closes_only_sql_prepared_portals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = seed_session("da_org", "da_db").await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    let no_param: &[Option<&[u8]>] = &[];
    sess
      .parse("ext_stmt", "SELECT 1", &[], budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    sess
      .bind(BindReq {
        portal: "ext_portal",
        stmt: "ext_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    sess
      .execute_simple("PREPARE sql_stmt AS SELECT 2", budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    sess
      .bind(BindReq {
        portal: "sql_portal",
        stmt: "sql_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;

    sess
      .execute_simple("DEALLOCATE ALL", budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;

    sess
      .execute_portal("ext_portal", 0, budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let sql_portal_err = sess
      .execute_portal("sql_portal", 0, budget, &token)
      .await
      .err()
      .ok_or("SQL portal must be closed by DEALLOCATE ALL")?;
    assert_eq!(sql_portal_err.sqlstate, "22023");
    let sql_stmt_err = sess
      .execute_simple("EXECUTE sql_stmt", budget, &token)
      .await
      .err()
      .ok_or("SQL prepared statement must be closed by DEALLOCATE ALL")?;
    assert_eq!(sql_stmt_err.sqlstate, "26000");
    Ok(())
  })
}

#[test]
fn deallocate_named_rejects_protocol_statement_and_keeps_portal() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = seed_session("dn_org", "dn_db").await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    let no_param: &[Option<&[u8]>] = &[];
    sess
      .parse("ext_stmt", "SELECT 1", &[], budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    sess
      .bind(BindReq {
        portal: "ext_portal",
        stmt: "ext_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;

    let err = sess
      .execute_simple("DEALLOCATE ext_stmt", budget, &token)
      .await
      .err()
      .ok_or("SQL DEALLOCATE must not see protocol statements")?;
    assert_eq!(err.sqlstate, "26000");
    sess
      .execute_portal("ext_portal", 0, budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;

    sess
      .execute_simple("PREPARE sql_stmt AS SELECT 2", budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    sess
      .bind(BindReq {
        portal: "sql_portal",
        stmt: "sql_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    sess
      .execute_simple("DEALLOCATE sql_stmt", budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let sql_portal_err = sess
      .execute_portal("sql_portal", 0, budget, &token)
      .await
      .err()
      .ok_or("SQL portal must be closed by DEALLOCATE sql_stmt")?;
    assert_eq!(sql_portal_err.sqlstate, "22023");
    let sql_stmt_err = sess
      .execute_simple("EXECUTE sql_stmt", budget, &token)
      .await
      .err()
      .ok_or("SQL prepared statement must be closed by DEALLOCATE sql_stmt")?;
    assert_eq!(sql_stmt_err.sqlstate, "26000");
    Ok(())
  })
}
