//! Security, extended-protocol recovery, GUC closure and introspection.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, PgRoleMember, auth::try_auth_lookup,
};
use anydb_pg_proto::{BindReq, SqlSessionSpi, TransactionStatus};
use anydb_spi_tenant::CapMask;
use hio::MockRuntime;
use hio_sync::AbortSource;
use portal::{diag, exec, expect_sqlstate, portal_tag, row_text_li, superuser_session, text_li};

use crate::{portal, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn database_scoped_role_is_denied_admin_commands() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, _root) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let bob = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        database.db_id,
        "bob",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    let auth = try_auth_lookup(org, database, bob)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for sql in [
      "CREATE DATABASE other",
      "CREATE ROLE evil SUPERUSER",
      "CREATE ROLE sneaky BYPASSRLS",
      "CREATE ORG other_org",
      "ALTER ROLE alice SUPERUSER",
      "DROP ROLE alice",
    ] {
      expect_sqlstate(&mut session, sql, "42501").await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn extended_protocol_rollback_recovers_from_failed_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    assert_eq!(portal_tag(&mut session, "s1", "BEGIN").await?, "BEGIN");
    assert_eq!(
      session.txn_status(),
      TransactionStatus::InTransaction,
      "BEGIN must open a transaction"
    );
    let abort = AbortSource::new();
    let token = abort.token();
    session
      .parse("s2", "SELECT 1 / 0", &[], TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;
    session
      .bind(BindReq {
        portal: "s2",
        stmt: "s2",
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await
      .map_err(diag)?;
    let failed = session
      .execute_portal("s2", 0, TimeoutBudget::empty(), &token)
      .await
      .expect_err("division by zero must fail");
    assert_eq!(
      failed.sqlstate, "22012",
      "unexpected failure: {}",
      failed.message
    );
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    assert_eq!(
      portal_tag(&mut session, "s3", "ROLLBACK").await?,
      "ROLLBACK"
    );
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn set_config_persists_after_success_and_rolls_back_local() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "SELECT set_config('work_mem', '64MB', false)").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_setting('work_mem', true)").await?,
      vec![String::from("64MB")]
    );
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "SELECT set_config('work_mem', '32MB', true)").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_setting('work_mem', true)").await?,
      vec![String::from("32MB")]
    );
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(
      text_li(&mut session, "SELECT current_setting('work_mem', true)").await?,
      vec![String::from("64MB")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn set_role_switches_current_user_and_keeps_session_user() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, alice) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let bob = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        database.db_id,
        "bob",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    engine
      .grant_role_member(
        &PgRoleMember {
          org_id: OrgId::new(org.tenant_id),
          role_id: bob.role_id,
          member_id: alice.role_id,
          grantor_id: alice.role_id,
          admin_option: false,
        },
        TimeoutBudget::empty(),
      )
      .await?;
    let auth = try_auth_lookup(org, database, alice)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    assert_eq!(
      text_li(
        &mut session,
        "SELECT count(*) FROM pg_catalog.pg_auth_members",
      )
      .await?,
      vec![String::from("1")]
    );
    exec(&mut session, "SET ROLE bob").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT current_user, session_user").await?,
      vec![vec![String::from("bob"), String::from("alice")]]
    );
    exec(&mut session, "RESET ROLE").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT current_user, session_user").await?,
      vec![vec![String::from("alice"), String::from("alice")]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn prepared_statement_count_is_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    let abort = AbortSource::new();
    let token = abort.token();
    for index in 0..1024 {
      let name = format!("s{index}");
      session
        .parse(&name, "SELECT 1", &[], TimeoutBudget::empty(), &token)
        .await
        .map_err(diag)?;
    }
    let error = session
      .parse("s1024", "SELECT 1", &[], TimeoutBudget::empty(), &token)
      .await
      .expect_err("the 1025th prepared statement must be rejected");
    assert_eq!(error.sqlstate, "54000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn catalog_introspection_reflects_new_definitions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(
      &mut session,
      "CREATE TABLE t (id int8 PRIMARY KEY DEFAULT 1, tag text DEFAULT 'active', \
       ts timestamptz DEFAULT now())",
    )
    .await?;
    assert_eq!(
      text_li(
        &mut session,
        "SELECT count(*) FROM pg_catalog.pg_namespace WHERE oid IN (11, 13207)",
      )
      .await?,
      vec![String::from("2")]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT d.adbin FROM pg_catalog.pg_attrdef d \
         JOIN pg_catalog.pg_class c ON c.oid = d.adrelid \
         WHERE c.relname = 't' ORDER BY d.adnum",
      )
      .await?,
      vec![
        String::from("1"),
        String::from("'active'"),
        String::from("now()"),
      ]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT conkey FROM pg_catalog.pg_constraint WHERE conname = 't_pkey'",
      )
      .await?,
      vec![String::from("{1}")]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT has_table_privilege('alice', 't', 'SELECT')",
      )
      .await?,
      vec![String::from("t")]
    );
    assert_eq!(
      text_li(
        &mut session,
        "SELECT has_table_privilege('alice', 'missing_table', 'SELECT')",
      )
      .await?,
      vec![String::from("f")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
