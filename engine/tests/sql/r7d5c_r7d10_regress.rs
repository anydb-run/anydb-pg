//! Regression tests for prepared-plan table-version invalidation (`r7d5c`)
//! and AST-driven SQL control/utility parsing (`r7d10`).

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ok<T>(res: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  res.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn prepared_plan_survives_unrelated_ddl_and_rebinds_on_table_change() -> TestResult {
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
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();

    for sql in [
      "CREATE TABLE t1 (id int PRIMARY KEY, name text)",
      "INSERT INTO t1 VALUES (1, 'a')",
      "CREATE TABLE unrelated (id int PRIMARY KEY)",
    ] {
      ok(session.execute_simple(sql, budget, &token).await)?;
    }

    ok(
      session
        .parse("s_all", "SELECT * FROM t1 ORDER BY id", &[], budget, &token)
        .await,
    )?;
    ok(
      session
        .bind(BindReq {
          portal: "p0",
          stmt: "s_all",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let desc0 = ok(session.describe_portal("p0").await)?;
    let desc0_name_li: Vec<&str> = desc0.iter().map(|f| f.name).collect();
    assert_eq!(desc0_name_li, ["id", "name"]);
    let _ = ok(session.execute_portal("p0", 0, budget, &token).await)?;

    // Unrelated table DDL must not invalidate or lose `s_all`.
    ok(
      session
        .execute_simple("ALTER TABLE unrelated ADD COLUMN extra int", budget, &token)
        .await,
    )?;
    ok(
      session
        .bind(BindReq {
          portal: "p1",
          stmt: "s_all",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let desc1 = ok(session.describe_portal("p1").await)?;
    let desc1_name_li: Vec<&str> = desc1.iter().map(|f| f.name).collect();
    assert_eq!(desc1_name_li, ["id", "name"]);
    let out1 = ok(session.execute_portal("p1", 0, budget, &token).await)?;
    let ExecOutput::RowSet(rows1) = out1 else {
      return Err("expected RowSet from p1".into());
    };
    assert!(rows1.col_li.is_empty());
    assert_eq!(rows1.row_li.len(), 1);

    // Mutating the referenced table invalidates the prepared plan and refreshes
    // output column metadata on the next bind/execute without re-Parse.
    ok(
      session
        .execute_simple("ALTER TABLE t1 ADD COLUMN note int", budget, &token)
        .await,
    )?;
    ok(
      session
        .execute_simple("INSERT INTO t1 VALUES (2, 'b', 7)", budget, &token)
        .await,
    )?;
    ok(
      session
        .bind(BindReq {
          portal: "p2",
          stmt: "s_all",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let desc2 = ok(session.describe_portal("p2").await)?;
    let desc2_name_li: Vec<&str> = desc2.iter().map(|f| f.name).collect();
    assert_eq!(desc2_name_li, ["id", "name", "note"]);
    let out2 = ok(session.execute_portal("p2", 0, budget, &token).await)?;
    let ExecOutput::RowSet(rows2) = out2 else {
      return Err("expected RowSet from p2".into());
    };
    assert!(rows2.col_li.is_empty());
    assert_eq!(rows2.row_li.len(), 2);
    assert_eq!(
      rows2.row_li[1][2],
      Some(b"7".as_slice()),
      "expected updated column value after table version invalidation"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ast_control_statements_handle_quotes_comments_and_defaults() -> TestResult {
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
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();

    for sql in [
      "CREATE SEQUENCE \"MySeq\"",
      "CREATE TABLE t_ast (id int PRIMARY KEY DEFAULT nextval('public.\"MySeq\"'), \
       label text DEFAULT 'nextval(''fake'')')",
      "CREATE INDEX idx_t_ast_label ON t_ast (label)",
      "INSERT INTO t_ast (label) VALUES ('x'), ('y'), ('z')",
      "ANALYZE t_ast (label)",
      "CLUSTER t_ast USING idx_t_ast_label",
      "/* cmt */ SET /* cmt */ search_path /* cmt */ = /* cmt */ public",
      "NOTIFY \"ch 1\", 'a, b=c''d'",
    ] {
      ok(session.execute_simple(sql, budget, &token).await)?;
    }

    let rows = ok(
      session
        .execute_simple("SELECT id, label FROM t_ast ORDER BY id", budget, &token)
        .await,
    )?;
    let ExecOutput::RowSet(rs) = &rows[0] else {
      return Err("expected RowSet".into());
    };
    assert_eq!(rs.row_li.len(), 3);
    assert_eq!(rs.row_li[0][0], Some(b"1".as_slice()));

    ok(session.execute_simple("BEGIN", budget, &token).await)?;
    ok(
      session
        .execute_simple(
          "DECLARE \"c 1\" CURSOR FOR SELECT id FROM t_ast ORDER BY id",
          budget,
          &token,
        )
        .await,
    )?;
    let fetched = ok(
      session
        .execute_simple("FETCH FORWARD 2 FROM \"c 1\"", budget, &token)
        .await,
    )?;
    let ExecOutput::RowSet(frs) = &fetched[0] else {
      return Err("expected RowSet from FETCH".into());
    };
    assert_eq!(frs.row_li.len(), 2);
    assert_eq!(frs.row_li[0][0], Some(b"1".as_slice()));
    assert_eq!(frs.row_li[1][0], Some(b"2".as_slice()));
    ok(
      session
        .execute_simple("CLOSE \"c 1\"", budget, &token)
        .await,
    )?;
    ok(session.execute_simple("COMMIT", budget, &token).await)?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
