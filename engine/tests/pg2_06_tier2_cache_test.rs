//! PG2_06 regressions: single-pass Tier-2 AST reuse without re-parsing and
//! catalog-epoch-cached `LANGUAGE sql` live-host classification across 1,000 calls.

use core::str::from_utf8;
use std::{error::Error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;

async fn exec_sql<B: KvStore + Clone + 'static>(
  sess: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Option<String>, Box<dyn Error>> {
  let abort = AbortSource::new();
  let mut out = sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
  )
}

#[test]
fn pg2_06_single_parse_on_plpgsql_select_call_and_do() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("pg2_06_org", "pg2_06_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(engine, auth);

    exec_sql(
      &mut sess,
      "CREATE TABLE call_log (v int); \
       CREATE FUNCTION pl_add(a int, b int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN a + b; END $$; \
       CREATE PROCEDURE pl_log(x int) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO call_log VALUES (x); END $$;",
    )
    .await?;

    sess.reset_tier2_probe();
    let sum = exec_sql(&mut sess, "SELECT pl_add(1 + 2, 3 * 4)").await?;
    assert_eq!(sum.as_deref(), Some("15"));
    let (reparse_cnt, do_cnt, _, _) = sess.tier2_probe_snapshot();
    assert_eq!(
      reparse_cnt, 0,
      "SELECT pl_add(...) must reuse dispatch AST without re-parsing"
    );
    assert_eq!(do_cnt, 0);

    sess.reset_tier2_probe();
    exec_sql(&mut sess, "CALL pl_log(10 + 5)").await?;
    let (reparse_cnt, _, _, _) = sess.tier2_probe_snapshot();
    assert_eq!(
      reparse_cnt, 0,
      "CALL pl_log(...) must reuse dispatch AST without re-parsing"
    );
    let logged = exec_sql(&mut sess, "SELECT v FROM call_log").await?;
    assert_eq!(logged.as_deref(), Some("15"));

    // PL/pgSQL DO block with DECLARE must parse_do exactly once.
    sess.reset_tier2_probe();
    exec_sql(
      &mut sess,
      "DO $$ DECLARE n int := 7; BEGIN INSERT INTO call_log VALUES (n); END $$;",
    )
    .await?;
    let (reparse_cnt, do_cnt, _, _) = sess.tier2_probe_snapshot();
    assert_eq!(reparse_cnt, 0);
    assert_eq!(do_cnt, 1, "PL DO block must call parse_do only once");

    // Session-routed DO block with IF + DDL shares eval_select_expr_li cleanly.
    sess.reset_tier2_probe();
    exec_sql(
      &mut sess,
      "DO $$ BEGIN IF 1 + 1 = 2 THEN CREATE TABLE do_created (id int); END IF; END $$;",
    )
    .await?;
    let (reparse_cnt, do_cnt, _, _) = sess.tier2_probe_snapshot();
    assert_eq!(reparse_cnt, 0);
    assert_eq!(do_cnt, 1, "session DO block must call parse_do only once");
    let cnt = exec_sql(&mut sess, "SELECT count(*) FROM do_created").await?;
    assert_eq!(cnt.as_deref(), Some("0"));
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn pg2_06_language_sql_1000_calls_bind_once_and_invalidate_on_epoch() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "pg2_06_sql_org",
        "pg2_06_sql_db",
        "bob",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(engine, auth);

    exec_sql(
      &mut sess,
      "CREATE TABLE items (v int); \
       INSERT INTO items VALUES (42); \
       CREATE FUNCTION sql_item_sum(delta int) RETURNS int LANGUAGE sql AS $$ SELECT sum(v) + $1 FROM items $$;",
    )
    .await?;

    sess.reset_tier2_probe();
    for iter in 0..1_000_usize {
      let out = exec_sql(&mut sess, "SELECT sql_item_sum(1 + 2)").await?;
      assert_eq!(
        out.as_deref(),
        Some("45"),
        "unexpected result at iteration {iter}"
      );
    }
    let (reparse_cnt, _, bind_cnt, hit_cnt) = sess.tier2_probe_snapshot();
    assert_eq!(
      reparse_cnt, 0,
      "live LANGUAGE sql routine must reuse dispatch AST without re-parsing"
    );
    assert_eq!(
      bind_cnt, 1,
      "1,000 calls at fixed catalog_epoch must run bind_sql exactly once"
    );
    assert_eq!(
      hit_cnt, 999,
      "calls 2..=1000 must hit cached needs_live_host result"
    );

    // Replacing the routine or altering schema bumps catalog_epoch and re-binds once.
    exec_sql(
      &mut sess,
      "CREATE OR REPLACE FUNCTION sql_item_sum(delta int) RETURNS int LANGUAGE sql AS $$ SELECT 100 + $1 FROM items $$;",
    )
    .await?;
    sess.reset_tier2_probe();
    for _ in 0..50_usize {
      let out = exec_sql(&mut sess, "SELECT sql_item_sum(5)").await?;
      assert_eq!(out.as_deref(), Some("105"));
    }
    let (reparse_cnt, _, bind_cnt, hit_cnt) = sess.tier2_probe_snapshot();
    assert_eq!(reparse_cnt, 0);
    assert_eq!(bind_cnt, 1);
    assert_eq!(hit_cnt, 49);
    Ok::<(), Box<dyn Error>>(())
  }))
}
