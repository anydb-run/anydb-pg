//! PG2_03 regressions: zero re-parse in `finish_bind_plan`, single-channel
//! auto-parameterized key isolation, and cross-tenant plan cache isolation.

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
fn pg2_03_finish_bind_plan_skips_reparse_and_isolates_tenants() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org_a, db_a, role_a) = engine
      .seed("pg2_03_org_a", "db_a", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("pg2_03_org_b", "db_b", "bob", TimeoutCeiling::default())
      .await?;
    let oid_b = anydb_base::OrgId::new(org_b.tenant_id);
    let db_id_b = db_b.db_id;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org_a, db_a, role_a).expect("auth lookup requires non-zero tenant and role ids").identity);
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org_b, db_b, role_b).expect("auth lookup requires non-zero tenant and role ids").identity);

    exec_sql(&mut sess_a, "CREATE TABLE t_a (id int PRIMARY KEY, v text);").await?;
    exec_sql(&mut sess_b, "CREATE TABLE t_b (id int PRIMARY KEY, v text); INSERT INTO t_b VALUES (1, 'ok'), (2, 'two');").await?;

    // Binding scalar function calls and replication metadata queries must not
    // re-parse via `parse_routine_call_ast`.
    sess_a.reset_tier2_probe();
    assert_eq!(exec_sql(&mut sess_a, "SELECT abs(-7)").await?.as_deref(), Some("7"));
    assert_eq!(
      exec_sql(&mut sess_a, "SELECT pg_is_in_recovery()").await?.as_deref(),
      Some("f")
    );
    let (reparse_cnt, _, _, _) = sess_a.tier2_probe_snapshot();
    assert_eq!(
      reparse_cnt, 0,
      "finish_bind_plan must classify routine/repl queries without AST re-parse"
    );

    // Prepare + auto-parameterized cache on tenant B.
    exec_sql(
      &mut sess_b,
      "PREPARE q_b (bigint) AS SELECT v FROM t_b WHERE id = $1;",
    )
    .await?;
    assert_eq!(
      exec_sql(&mut sess_b, "EXECUTE q_b(1)").await?.as_deref(),
      Some("ok")
    );
    assert_eq!(
      exec_sql(&mut sess_b, "SELECT v FROM t_b WHERE id = 2").await?.as_deref(),
      Some("two")
    );

    // Tenant A runs DDL and DISCARD PLANS; tenant B's cached plan generations
    // and prepared execution remain intact.
    let b_gens_before = engine.scope_plan_gens(oid_b, db_id_b);
    let cache_len_before = engine.plan_cache_len();
    exec_sql(
      &mut sess_a,
      "CREATE TABLE t_a2 (id int); CREATE VIEW v_a AS SELECT id FROM t_a; DISCARD PLANS;",
    )
    .await?;
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_before);
    assert!(engine.plan_cache_len() >= cache_len_before);
    assert_eq!(
      exec_sql(&mut sess_b, "EXECUTE q_b(2)").await?.as_deref(),
      Some("two")
    );

    // Numeric expression + auto-parameterized lookup + EXPLAIN remain accurate.
    assert_eq!(exec_sql(&mut sess_b, "SELECT 1::numeric + 2").await?.as_deref(), Some("3"));
    assert!(exec_sql(&mut sess_b, "EXPLAIN SELECT v FROM t_b WHERE id = 1").await?.is_some());
    Ok::<_, Box<dyn Error>>(())
  }))
}
