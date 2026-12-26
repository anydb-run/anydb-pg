//! Regression tests for `PG2_03`, `PG3_06`, and `PG2_07`:
//! - Multi-tenant plan-cache isolation across local DDL, `DISCARD PLANS/ALL`,
//!   and cross-core `InvalidationKey::{Stats, Schema, Partition, Database, Org}`;
//! - Transaction savepoint stack rollback/release and failed-transaction /
//!   autocommit teardown cleanup without leaking GUC, overlay, or notify state.

use std::{error, rc::Rc};

use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_type::{SchemaId, TableId};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type Row = Vec<Option<Vec<u8>>>;
type RowSet = Vec<Row>;

fn diag_msg(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn exec(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<RowSet, String> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag_msg)?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell(rows: &[Row], row: usize, col: usize) -> String {
  rows[row][col].as_deref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

#[test]
fn multi_tenant_plan_cache_survives_peer_ddl_discard_and_invalidation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine: Rc<EngineCtx<ScopedMemKvStore>> =
      Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org_a, db_a, role_a) = engine
      .seed("tenant_a", "db_a", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("tenant_b", "db_b", "bob", TimeoutCeiling::default())
      .await?;

    let oid_a = OrgId::new(org_a.tenant_id);
    let db_id_a = db_a.db_id;
    let oid_b = OrgId::new(org_b.tenant_id);
    let db_id_b = db_b.db_id;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(&mut sess_a, "CREATE TABLE ta (id int PRIMARY KEY, v int);").await?;
    exec(&mut sess_a, "INSERT INTO ta VALUES (1, 10), (2, 20);").await?;
    exec(&mut sess_b, "CREATE TABLE tb (id int PRIMARY KEY, v int);").await?;
    exec(&mut sess_b, "INSERT INTO tb VALUES (1, 100), (2, 200);").await?;

    engine.clear_plan_cache();
    let b_gens_init = engine.scope_plan_gens(oid_b, db_id_b);

    // Warm tenant B's cached queries and prepared statement first.
    exec(
      &mut sess_b,
      "PREPARE q_b (int) AS SELECT v FROM tb WHERE id = $1;",
    )
    .await?;
    let r_b = exec(&mut sess_b, "EXECUTE q_b (1);").await?;
    assert_eq!(cell(&r_b, 0, 0), "100");
    let r_b_plain = exec(&mut sess_b, "SELECT v FROM tb WHERE id = 2;").await?;
    assert_eq!(cell(&r_b_plain, 0, 0), "200");
    let b_only_len = engine.plan_cache_len();
    assert!(b_only_len >= 2);

    // Warm tenant A's cached queries and prepared statement.
    exec(
      &mut sess_a,
      "PREPARE q_a (int) AS SELECT v FROM ta WHERE id = $1;",
    )
    .await?;
    let r_a = exec(&mut sess_a, "EXECUTE q_a (1);").await?;
    assert_eq!(cell(&r_a, 0, 0), "10");
    let r_a_plain = exec(&mut sess_a, "SELECT v FROM ta WHERE id = 2;").await?;
    assert_eq!(cell(&r_a_plain, 0, 0), "20");
    assert!(engine.plan_cache_len() > b_only_len);

    // 1. Local DDL + DISCARD PLANS on tenant A must never invalidate tenant B.
    exec(&mut sess_a, "CREATE VIEW va AS SELECT id, v FROM ta;").await?;
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_init);
    assert!(engine.plan_cache_len() >= b_only_len);

    exec(&mut sess_a, "CREATE TABLE ta2 (id int PRIMARY KEY);").await?;
    exec(&mut sess_a, "CREATE INDEX idx_ta_v ON ta(v);").await?;
    exec(&mut sess_a, "DISCARD PLANS;").await?;
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_init);
    assert!(engine.plan_cache_len() >= b_only_len);

    // 2. Scoped runtime invalidations on tenant A must never touch tenant B.
    let mut next_ts = 100_u64;
    let mut inv_a = |key: InvalidationKey| {
      next_ts += 1;
      let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(key, Tso::new(next_ts)));
    };
    inv_a(InvalidationKey::Stats {
      org_id: oid_a,
      db_id: db_id_a,
      phys_table_id: 1,
    });
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_init);
    assert!(engine.plan_cache_len() >= b_only_len);

    inv_a(InvalidationKey::Schema {
      org_id: oid_a,
      db_id: db_id_a,
      schema_id: SchemaId::new(1),
    });
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_init);
    assert!(engine.plan_cache_len() >= b_only_len);

    inv_a(InvalidationKey::Partition {
      org_id: oid_a,
      db_id: db_id_a,
      table_id: TableId::new(1),
    });
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_init);
    assert!(engine.plan_cache_len() >= b_only_len);

    inv_a(InvalidationKey::Database {
      org_id: oid_a,
      db_id: db_id_a,
    });
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_init);
    assert!(engine.plan_cache_len() >= b_only_len);

    inv_a(InvalidationKey::Org { org_id: oid_a });
    assert_eq!(engine.scope_plan_gens(oid_b, db_id_b), b_gens_init);
    assert!(engine.plan_cache_len() >= b_only_len);

    // Tenant B's prepared and plain cached queries remain intact and accurate.
    assert_eq!(
      cell(&exec(&mut sess_b, "EXECUTE q_b (2);").await?, 0, 0),
      "200"
    );
    assert_eq!(
      cell(
        &exec(&mut sess_b, "SELECT v FROM tb WHERE id = 1;").await?,
        0,
        0
      ),
      "100"
    );

    // 3. Only InvalidationKey::All drops every core-local cached plan.
    next_ts += 1;
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::All,
      Tso::new(next_ts),
    ));
    assert_eq!(engine.plan_cache_len(), 0);
    assert_ne!(engine.scope_plan_gens(oid_b, db_id_b).0, b_gens_init.0);

    // Repl-pub query continues to work alongside normal OLTP literal folding.
    assert_eq!(
      cell(
        &exec(&mut sess_b, "SELECT pg_is_in_recovery();").await?,
        0,
        0
      ),
      "f"
    );
    assert_eq!(
      cell(
        &exec(&mut sess_b, "SELECT v FROM tb WHERE id = 2;").await?,
        0,
        0
      ),
      "200"
    );
    Ok::<_, Box<dyn error::Error>>(())
  }))
}

#[test]
fn savepoint_rollback_and_failed_txn_reset_leave_no_leaked_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine: Rc<EngineCtx<ScopedMemKvStore>> =
      Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("sp_org", "sp_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(&mut sess, "CREATE TABLE sp_t (id int PRIMARY KEY, v int);").await?;
    exec(&mut sess, "INSERT INTO sp_t VALUES (1, 10);").await?;
    exec(&mut sess, "SET search_path = public;").await?;

    // Exercise nested savepoints across GUC, DML, in-txn index overlay, and rollback-to.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "SET LOCAL statement_timeout = '5s';").await?;
    exec(&mut sess, "SAVEPOINT sp1;").await?;
    exec(&mut sess, "INSERT INTO sp_t VALUES (2, 20);").await?;
    exec(&mut sess, "CREATE INDEX idx_sp_v ON sp_t(v);").await?;
    exec(&mut sess, "SAVEPOINT sp2;").await?;
    exec(&mut sess, "INSERT INTO sp_t VALUES (3, 30);").await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1;").await?;
    exec(&mut sess, "RELEASE SAVEPOINT sp1;").await?;

    // Cause an immediate statement failure to transition into FailedTransaction,
    // then COMMIT (PostgreSQL treats COMMIT on FailedTransaction as ROLLBACK).
    assert!(exec(&mut sess, "SELECT 1 / 0;").await.is_err());
    exec(&mut sess, "COMMIT;").await?;

    let rows = exec(&mut sess, "SELECT count(*) FROM sp_t;").await?;
    assert_eq!(cell(&rows, 0, 0), "1");
    let timeout = exec(&mut sess, "SHOW statement_timeout;").await?;
    assert_ne!(cell(&timeout, 0, 0), "5s");
    // Ensure failed-transaction cleanup left no dangling staged index overlay.
    exec(&mut sess, "CREATE INDEX idx_sp_v ON sp_t(v);").await?;
    let idx_row = exec(&mut sess, "SELECT id FROM sp_t WHERE v = 10;").await?;
    assert_eq!(cell(&idx_row, 0, 0), "1");
    Ok::<_, Box<dyn error::Error>>(())
  }))
}
