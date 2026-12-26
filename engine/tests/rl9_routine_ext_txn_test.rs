//! Red-before / green-after regression tests for `RL9_01` and `RL9_02`:
//! - `RL9_01`: procedure `COMMIT` followed by `ROLLBACK` or `RAISE EXCEPTION`
//!   must preserve committed extensions (`plugin_txn`) and committed indexes
//!   (`index_overlay`), while `ROLLBACK` without `COMMIT` must hide rolled-back
//!   indexes inside the same procedure.
//! - `RL9_02`: `is_subtxn_ddl_safe` blocks non-builtin / native `ALTER EXTENSION
//!   UPDATE` with `0A000`, `ALTER EXTENSION UPDATE TO` rejects unknown versions
//!   with `22000`, and failed `DROP EXTENSION` storage delete reverts registry.

use std::{error, rc::Rc};

use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KvErr, KvStore};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeFault, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type Row = Vec<Option<Vec<u8>>>;
type RowSet = Vec<Row>;

fn diag_msg(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<RowSet, Box<PgDiag>> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await?;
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
fn rl9_01_procedure_commit_then_rollback_preserves_extension_and_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine: Rc<EngineCtx<ScopedMemKvStore>> =
      Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("rl9_org", "rl9_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );

    // 1. CREATE EXTENSION followed by COMMIT then ROLLBACK must survive.
    exec(
      &mut sess,
      "CREATE PROCEDURE p_ext_rb() LANGUAGE plpgsql AS $$ \
       BEGIN CREATE EXTENSION pg_trgm; COMMIT; ROLLBACK; END; $$;",
    )
    .await
    .map_err(diag_msg)?;
    exec(&mut sess, "CALL p_ext_rb();").await.map_err(diag_msg)?;

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    let ext_rows = exec(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_msg)?;
    assert_eq!(ext_rows.len(), 1, "pg_trgm must survive COMMIT then ROLLBACK");
    let sim = exec(&mut fresh, "SELECT similarity('abc', 'abd') > 0;")
      .await
      .map_err(diag_msg)?;
    assert_eq!(cell(&sim, 0, 0), "t");

    // 2. CREATE INDEX followed by COMMIT then ROLLBACK must publish into catalog.
    exec(&mut fresh, "CREATE TABLE rl9_t (a int PRIMARY KEY, b int);")
      .await
      .map_err(diag_msg)?;
    exec(&mut fresh, "INSERT INTO rl9_t VALUES (1, 10), (2, 20);")
      .await
      .map_err(diag_msg)?;
    exec(
      &mut fresh,
      "CREATE PROCEDURE p_idx_rb() LANGUAGE plpgsql AS $$ \
       BEGIN CREATE INDEX idx_rl9_t_b ON rl9_t(b); COMMIT; ROLLBACK; END; $$;",
    )
    .await
    .map_err(diag_msg)?;
    exec(&mut fresh, "CALL p_idx_rb();").await.map_err(diag_msg)?;

    let idx_rows = exec(
      &mut fresh,
      "SELECT indexname FROM pg_indexes WHERE tablename = 'rl9_t' AND indexname = 'idx_rl9_t_b';",
    )
    .await
    .map_err(diag_msg)?;
    assert_eq!(
      idx_rows.len(),
      1,
      "idx_rl9_t_b must remain visible in pg_indexes after COMMIT then ROLLBACK"
    );
    let explain = exec(&mut fresh, "EXPLAIN SELECT b FROM rl9_t WHERE b = 10;")
      .await
      .map_err(diag_msg)?;
    let plan_text: String = explain
      .iter()
      .map(|row| String::from_utf8_lossy(row[0].as_deref().unwrap_or(b"")).into_owned())
      .collect::<Vec<_>>()
      .join("\n");
    assert!(
      plan_text.contains("idx_rl9_t_b"),
      "EXPLAIN should use published idx_rl9_t_b, got:\n{plan_text}"
    );
    let has_in_dir = engine
      .dir_table_meta(OrgId::new(org.tenant_id), db.db_id, "rl9_t")
      .is_some_and(|meta| meta.index_li.iter().any(|ix| ix.name == "idx_rl9_t_b"));
    assert!(has_in_dir, "engine.catalog.dir must publish idx_rl9_t_b");

    // 3. Uncommitted CREATE INDEX followed by ROLLBACK must not remain visible inside proc.
    exec(&mut fresh, "CREATE TABLE rl9_rb_log (cnt bigint);")
      .await
      .map_err(diag_msg)?;
    exec(
      &mut fresh,
      "CREATE PROCEDURE p_idx_only_rb() LANGUAGE plpgsql AS $$ \
       DECLARE n bigint; \
       BEGIN \
         CREATE INDEX idx_rl9_gone ON rl9_t(b); \
         ROLLBACK; \
         SELECT count(*) INTO n FROM pg_indexes WHERE tablename = 'rl9_t' AND indexname = 'idx_rl9_gone'; \
         INSERT INTO rl9_rb_log VALUES (n); \
       END; $$;",
    )
    .await
    .map_err(diag_msg)?;
    exec(&mut fresh, "CALL p_idx_only_rb();")
      .await
      .map_err(diag_msg)?;
    let rb_cnt = exec(&mut fresh, "SELECT cnt FROM rl9_rb_log;")
      .await
      .map_err(diag_msg)?;
    assert_eq!(cell(&rb_cnt, 0, 0), "0");
    Ok::<_, Box<dyn error::Error>>(())
  }))
}

#[test]
fn rl9_01_procedure_commit_then_raise_preserves_extension() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine: Rc<EngineCtx<ScopedMemKvStore>> =
      Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "rl9_exc_org",
        "rl9_exc_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(
      &mut sess,
      "CREATE PROCEDURE p_ext_exc() LANGUAGE plpgsql AS $$ \
       BEGIN CREATE EXTENSION pg_trgm; COMMIT; RAISE EXCEPTION 'after'; END; $$;",
    )
    .await
    .map_err(diag_msg)?;
    let err = exec(&mut sess, "CALL p_ext_exc();")
      .await
      .expect_err("RAISE EXCEPTION must fail CALL");
    assert_eq!(err.sqlstate, "P0001");

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let ext_rows = exec(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_msg)?;
    assert_eq!(ext_rows.len(), 1, "pg_trgm must survive COMMIT then RAISE");
    Ok::<_, Box<dyn error::Error>>(())
  }))
}

#[test]
fn rl9_02_subtxn_alter_ext_update_version_check_and_drop_fault_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
    let instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("rl9_2_org", "rl9_2_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_msg)?;

    // 1. Unknown version in ALTER EXTENSION UPDATE TO must fail with 22000.
    let ver_err = exec(&mut sess, "ALTER EXTENSION pg_trgm UPDATE TO '999.9.9';")
      .await
      .expect_err("unknown extension version must be rejected");
    assert_eq!(ver_err.sqlstate, "22000");
    let ver_row = exec(
      &mut sess,
      "SELECT extversion FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_msg)?;
    assert_ne!(cell(&ver_row, 0, 0), "999.9.9");

    // 2. Non-builtin / native ALTER EXTENSION UPDATE inside EXCEPTION subtxn must fail with 0A000.
    exec(&mut sess, "CREATE TABLE rl9_sub_log (state text);")
      .await
      .map_err(diag_msg)?;
    exec(
      &mut sess,
      "DO $$ BEGIN \
         BEGIN \
           ALTER EXTENSION custom_native_ext UPDATE TO '2.0'; \
         EXCEPTION \
           WHEN feature_not_supported THEN \
             INSERT INTO rl9_sub_log VALUES ('0A000'); \
           WHEN OTHERS THEN \
             INSERT INTO rl9_sub_log VALUES ('other'); \
         END; \
       END; $$;",
    )
    .await
    .map_err(diag_msg)?;
    let sub_state = exec(&mut sess, "SELECT state FROM rl9_sub_log;")
      .await
      .map_err(diag_msg)?;
    assert_eq!(
      cell(&sub_state, 0, 0),
      "0A000",
      "non-builtin ALTER EXTENSION UPDATE in subtransaction must be blocked with 0A000"
    );

    // 3. Injected delete_ext_row commit failure on DROP EXTENSION must revert in-memory registry.
    metric
      .fault_q
      .borrow_mut()
      .push_back(ProbeFault::CommitErr(KvErr::Unavailable(
        "injected delete_ext_row error".into(),
      )));
    let drop_err = exec(&mut sess, "DROP EXTENSION pg_trgm;")
      .await
      .expect_err("DROP EXTENSION must propagate storage delete error");
    assert_ne!(drop_err.sqlstate, "00000");

    let scope = engine.try_plugin_scope(OrgId::new(org.tenant_id), db.db_id)?;
    assert!(
      engine
        .plugin_reg()
        .borrow()
        .is_installed_in(scope, "pg_trgm"),
      "failed DROP EXTENSION must revert registry state so pg_trgm stays installed"
    );
    Ok::<_, Box<dyn error::Error>>(())
  }))
}
