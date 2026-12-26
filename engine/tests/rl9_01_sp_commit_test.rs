//! Standalone regression tests for `RL9_01` procedure `COMMIT` and `ROLLBACK`
//! boundary semantics over `plugin_txn` and `index_overlay`.

use std::{error, rc::Rc, slice};

use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type Row = Vec<Option<Vec<u8>>>;

fn diag_err(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn run_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Row>, Box<PgDiag>> {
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

fn cell_text(rows: &[Row], row: usize, col: usize) -> String {
  rows[row][col].as_deref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

#[test]
fn sp_commit_splits_committed_ext_and_index_from_subsequent_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine: Rc<EngineCtx<ScopedMemKvStore>> =
      Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("sp_org", "sp_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );

    for sql in [
      "CREATE TABLE sp_items (id int PRIMARY KEY, k int, v text);",
      "INSERT INTO sp_items VALUES (1, 10, 'a'), (2, 20, 'b');",
      "CREATE TABLE sp_audit (committed_cnt bigint, rolled_cnt bigint, sim_ok boolean);",
      "CREATE PROCEDURE p_split_commit() LANGUAGE plpgsql AS $$ \
       DECLARE \
         c1 bigint; \
         c2 bigint; \
         ok bool; \
       BEGIN \
         CREATE EXTENSION pg_trgm; \
         CREATE INDEX idx_sp_committed ON sp_items(k); \
         COMMIT; \
         CREATE INDEX idx_sp_rolled_back ON sp_items(v); \
         ROLLBACK; \
         SELECT count(*) INTO c1 FROM pg_indexes WHERE tablename = 'sp_items' AND indexname = 'idx_sp_committed'; \
         SELECT count(*) INTO c2 FROM pg_indexes WHERE tablename = 'sp_items' AND indexname = 'idx_sp_rolled_back'; \
         SELECT similarity('alpha', 'alpha') > 0 INTO ok; \
         INSERT INTO sp_audit VALUES (c1, c2, ok); \
         COMMIT; \
       END; $$;",
    ] {
      run_sql(&mut sess, sql).await.map_err(diag_err)?;
    }

    run_sql(&mut sess, "CALL p_split_commit();")
      .await
      .map_err(diag_err)?;

    let mut fresh =
      EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity);
    let audit = run_sql(&mut fresh, "SELECT committed_cnt, rolled_cnt, sim_ok FROM sp_audit;")
      .await
      .map_err(diag_err)?;
    assert_eq!(audit.len(), 1);
    assert_eq!(cell_text(&audit, 0, 0), "1");
    assert_eq!(cell_text(&audit, 0, 1), "0");
    assert_eq!(cell_text(&audit, 0, 2), "t");

    let ext = run_sql(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_err)?;
    assert_eq!(ext.len(), 1);

    let idx_ok = run_sql(
      &mut fresh,
      "SELECT indexname FROM pg_indexes WHERE tablename = 'sp_items' AND indexname = 'idx_sp_committed';",
    )
    .await
    .map_err(diag_err)?;
    assert_eq!(idx_ok.len(), 1);

    let idx_rb = run_sql(
      &mut fresh,
      "SELECT indexname FROM pg_indexes WHERE tablename = 'sp_items' AND indexname = 'idx_sp_rolled_back';",
    )
    .await
    .map_err(diag_err)?;
    assert!(idx_rb.is_empty());

    let dir_meta = engine
      .dir_table_meta(OrgId::new(org.tenant_id), db.db_id, "sp_items")
      .ok_or("sp_items missing from engine catalog dir")?;
    assert!(
      dir_meta.index_li.iter().any(|ix| ix.name == "idx_sp_committed"),
      "committed index missing from engine catalog dir"
    );
    assert!(
      !dir_meta.index_li.iter().any(|ix| ix.name == "idx_sp_rolled_back"),
      "rolled-back index leaked into engine catalog dir"
    );

    let explain = run_sql(&mut fresh, "EXPLAIN SELECT k FROM sp_items WHERE k = 10;")
      .await
      .map_err(diag_err)?;
    let plan_text: String = explain
      .iter()
      .map(|row| cell_text(slice::from_ref(row), 0, 0))
      .collect::<Vec<_>>()
      .join("\n");
    assert!(
      plan_text.contains("idx_sp_committed"),
      "expected EXPLAIN to use idx_sp_committed, got:\n{plan_text}"
    );
    Ok::<_, Box<dyn error::Error>>(())
  }))
}

#[test]
fn sp_commit_survives_post_commit_exception_with_both_ext_and_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine: Rc<EngineCtx<ScopedMemKvStore>> =
      Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "sp_exc_org",
        "sp_exc_db",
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

    for sql in [
      "CREATE TABLE sp_exc_tbl (id int PRIMARY KEY, k int, v text);",
      "INSERT INTO sp_exc_tbl VALUES (1, 7, 'z');",
      "CREATE PROCEDURE p_commit_then_raise() LANGUAGE plpgsql AS $$ \
       BEGIN \
         CREATE EXTENSION pg_trgm; \
         CREATE INDEX idx_sp_exc ON sp_exc_tbl(k); \
         COMMIT; \
         CREATE INDEX idx_sp_uncommitted ON sp_exc_tbl(v); \
         RAISE EXCEPTION 'post_commit_abort'; \
       END; $$;",
    ] {
      run_sql(&mut sess, sql).await.map_err(diag_err)?;
    }

    let err = run_sql(&mut sess, "CALL p_commit_then_raise();")
      .await
      .expect_err("RAISE EXCEPTION must fail procedure CALL");
    assert_eq!(err.sqlstate, "P0001");

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let ext = run_sql(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_err)?;
    assert_eq!(
      ext.len(),
      1,
      "committed pg_trgm must survive RAISE EXCEPTION"
    );

    let idx = run_sql(
      &mut fresh,
      "SELECT indexname FROM pg_indexes WHERE tablename = 'sp_exc_tbl' ORDER BY indexname;",
    )
    .await
    .map_err(diag_err)?;
    let idx_names: Vec<String> = (0..idx.len()).map(|row| cell_text(&idx, row, 0)).collect();
    assert_eq!(idx_names, vec!["idx_sp_exc", "sp_exc_tbl_pkey"]);

    let dir_meta = engine
      .dir_table_meta(OrgId::new(org.tenant_id), db.db_id, "sp_exc_tbl")
      .ok_or("sp_exc_tbl missing from engine catalog dir")?;
    assert!(dir_meta.index_li.iter().any(|ix| ix.name == "idx_sp_exc"));
    assert!(
      !dir_meta
        .index_li
        .iter()
        .any(|ix| ix.name == "idx_sp_uncommitted")
    );
    Ok::<_, Box<dyn error::Error>>(())
  }))
}

#[test]
fn sp_uncommitted_ext_and_index_reverted_on_rollback_without_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine: Rc<EngineCtx<ScopedMemKvStore>> =
      Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("sp_rb_org", "sp_rb_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );

    for sql in [
      "CREATE TABLE sp_rb_tbl (id int PRIMARY KEY, k int);",
      "CREATE PROCEDURE p_all_rb() LANGUAGE plpgsql AS $$ \
       BEGIN \
         CREATE EXTENSION pg_trgm; \
         CREATE INDEX idx_sp_never ON sp_rb_tbl(k); \
         ROLLBACK; \
       END; $$;",
    ] {
      run_sql(&mut sess, sql).await.map_err(diag_err)?;
    }

    run_sql(&mut sess, "CALL p_all_rb();")
      .await
      .map_err(diag_err)?;

    let mut fresh =
      EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity);
    let ext = run_sql(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_err)?;
    assert!(ext.is_empty(), "rolled-back extension must not persist");

    let idx = run_sql(
      &mut fresh,
      "SELECT indexname FROM pg_indexes WHERE tablename = 'sp_rb_tbl' AND indexname = 'idx_sp_never';",
    )
    .await
    .map_err(diag_err)?;
    assert!(idx.is_empty(), "rolled-back index must not persist");

    let dir_meta = engine
      .dir_table_meta(OrgId::new(org.tenant_id), db.db_id, "sp_rb_tbl")
      .ok_or("sp_rb_tbl missing from engine catalog dir")?;
    assert!(!dir_meta.index_li.iter().any(|ix| ix.name == "idx_sp_never"));

    // Registry and scope binding must be clean enough for a fresh install.
    run_sql(&mut fresh, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_err)?;
    let installed = run_sql(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_err)?;
    assert_eq!(installed.len(), 1);
    Ok::<_, Box<dyn error::Error>>(())
  }))
}
