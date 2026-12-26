//! Explicit-transaction index backfill regression tests (`r8p8`).
//!
//! A build pages by required columns and raw bytes, encodes each entry once,
//! and detects unique duplicates spanning pages through the transaction write
//! set instead of materializing the whole relation.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, QueryOutcome, SessionHandle, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn exec(
  session: &mut SessionHandle<ScopedMemKvStore>,
  text: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  sql(session.execute(text).await)
}

async fn err_state(
  session: &mut SessionHandle<ScopedMemKvStore>,
  text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let err = session
    .execute(text)
    .await
    .expect_err("statement must fail");
  Ok(err.sqlstate.into())
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

async fn scalar(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql_text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = exec(session, sql_text).await?;
  Ok(cell(&out, 0, 0))
}

async fn index_exists(
  session: &mut SessionHandle<ScopedMemKvStore>,
  name: &str,
) -> Result<bool, Box<dyn error::Error>> {
  let count = scalar(
    session,
    &format!("SELECT count(*) FROM pg_class WHERE relname = '{name}'"),
  )
  .await?;
  Ok(count != "0")
}

#[test]
fn r8p8_explicit_txn_last_page_duplicate_rollback_and_recreate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_dup (id bigint PRIMARY KEY, k bigint, pad text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_dup SELECT g, CASE WHEN g = 1 OR g = 1100 THEN 9999 ELSE g END, repeat('p', 1024) FROM generate_series(1, 1100) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(&mut session, "CREATE UNIQUE INDEX r8p8_dup_k ON r8p8_dup(k)").await?,
      "23505"
    );
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_dup").await?,
      "1100"
    );
    assert!(!index_exists(&mut session, "r8p8_dup_k").await?);

    exec(&mut session, "UPDATE r8p8_dup SET k = 1200 WHERE id = 1100").await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE UNIQUE INDEX r8p8_dup_k ON r8p8_dup(k)").await?;
    exec(&mut session, "COMMIT").await?;
    assert!(index_exists(&mut session, "r8p8_dup_k").await?);
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_dup WHERE k = 9999").await?,
      "1"
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_cross_page_key_update_and_uncommitted_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_upd (id bigint PRIMARY KEY, k bigint, pad text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_upd SELECT g, g, repeat('r', 1024) FROM generate_series(1, 1100) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "UPDATE r8p8_upd SET k = 1100 WHERE id = 1").await?;
    exec(&mut session, "UPDATE r8p8_upd SET k = 1 WHERE id = 1100").await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_upd VALUES (2000, 5000, repeat('u', 1024))",
    )
    .await?;
    exec(
      &mut session,
      "CREATE UNIQUE INDEX r8p8_upd_k ON r8p8_upd(k)",
    )
    .await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_upd WHERE k = 1100").await?,
      "1"
    );
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_upd WHERE k = 1").await?,
      "1100"
    );
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_upd WHERE k = 5000").await?,
      "2000"
    );
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_upd").await?,
      "1101"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_partitioned_wide_columns_build() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_part (id bigint, k bigint, pad text) PARTITION BY RANGE (k)",
    )
    .await?;
    for (name, from, to) in [
      ("r8p8_part_1", 0, 500),
      ("r8p8_part_2", 500, 1000),
      ("r8p8_part_3", 1000, 2000),
    ] {
      exec(
        &mut session,
        &format!("CREATE TABLE {name} PARTITION OF r8p8_part FOR VALUES FROM ({from}) TO ({to})"),
      )
      .await?;
    }
    exec(
      &mut session,
      "INSERT INTO r8p8_part SELECT g, g, repeat('w', 512) FROM generate_series(1, 1200) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE INDEX r8p8_part_k ON r8p8_part(k)").await?;
    exec(&mut session, "COMMIT").await?;
    assert!(index_exists(&mut session, "r8p8_part_k").await?);
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_part WHERE k > 100").await?,
      "1100"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_gin_backfill_uses_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_docs (id bigint PRIMARY KEY, body text, pad text)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p8_docs SELECT g, CASE WHEN g % 10 = 0 THEN 'alpha needle' ELSE 'beta fill' END, repeat('q', 1024) FROM generate_series(1, 120) AS g",
    )
    .await?;
    exec(&mut session, "BEGIN").await?;
    exec(
      &mut session,
      "CREATE INDEX r8p8_docs_gin ON r8p8_docs USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(*) FROM r8p8_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'needle')",
      )
      .await?,
      "12"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_explicit_txn_backfill_rollback_savepoint_and_concurrently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p8_rb (id bigint PRIMARY KEY, k bigint)",
    )
    .await?;
    exec(&mut session, "INSERT INTO r8p8_rb VALUES (1, 10)").await?;

    // A successful backfill inside `BEGIN` is visible inside the txn and
    // cleanly reverted on `ROLLBACK`.
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "CREATE INDEX r8p8_rb_idx ON r8p8_rb(k)").await?;
    exec(&mut session, "INSERT INTO r8p8_rb VALUES (2, 20)").await?;
    assert!(index_exists(&mut session, "r8p8_rb_idx").await?);
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_rb WHERE k = 20").await?,
      "2"
    );
    exec(&mut session, "ROLLBACK").await?;
    assert!(!index_exists(&mut session, "r8p8_rb_idx").await?);
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r8p8_rb").await?,
      "1"
    );

    // Savepoint rollback undoes an in-transaction `CREATE INDEX` while keeping
    // the enclosing transaction open.
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "SAVEPOINT sp_idx").await?;
    exec(&mut session, "CREATE INDEX r8p8_rb_sp ON r8p8_rb(k)").await?;
    assert!(index_exists(&mut session, "r8p8_rb_sp").await?);
    exec(&mut session, "ROLLBACK TO SAVEPOINT sp_idx").await?;
    assert!(!index_exists(&mut session, "r8p8_rb_sp").await?);
    exec(
      &mut session,
      "CREATE UNIQUE INDEX r8p8_rb_idx ON r8p8_rb(k)",
    )
    .await?;
    exec(&mut session, "COMMIT").await?;
    assert!(index_exists(&mut session, "r8p8_rb_idx").await?);
    assert!(!index_exists(&mut session, "r8p8_rb_sp").await?);
    assert_eq!(
      scalar(&mut session, "SELECT id FROM r8p8_rb WHERE k = 10").await?,
      "1"
    );

    // `CREATE INDEX CONCURRENTLY` remains forbidden inside an explicit block.
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      err_state(
        &mut session,
        "CREATE INDEX CONCURRENTLY r8p8_rb_conc ON r8p8_rb(k)",
      )
      .await?,
      "25001"
    );
    exec(&mut session, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn run_embed(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql_text: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql_text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{sql_text}: {} ({})", diag.message, diag.sqlstate))?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  let mut rows = Vec::new();
  if let ExecOutput::RowSet(batch) = last {
    for row in batch.row_li {
      if let Some(Some(cell)) = row.first() {
        rows.push(String::from_utf8_lossy(cell).into_owned());
      }
    }
  }
  Ok(rows)
}

async fn embed_scalar(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql_text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = run_embed(session, sql_text).await?;
  rows
    .into_iter()
    .next()
    .ok_or_else(|| "expected one row".into())
}

async fn embed_index_exists(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  name: &str,
) -> Result<bool, Box<dyn error::Error>> {
  let count = embed_scalar(
    session,
    &format!("SELECT count(*) FROM pg_class WHERE relname = '{name}'"),
  )
  .await?;
  Ok(count != "0")
}

async fn embed_explain(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql_text: &str,
) -> Result<String, Box<dyn error::Error>> {
  Ok(run_embed(session, sql_text).await?.join("\n"))
}

#[test]
fn rv39_01_in_txn_index_and_gin_isolated_across_sessions_and_preserve_concurrent_ddl() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let id_a = try_auth_lookup(org.clone(), database.clone(), role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity;
    let id_b = try_auth_lookup(org, database, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), id_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), id_b);

    run_embed(
      &mut session_a,
      "CREATE TABLE rv39_t (id bigint PRIMARY KEY, k bigint, body text)",
    )
    .await?;
    run_embed(
      &mut session_a,
      "INSERT INTO rv39_t SELECT g, g * 10, CASE WHEN g = 1 THEN 'alpha one' ELSE repeat('pad', 40) END FROM generate_series(1, 2000) AS g",
    )
    .await?;
    run_embed(&mut session_a, "ANALYZE rv39_t").await?;
    run_embed(
      &mut session_a,
      "CREATE TABLE rv39_other (id bigint PRIMARY KEY, val text)",
    )
    .await?;
    run_embed(&mut session_a, "INSERT INTO rv39_other VALUES (1, 'init')").await?;

    let rv39_t_id = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "rv39_t")
      .ok_or("missing table rv39_t")?
      .meta
      .table_id
      .get();

    // Session A opens a transaction and creates both B-tree and GIN indexes without committing.
    run_embed(&mut session_a, "BEGIN").await?;
    run_embed(&mut session_a, "CREATE INDEX rv39_idx_k ON rv39_t(k)").await?;
    run_embed(
      &mut session_a,
      "CREATE INDEX rv39_idx_gin ON rv39_t USING gin (to_tsvector('simple', body))",
    )
    .await?;

    // Owning session observes its own uncommitted indexes.
    assert!(embed_index_exists(&mut session_a, "rv39_idx_k").await?);
    assert!(embed_index_exists(&mut session_a, "rv39_idx_gin").await?);
    let plan_a = embed_explain(&mut session_a, "EXPLAIN SELECT id FROM rv39_t WHERE k = 10").await?;
    assert!(
      plan_a.contains("rv39_idx_k"),
      "owning session EXPLAIN must see uncommitted index:\n{plan_a}"
    );
    assert_eq!(
      embed_scalar(&mut session_a, "SELECT id FROM rv39_t WHERE k = 10").await?,
      "1"
    );

    // Concurrent Session B on the same core must NOT see uncommitted indexes or Tier-2 GIN state.
    assert!(!embed_index_exists(&mut session_b, "rv39_idx_k").await?);
    assert!(!embed_index_exists(&mut session_b, "rv39_idx_gin").await?);
    assert!(!engine.tier2.has_gin(rv39_t_id));
    let plan_b = embed_explain(&mut session_b, "EXPLAIN SELECT id FROM rv39_t WHERE k = 10").await?;
    assert!(
      !plan_b.contains("rv39_idx_k"),
      "concurrent session must not see uncommitted index:\n{plan_b}"
    );

    // Session B commits both a write and DDL on `rv39_other` while Session A is open.
    run_embed(
      &mut session_b,
      "INSERT INTO rv39_other VALUES (2, 'b_other')",
    )
    .await?;
    run_embed(
      &mut session_b,
      "CREATE INDEX rv39_other_val_idx ON rv39_other(val)",
    )
    .await?;
    assert!(embed_index_exists(&mut session_b, "rv39_other_val_idx").await?);
    let epoch_after_b = engine.db_epoch(org_id, db_id);

    // Session A rolls back: zero epoch bumps and Session B's committed DDL must remain intact.
    run_embed(&mut session_a, "ROLLBACK").await?;
    assert_eq!(engine.db_epoch(org_id, db_id), epoch_after_b);
    assert!(embed_index_exists(&mut session_b, "rv39_other_val_idx").await?);
    assert!(!embed_index_exists(&mut session_a, "rv39_idx_k").await?);
    assert!(!embed_index_exists(&mut session_a, "rv39_idx_gin").await?);
    assert!(!embed_index_exists(&mut session_b, "rv39_idx_k").await?);
    assert!(!embed_index_exists(&mut session_b, "rv39_idx_gin").await?);
    assert!(!engine.tier2.has_gin(rv39_t_id));

    // Fresh committed GIN creation indexes Session B's committed row cleanly.
    run_embed(
      &mut session_b,
      "INSERT INTO rv39_t VALUES (2001, 20010, 'needle_b')",
    )
    .await?;
    run_embed(
      &mut session_b,
      "CREATE INDEX rv39_idx_gin ON rv39_t USING gin (to_tsvector('simple', body))",
    )
    .await?;
    assert_eq!(
      embed_scalar(
        &mut session_b,
        "SELECT count(*) FROM rv39_t WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'needle_b')",
      )
      .await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rv39_01_savepoint_and_commit_bump_catalog_epoch_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let id_a = try_auth_lookup(org.clone(), database.clone(), role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity;
    let id_b = try_auth_lookup(org, database, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), id_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), id_b);

    run_embed(
      &mut session_a,
      "CREATE TABLE rv39_sp (id bigint PRIMARY KEY, a bigint, b bigint, body text)",
    )
    .await?;
    run_embed(
      &mut session_a,
      "INSERT INTO rv39_sp VALUES (1, 10, 20, 'hello world')",
    )
    .await?;

    let rv39_sp_id = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "rv39_sp")
      .ok_or("missing table rv39_sp")?
      .meta
      .table_id
      .get();
    let epoch0 = engine.db_epoch(org_id, db_id);

    run_embed(&mut session_a, "BEGIN").await?;
    run_embed(&mut session_a, "CREATE INDEX rv39_sp_a ON rv39_sp(a)").await?;
    run_embed(&mut session_a, "SAVEPOINT sp1").await?;
    run_embed(&mut session_a, "CREATE INDEX rv39_sp_b ON rv39_sp(b)").await?;
    run_embed(
      &mut session_a,
      "CREATE INDEX rv39_sp_g_drop ON rv39_sp USING gin (to_tsvector('simple', body))",
    )
    .await?;
    assert_eq!(engine.db_epoch(org_id, db_id), epoch0);
    assert!(embed_index_exists(&mut session_a, "rv39_sp_b").await?);
    assert!(embed_index_exists(&mut session_a, "rv39_sp_g_drop").await?);
    assert!(!engine.tier2.has_gin(rv39_sp_id));

    // Rollback to savepoint discards post-savepoint B-tree and GIN indexes without bumping epoch.
    run_embed(&mut session_a, "ROLLBACK TO SAVEPOINT sp1").await?;
    assert_eq!(engine.db_epoch(org_id, db_id), epoch0);
    assert!(embed_index_exists(&mut session_a, "rv39_sp_a").await?);
    assert!(!embed_index_exists(&mut session_a, "rv39_sp_b").await?);
    assert!(!embed_index_exists(&mut session_a, "rv39_sp_g_drop").await?);
    assert!(!embed_index_exists(&mut session_b, "rv39_sp_a").await?);
    assert!(!engine.tier2.has_gin(rv39_sp_id));

    run_embed(&mut session_a, "CREATE INDEX rv39_sp_c ON rv39_sp(b)").await?;
    run_embed(
      &mut session_a,
      "CREATE INDEX rv39_sp_gin ON rv39_sp USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run_embed(
      &mut session_a,
      "INSERT INTO rv39_sp VALUES (2, 30, 40, 'second doc')",
    )
    .await?;
    assert_eq!(engine.db_epoch(org_id, db_id), epoch0);

    // Durable commit publishes all surviving indexes and advances catalog epoch exactly once.
    run_embed(&mut session_a, "COMMIT").await?;
    assert_eq!(engine.db_epoch(org_id, db_id), epoch0 + 1);
    assert!(engine.tier2.has_gin(rv39_sp_id));
    assert!(embed_index_exists(&mut session_b, "rv39_sp_a").await?);
    assert!(embed_index_exists(&mut session_b, "rv39_sp_c").await?);
    assert!(embed_index_exists(&mut session_b, "rv39_sp_gin").await?);
    assert!(!embed_index_exists(&mut session_b, "rv39_sp_b").await?);
    assert!(!embed_index_exists(&mut session_b, "rv39_sp_g_drop").await?);
    assert_eq!(
      embed_scalar(&mut session_b, "SELECT id FROM rv39_sp WHERE b = 40").await?,
      "2"
    );
    assert_eq!(
      embed_scalar(
        &mut session_b,
        "SELECT count(*) FROM rv39_sp WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'doc')",
      )
      .await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
