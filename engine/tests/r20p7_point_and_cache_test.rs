//! End-to-end tests for `r20p7`: unique secondary index and `FOR UPDATE` point
//! lookups, `EXPLAIN` visibility of `PointGet`/`BatchPointGet`, relaxed point
//! update eligibility with unrelated secondary indexes, numeric plan-cache
//! template reuse, and metadata-driven `pg_attribute` point lookups.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_rows<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult<Vec<Vec<String>>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  let mut rows = Vec::new();
  if let ExecOutput::RowSet(batch) = last {
    for row in batch.row_li {
      rows.push(
        row
          .iter()
          .map(|cell| {
            cell
              .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
              .unwrap_or_else(|| "NULL".to_owned())
          })
          .collect(),
      );
    }
  }
  Ok(rows)
}

async fn run_explain<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult<String> {
  let rows = run_rows(session, sql).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next())
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

#[test]
fn point_get_explain_unique_index_for_update_update_and_numeric_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = MockTiKvClient::new(cluster.clone(), keyspace);
    let engine = Rc::new(EngineCtx::from_backend(backend, cfg.as_inner())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let identity = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);

    for stmt in [
      "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT NOT NULL, score BIGINT NOT NULL, note TEXT)",
      "CREATE UNIQUE INDEX idx_users_email ON users (email)",
      "CREATE INDEX idx_users_score ON users (score)",
      "INSERT INTO users VALUES (1, 'a@example.com', 10, 'one'), (2, 'b@example.com', 20, 'two'), (3, 'c@example.com', 30, 'three')",
    ] {
      let _ = run_rows(&mut session, stmt).await?;
    }

    // 1. Primary-key PointGet and BatchPointGet appear in EXPLAIN and execute cleanly.
    let pk_explain = run_explain(&mut session, "EXPLAIN SELECT note FROM users WHERE id = 1").await?;
    assert!(pk_explain.contains("PointGet on users"), "got:\n{pk_explain}");
    let batch_explain =
      run_explain(&mut session, "EXPLAIN SELECT note FROM users WHERE id IN (1, 2)").await?;
    assert!(
      batch_explain.contains("BatchPointGet on users (keys=2)"),
      "got:\n{batch_explain}"
    );

    // 2. Unique secondary-index PointGet appears in EXPLAIN and skips full table scan.
    let idx_explain = run_explain(
      &mut session,
      "EXPLAIN SELECT id, note FROM users WHERE email = 'b@example.com'",
    )
    .await?;
    assert!(
      idx_explain.contains("PointGet on users using idx_users_email"),
      "got:\n{idx_explain}"
    );
    // Warm once so catalog/stats initialization does not skew the point-lookup scan count.
    let _ = run_rows(
      &mut session,
      "SELECT id, note FROM users WHERE email = 'b@example.com'",
    )
    .await?;
    let scan_before = cluster.scan_call_cnt();
    let by_email = run_rows(
      &mut session,
      "SELECT id, note FROM users WHERE email = 'b@example.com'",
    )
    .await?;
    assert_eq!(by_email, vec![vec![String::from("2"), String::from("two")]]);
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      0,
      "unique secondary-index point lookup must not scan the table"
    );

    // 3. `FOR UPDATE` point lookup executes under a lock and annotates EXPLAIN.
    let lock_explain = run_explain(
      &mut session,
      "EXPLAIN SELECT note FROM users WHERE id = 1 FOR UPDATE",
    )
    .await?;
    assert!(
      lock_explain.contains("PointGet on users (FOR UPDATE)"),
      "got:\n{lock_explain}"
    );
    let locked_rows = run_rows(
      &mut session,
      "SELECT note FROM users WHERE id = 1 FOR UPDATE",
    )
    .await?;
    assert_eq!(locked_rows, vec![vec![String::from("one")]]);

    // 4. Updating a column untouched by any secondary index keeps indexes consistent.
    let _ = run_rows(&mut session, "UPDATE users SET note = 'updated-2' WHERE id = 2").await?;
    let after_upd = run_rows(
      &mut session,
      "SELECT note FROM users WHERE email = 'b@example.com'",
    )
    .await?;
    assert_eq!(after_upd, vec![vec![String::from("updated-2")]]);
    let after_upd_score =
      run_rows(&mut session, "SELECT note FROM users WHERE score = 20").await?;
    assert_eq!(after_upd_score, vec![vec![String::from("updated-2")]]);

    // Updating an indexed column still falls back and maintains the index.
    let _ = run_rows(&mut session, "UPDATE users SET score = 25 WHERE id = 2").await?;
    let old_score = run_rows(&mut session, "SELECT id FROM users WHERE score = 20").await?;
    assert!(old_score.is_empty());
    let new_score = run_rows(&mut session, "SELECT id FROM users WHERE score = 25").await?;
    assert_eq!(new_score, vec![vec![String::from("2")]]);

    // 5. Numeric literals share one cached plan template without evicting each other.
    engine.clear_plan_cache();
    let r1 = run_rows(&mut session, "SELECT note FROM users WHERE id = 1").await?;
    let cache_len_after_first = engine.plan_cache_len();
    let r2 = run_rows(&mut session, "SELECT note FROM users WHERE id = 2").await?;
    let r3 = run_rows(&mut session, "SELECT note FROM users WHERE id = 3").await?;
    assert_eq!(r1, vec![vec![String::from("one")]]);
    assert_eq!(r2, vec![vec![String::from("updated-2")]]);
    assert_eq!(r3, vec![vec![String::from("three")]]);
    assert_eq!(
      engine.plan_cache_len(),
      cache_len_after_first,
      "distinct numeric literals must reuse one cached template"
    );

    let in1 = run_rows(
      &mut session,
      "SELECT id FROM users WHERE id IN (1, 2) ORDER BY 1",
    )
    .await?;
    let in_cache_len = engine.plan_cache_len();
    let in2 = run_rows(
      &mut session,
      "SELECT id FROM users WHERE id IN (2, 3) ORDER BY 1",
    )
    .await?;
    assert_eq!(in1, vec![vec![String::from("1")], vec![String::from("2")]]);
    assert_eq!(in2, vec![vec![String::from("2")], vec![String::from("3")]]);
    assert_eq!(
      engine.plan_cache_len(),
      in_cache_len,
      "IN-list numeric literals with protected ORDER BY position must share one template"
    );

    // 6. Metadata-driven `pg_attribute` point lookup returns exact columns.
    let attr_rows = run_rows(
      &mut session,
      "SELECT a.attname FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid WHERE c.relname = 'users' AND a.attnum > 0 ORDER BY a.attnum",
    )
    .await?;
    assert_eq!(
      attr_rows,
      vec![
        vec![String::from("id")],
        vec![String::from("email")],
        vec![String::from("score")],
        vec![String::from("note")],
      ]
    );

    Ok(())
  }))
}
