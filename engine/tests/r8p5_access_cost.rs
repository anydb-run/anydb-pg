//! r8p5 end-to-end access-path coverage: unique point lookups, repeatable
//! NULLs, covering and non-covering scans, swapped distributions/index ids,
//! partitioned tables, concurrent sessions and deterministic stage counters.

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, SessionHandle, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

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

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

fn col_values(out: &QueryOutcome, col: usize) -> Vec<String> {
  (0..out.row_li.len())
    .map(|row| cell(out, row, col))
    .collect()
}

async fn explain(
  session: &mut SessionHandle<ScopedMemKvStore>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = exec(session, &format!("EXPLAIN {query}")).await?;
  Ok(col_values(&out, 0).join("\n"))
}

#[test]
fn r8p5_sql_access_paths_cover_unique_nulls_covering_swaps_partition_and_writers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    let mut writer = instance.session()?;

    // Unique index on a nullable column keeps repeated NULLs while one
    // non-NULL equality value still proves the point-lookup bound.
    exec(
      &mut session,
      "CREATE TABLE r8p5_u (id bigint PRIMARY KEY, k bigint, note text)",
    )
    .await?;
    exec(&mut session, "CREATE UNIQUE INDEX r8p5_u_k ON r8p5_u (k)").await?;
    exec(
      &mut session,
      "INSERT INTO r8p5_u VALUES (1, NULL, 'n1'), (2, NULL, 'n2'), (3, 10, 'ten'), (4, 20, 'twenty')",
    )
    .await?;
    let nulls = exec(&mut session, "SELECT id FROM r8p5_u WHERE k IS NULL ORDER BY id").await?;
    assert_eq!(col_values(&nulls, 0), ["1", "2"]);
    let point = exec(
      &mut session,
      "SELECT id, note FROM r8p5_u WHERE k = 10",
    )
    .await?;
    assert_eq!(col_values(&point, 0), ["3"]);
    assert_eq!(cell(&point, 0, 1), "ten");
    let plan = explain(&mut session, "SELECT id, note FROM r8p5_u WHERE k = 10").await?;
    assert!(plan.contains("r8p5_u_k"), "unique point should use r8p5_u_k: {plan}");

    // Covering index serves all projected columns; the non-covering path still
    // returns the same rows through the base table.
    exec(
      &mut session,
      "CREATE TABLE r8p5_c (id bigint PRIMARY KEY, a bigint, b bigint, payload text)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE INDEX r8p5_c_ab ON r8p5_c (a, b) INCLUDE (payload)",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO r8p5_c VALUES (1, 1, 1, 'p1'), (2, 1, 2, 'p2'), (3, 2, 1, 'p3')",
    )
    .await?;
    let covered = exec(
      &mut session,
      "SELECT a, b, payload FROM r8p5_c WHERE a = 1 AND b = 2",
    )
    .await?;
    assert_eq!(col_values(&covered, 2), ["p2"]);
    let plan = explain(
      &mut session,
      "SELECT a, b, payload FROM r8p5_c WHERE a = 1 AND b = 2",
    )
    .await?;
    assert!(plan.contains("r8p5_c_ab"), "covering index missing: {plan}");
    let lookup = exec(
      &mut session,
      "SELECT id, payload FROM r8p5_c WHERE a = 1",
    )
    .await?;
    assert_eq!(col_values(&lookup, 0), ["1", "2"]);

    // Swapping the predicate distribution and index creation order must keep
    // the row result exact while the deterministic same-bound tie follows the
    // lower index id, not the data layout or a fixed weight.
    for (tag, first_col, second_col, rows_a, rows_b) in [
      (
        "fwd",
        "a",
        "b",
        "(1,1,1,1),(2,1,2,2),(3,2,1,3)",
        "(1,1,1,1),(2,2,1,2),(3,2,2,3)",
      ),
      (
        "rev",
        "b",
        "a",
        "(1,1,1,1),(2,2,1,2),(3,2,2,3)",
        "(1,1,1,1),(2,1,2,2),(3,2,1,3)",
      ),
    ] {
      let table = format!("r8p5_swap_{tag}");
      exec(
        &mut session,
        &format!(
          "CREATE TABLE {table} (id bigint PRIMARY KEY, a bigint, b bigint, pad text);\
           CREATE INDEX {table}_{second_col} ON {table} ({second_col});\
           CREATE INDEX {table}_{first_col} ON {table} ({first_col});\
           INSERT INTO {table} VALUES {rows_a}"
        ),
      )
      .await?;
      let first = exec(
        &mut session,
        &format!("SELECT id, pad FROM {table} WHERE a = 1 AND b = 1 ORDER BY id"),
      )
      .await?;
      assert_eq!(col_values(&first, 0), ["1"]);
      let plan = explain(
        &mut session,
        &format!("SELECT id, pad FROM {table} WHERE a = 1 AND b = 1 ORDER BY id"),
      )
      .await?;
      assert!(
        plan.contains(&format!("{table}_{second_col}")),
        "lower-id index should win the same-bound tie: {plan}"
      );
      // Rebalance the data so the other predicate carries the wider prefix.
      exec(
        &mut session,
        &format!("DELETE FROM {table}; INSERT INTO {table} VALUES {rows_b}"),
      )
      .await?;
      let second = exec(
        &mut session,
        &format!("SELECT id, pad FROM {table} WHERE a = 1 AND b = 1 ORDER BY id"),
      )
      .await?;
      assert_eq!(col_values(&second, 0), ["1"]);
    }

    // Partitioned tables keep pruning exact row sets even when a secondary
    // index is present on the partitioned schema.
    exec(
      &mut session,
      "CREATE TABLE r8p5_p (id bigint PRIMARY KEY, k bigint, note text) PARTITION BY RANGE (id);\
       CREATE TABLE r8p5_p_low PARTITION OF r8p5_p FOR VALUES FROM (0) TO (10);\
       CREATE TABLE r8p5_p_high PARTITION OF r8p5_p FOR VALUES FROM (10) TO (20);\
       CREATE INDEX r8p5_p_k ON r8p5_p (k);\
       INSERT INTO r8p5_p VALUES (1, 7, 'low'), (11, 7, 'high'), (12, 8, 'other');",
    )
    .await?;
    let part = exec(
      &mut session,
      "SELECT id, note FROM r8p5_p WHERE k = 7 ORDER BY id",
    )
    .await?;
    assert_eq!(col_values(&part, 0), ["1", "11"]);
    assert_eq!(col_values(&part, 1), ["low", "high"]);

    // Concurrent sessions and index maintenance: a committed writer update is
    // immediately visible through the unique index to another session.
    exec(
      &mut writer,
      "UPDATE r8p5_u SET k = 30, note = 'thirty' WHERE id = 3",
    )
    .await?;
    let stale_key = exec(&mut session, "SELECT id FROM r8p5_u WHERE k = 10").await?;
    assert!(stale_key.row_li.is_empty());
    let fresh_key = exec(&mut session, "SELECT id, note FROM r8p5_u WHERE k = 30").await?;
    assert_eq!(col_values(&fresh_key, 0), ["3"]);
    assert_eq!(cell(&fresh_key, 0, 1), "thirty");
    exec(&mut writer, "INSERT INTO r8p5_u VALUES (5, 40, 'forty')").await?;
    let inserted = exec(&mut session, "SELECT id FROM r8p5_u WHERE k = 40").await?;
    assert_eq!(col_values(&inserted, 0), ["5"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn embed_row_li(
  session: &mut EmbedSqlSession<ProbeStore>,
  query: &str,
) -> Result<Vec<Vec<String>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = session
    .execute_simple(query, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
          })
          .collect()
      })
      .collect(),
  )
}

async fn counter_session()
-> Result<(EmbedSqlSession<ProbeStore>, Rc<ProbeMetric>), Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
  let (org, db, role) = engine
    .seed(
      "r8p5_counter",
      "r8p5_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  Ok((EmbedSqlSession::new(engine, auth), metric))
}

#[test]
fn r8p5_stage_counters_match_unique_covering_and_scan_paths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (mut session, metric) = counter_session().await?;
    for sql_text in [
      "CREATE TABLE r8p5_m (id bigint PRIMARY KEY, a bigint, b bigint, payload text)",
      "CREATE UNIQUE INDEX r8p5_m_a ON r8p5_m (a)",
      "CREATE INDEX r8p5_m_cov ON r8p5_m (b) INCLUDE (payload)",
      "INSERT INTO r8p5_m VALUES (1, 10, 1, 'ten'), (2, 20, 2, 'twenty'), (3, 30, 3, 'thirty')",
    ] {
      embed_row_li(&mut session, sql_text).await?;
    }

    let before = metric.user_scan_req_cnt.get();
    let point = embed_row_li(&mut session, "SELECT a FROM r8p5_m WHERE id = 2").await?;
    assert_eq!(point[0][0], "20");
    assert_eq!(
      metric.user_scan_req_cnt.get().saturating_sub(before),
      0,
      "primary-key point lookup must not issue a scan"
    );

    let plan = embed_row_li(
      &mut session,
      "EXPLAIN SELECT b, payload FROM r8p5_m WHERE b = 1",
    )
    .await?;
    let plan_text = plan
      .iter()
      .map(|row| row[0].as_str())
      .collect::<Vec<_>>()
      .join("\n");
    let before = metric.user_scan_req_cnt.get();
    let covered = embed_row_li(&mut session, "SELECT b, payload FROM r8p5_m WHERE b = 1").await?;
    assert_eq!(covered[0][1], "ten");
    let delta = metric.user_scan_req_cnt.get().saturating_sub(before);
    assert!(
      plan_text.contains("Index Only Scan") && plan_text.contains("r8p5_m_cov"),
      "covering path must avoid base-table fetch: {plan_text}"
    );
    assert!(
      delta >= 1,
      "covering lookup must issue at least one scan stage"
    );

    let before = metric.user_scan_req_cnt.get();
    let full = embed_row_li(&mut session, "SELECT id FROM r8p5_m").await?;
    assert_eq!(full.len(), 3);
    assert_eq!(
      metric.user_scan_req_cnt.get().saturating_sub(before),
      1,
      "full table scan is one scan stage"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
