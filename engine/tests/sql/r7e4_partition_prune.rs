//! Declarative partition pruning in the SQL scan path.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use hio::MockRuntime;
use probe_store::{ProbeMetric, ProbeStore};

use crate::{probe_store, row::row_li, simple::exec, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn build(
  tag: &str,
) -> Result<(EmbedSqlSession<ProbeStore>, Rc<ProbeMetric>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
  let (org, db, role) = engine
    .seed(
      &format!("r7e4_{tag}"),
      &format!("r7e4_db_{tag}"),
      "admin",
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  Ok((EmbedSqlSession::new(engine, auth), metric))
}

async fn scan_delta(
  metric: &ProbeMetric,
  session: &mut EmbedSqlSession<ProbeStore>,
  query: &str,
) -> Result<(u64, Vec<Vec<Option<String>>>), Box<dyn error::Error>> {
  let before = metric.user_scan_req_cnt.get();
  let rows = row_li(session, query)
    .await
    .map_err(|err| -> Box<dyn error::Error> { err.into() })?;
  Ok((metric.user_scan_req_cnt.get().saturating_sub(before), rows))
}

#[test]
fn range_partition_prunes_static_predicates_and_falls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (mut session, metric) = build("range").await?;
    exec(
      &mut session,
      "CREATE TABLE pr (id bigint PRIMARY KEY, v text) PARTITION BY RANGE (id);
       CREATE TABLE pr_low PARTITION OF pr FOR VALUES FROM (0) TO (10);
       CREATE TABLE pr_mid PARTITION OF pr FOR VALUES FROM (10) TO (20);
       CREATE TABLE pr_high PARTITION OF pr FOR VALUES FROM (20) TO (30);
       INSERT INTO pr VALUES (1, 'low'), (12, 'mid'), (15, 'mid2'), (25, 'high');",
    )
    .await?;

    let (scan_cnt, rows) =
      scan_delta(&metric, &mut session, "SELECT v FROM pr WHERE id = 15").await?;
    assert_eq!(rows, vec![vec![Some(String::from("mid2"))]]);
    assert_eq!(scan_cnt, 1, "equality scans only the matching range leaf");

    let (scan_cnt, rows) = scan_delta(
      &metric,
      &mut session,
      "SELECT v FROM pr WHERE id >= 10 AND id < 20 ORDER BY id",
    )
    .await?;
    assert_eq!(
      rows,
      vec![
        vec![Some(String::from("mid"))],
        vec![Some(String::from("mid2"))],
      ]
    );
    assert_eq!(scan_cnt, 1, "range scans only the intersecting range leaf");

    let (scan_cnt, rows) = scan_delta(
      &metric,
      &mut session,
      "SELECT v FROM pr WHERE id IN (1, 25) ORDER BY id",
    )
    .await?;
    assert_eq!(
      rows,
      vec![
        vec![Some(String::from("low"))],
        vec![Some(String::from("high"))],
      ]
    );
    assert_eq!(scan_cnt, 2, "IN scans only the matching range leaves");

    let (scan_cnt, rows) = scan_delta(
      &metric,
      &mut session,
      "SELECT v FROM pr WHERE id > 5 AND id < 20 ORDER BY id",
    )
    .await?;
    assert_eq!(
      rows,
      vec![
        vec![Some(String::from("mid"))],
        vec![Some(String::from("mid2"))],
      ]
    );
    assert_eq!(
      scan_cnt, 2,
      "cross-boundary range scans both intersecting leaves"
    );

    let (scan_cnt, rows) =
      scan_delta(&metric, &mut session, "SELECT v FROM pr WHERE id > 5").await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(scan_cnt, 3, "unbounded range still touches every leaf");

    let (scan_cnt, rows) = scan_delta(
      &metric,
      &mut session,
      "SELECT v FROM pr WHERE id::text = '15'",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some(String::from("mid2"))]]);
    assert_eq!(
      scan_cnt, 3,
      "a cast on the partition key falls back to every leaf"
    );

    let (scan_cnt, rows) =
      scan_delta(&metric, &mut session, "SELECT v FROM pr WHERE id + 0 = 15").await?;
    assert_eq!(rows, vec![vec![Some(String::from("mid2"))]]);
    assert_eq!(
      scan_cnt, 3,
      "an unsupported key expression falls back to every leaf"
    );

    exec(
      &mut session,
      "PREPARE pr_q (bigint) AS SELECT v FROM pr WHERE id = $1",
    )
    .await?;
    let (scan_cnt, rows) = scan_delta(&metric, &mut session, "EXECUTE pr_q (15)").await?;
    assert_eq!(rows, vec![vec![Some(String::from("mid2"))]]);
    assert_eq!(
      scan_cnt, 1,
      "a bound runtime parameter prunes like its value"
    );

    let (scan_cnt, rows) = scan_delta(
      &metric,
      &mut session,
      "SELECT v FROM pr WHERE id = (SELECT 15)",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some(String::from("mid2"))]]);
    assert_eq!(
      scan_cnt, 3,
      "a subquery-derived predicate falls back to every leaf"
    );

    let explained = scan_delta(
      &metric,
      &mut session,
      "EXPLAIN ANALYZE SELECT v FROM pr WHERE id = 15",
    )
    .await?;
    assert_eq!(explained.0, 1, "EXPLAIN ANALYZE runs the pruned leaf scan");
    let plan: String = explained
      .1
      .into_iter()
      .filter_map(|row| row.into_iter().next().flatten())
      .collect::<Vec<_>>()
      .join("\n");
    assert!(plan.contains("Scan on pr"), "plan: {plan}");
    Ok(())
  })
}

#[test]
fn list_partition_prunes_static_predicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (mut session, metric) = build("list").await?;
    exec(
      &mut session,
      "CREATE TABLE pl (k text PRIMARY KEY, v int) PARTITION BY LIST (k);
       CREATE TABLE pl_a PARTITION OF pl FOR VALUES IN ('a');
       CREATE TABLE pl_b PARTITION OF pl FOR VALUES IN ('b');
       CREATE TABLE pl_c PARTITION OF pl FOR VALUES IN ('c', 'd');
       INSERT INTO pl VALUES ('a', 1), ('b', 2), ('d', 4);",
    )
    .await?;

    let (scan_cnt, rows) =
      scan_delta(&metric, &mut session, "SELECT v FROM pl WHERE k = 'b'").await?;
    assert_eq!(rows, vec![vec![Some(String::from("2"))]]);
    assert_eq!(scan_cnt, 1, "list equality scans only the matching leaf");

    let (scan_cnt, rows) = scan_delta(
      &metric,
      &mut session,
      "SELECT v FROM pl WHERE k IN ('a', 'd') ORDER BY v",
    )
    .await?;
    assert_eq!(
      rows,
      vec![vec![Some(String::from("1"))], vec![Some(String::from("4"))],]
    );
    assert_eq!(scan_cnt, 2, "list IN scans only the matching leaves");

    let (scan_cnt, rows) = scan_delta(
      &metric,
      &mut session,
      "SELECT v FROM pl WHERE k > 'a' ORDER BY v",
    )
    .await?;
    assert_eq!(
      rows,
      vec![vec![Some(String::from("2"))], vec![Some(String::from("4"))],]
    );
    assert_eq!(
      scan_cnt, 2,
      "list range skips the leaf whose tuple is below the bound"
    );

    let (scan_cnt, rows) =
      scan_delta(&metric, &mut session, "SELECT v FROM pl WHERE k = 'd'").await?;
    assert_eq!(rows, vec![vec![Some(String::from("4"))]]);
    assert_eq!(
      scan_cnt, 1,
      "a multi-value list leaf is still selected once"
    );
    Ok(())
  })
}
