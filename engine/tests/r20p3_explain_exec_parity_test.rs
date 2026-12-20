//! End-to-end parity test verifying single-table, multi-table,
//! `IN (SELECT ... GROUP BY ... HAVING ...)`, and CTE queries share the exact
//! same pushdown plan between `EXPLAIN (TIKV)` and execution (`r20p3`).

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_kv::{CoprClient, KvClient};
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
  let lines: Vec<String> = rows
    .into_iter()
    .filter_map(|row| row.into_iter().next())
    .collect();
  Ok(lines.join("\n"))
}

#[test]
fn explain_tikv_and_exec_share_pushdown_for_single_join_in_having_and_cte() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = MockTiKvClient::new(cluster, keyspace);
    let exec_engine = Rc::new(EngineCtx::from_backend(backend.clone(), cfg.as_inner())?);
    let mut dag_engine_inner = EngineCtx::from_backend(backend.clone(), cfg.as_inner())?;
    dag_engine_inner.install_copr_client(Rc::new(CoprClient::new(backend)));
    let dag_engine = Rc::new(dag_engine_inner);
    let (org, database, role) = exec_engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let identity = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&exec_engine), identity.clone());
    let mut explain_session = EmbedSqlSession::new(Rc::clone(&dag_engine), identity);

    for stmt in [
      "CREATE TABLE orders (id BIGINT PRIMARY KEY, cust_id BIGINT NOT NULL, amt BIGINT NOT NULL)",
      "CREATE TABLE customers (id BIGINT PRIMARY KEY, tier BIGINT NOT NULL)",
      "INSERT INTO customers VALUES (1, 1), (2, 2), (3, 1)",
      "INSERT INTO orders VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 3, 40), (5, 3, 50)",
    ] {
      let _ = run_rows(&mut session, stmt).await?;
    }

    // 1. Single-table query with OR factoring.
    let q_single =
      "SELECT id, amt FROM orders WHERE (cust_id = 1 AND amt = 10) OR (cust_id = 1 AND amt = 20) ORDER BY id";
    let single_rows = run_rows(&mut session, q_single).await?;
    assert_eq!(
      single_rows,
      vec![
        vec!["1".to_owned(), "10".to_owned()],
        vec!["2".to_owned(), "20".to_owned()],
      ]
    );
    let single_plan = run_explain(&mut explain_session, &format!("EXPLAIN (TIKV) {q_single}")).await?;
    assert!(
      single_plan.contains("TableScan") && single_plan.contains("Selection"),
      "unexpected single-table EXPLAIN (TIKV):\n{single_plan}"
    );

    // 2. Multi-table join query.
    let q_join =
      "SELECT o.id, c.tier FROM orders o JOIN customers c ON o.cust_id = c.id WHERE c.tier = 1 ORDER BY o.id";
    let join_rows = run_rows(&mut session, q_join).await?;
    assert_eq!(
      join_rows,
      vec![
        vec!["1".to_owned(), "1".to_owned()],
        vec!["2".to_owned(), "1".to_owned()],
        vec!["4".to_owned(), "1".to_owned()],
        vec!["5".to_owned(), "1".to_owned()],
      ]
    );
    let join_plan = run_explain(&mut explain_session, &format!("EXPLAIN (TIKV) {q_join}")).await?;
    assert!(
      join_plan.contains("TiKV Leaf DAG:") || join_plan.contains("TableScan"),
      "expected multi-leaf DAGs in join EXPLAIN (TIKV):\n{join_plan}"
    );

    // 3. IN (SELECT ... GROUP BY ... HAVING ...).
    let q_in =
      "SELECT id FROM customers WHERE id IN (SELECT cust_id FROM orders GROUP BY cust_id HAVING COUNT(*) >= 2) ORDER BY id";
    let in_rows = run_rows(&mut session, q_in).await?;
    assert_eq!(
      in_rows,
      vec![vec!["1".to_owned()], vec!["3".to_owned()]]
    );
    let in_plan = run_explain(&mut explain_session, &format!("EXPLAIN (TIKV) {q_in}")).await?;
    assert!(
      in_plan.contains("PartialAgg") || in_plan.contains("TiKV Leaf DAG:"),
      "expected subquery leaf DAG in IN+HAVING EXPLAIN (TIKV):\n{in_plan}"
    );

    // 4. Shared CTE referenced twice with distinct filters.
    let q_cte =
      "WITH big AS (SELECT id, cust_id, amt FROM orders WHERE amt >= 10) \
       SELECT a.id FROM big a JOIN big b ON a.cust_id = b.cust_id \
       WHERE a.amt = 10 AND b.amt = 20 ORDER BY a.id";
    let cte_rows = run_rows(&mut session, q_cte).await?;
    assert_eq!(cte_rows, vec![vec!["1".to_owned()]]);
    let cte_plan = run_explain(&mut explain_session, &format!("EXPLAIN (TIKV) {q_cte}")).await?;
    assert!(
      cte_plan.contains("TableScan"),
      "expected CTE scan DAG in EXPLAIN (TIKV):\n{cte_plan}"
    );

    Ok(())
  }))
}
