//! End-to-end tests verifying cost-based secondary-index access selection and
//! planner-driven join algorithm selection (`r20p2`).

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_plan::stats::{AnalyzeColumnResp, AnalyzeResp, encode_sample};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_rows<B: KvStore + Clone + 'static>(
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

async fn run_explain<B: KvStore + Clone + 'static>(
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

async fn put_sys_stats<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_name: &str,
  row_cnt: u64,
  col_spec_li: &[(i64, u64)],
) -> TestResult {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table_name)
    .map(|entry| entry.meta.clone())
    .ok_or_else(|| format!("missing table {table_name}"))?;
  let resp = AnalyzeResp {
    table_id: meta.phys_table_id,
    row_cnt,
    column_li: col_spec_li
      .iter()
      .map(|&(column_id, ndv)| AnalyzeColumnResp {
        column_id,
        row_cnt,
        null_cnt: 0,
        ndv,
        histogram: None,
        sketch: None,
        distribution: Default::default(),
        mcv_li: Vec::new(),
      })
      .collect(),
  };
  let key = stats_key(org_id, db_id, meta.phys_table_id, TABLE_STAT_COL);
  let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
  txn.put(
    &key,
    &encode_sample(resp.table_id, resp.row_cnt, &resp.column_li),
  )?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn stats_driven_access_path_and_join_selection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = cluster.scoped(keyspace.clone());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      backend,
      keyspace,
      cfg.as_inner(),
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let identity = try_auth_lookup(org, database, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);

    for stmt in [
      "CREATE TABLE items (id BIGINT PRIMARY KEY, bucket BIGINT NOT NULL, grp BIGINT NOT NULL, payload TEXT NOT NULL)",
      "CREATE INDEX idx_items_bucket ON items (bucket)",
      "CREATE INDEX idx_items_grp ON items (grp)",
      "CREATE TABLE small_probe (id BIGINT PRIMARY KEY, item_id BIGINT NOT NULL)",
      "CREATE TABLE big_probe (id BIGINT PRIMARY KEY, item_id BIGINT NOT NULL)",
      "INSERT INTO items SELECT g, g % 2, g, 'payload-' || g::text FROM generate_series(1, 50) AS g",
      "INSERT INTO small_probe SELECT g, g FROM generate_series(1, 5) AS g",
      "INSERT INTO big_probe SELECT g, g FROM generate_series(1, 50) AS g",
    ] {
      let _ = run_rows(&mut session, stmt).await?;
    }

    // Seed production-scale SYS_STATS so cost comparisons reflect real page/RPC costs.
    put_sys_stats(
      &engine,
      org_id,
      db_id,
      "items",
      50_000,
      &[(1, 50_000), (2, 2), (3, 50_000)],
    )
    .await?;
    put_sys_stats(&engine, org_id, db_id, "small_probe", 5, &[(1, 5), (2, 5)]).await?;
    put_sys_stats(
      &engine,
      org_id,
      db_id,
      "big_probe",
      50_000,
      &[(1, 50_000), (2, 50_000)],
    )
    .await?;

    // 1. Low-selectivity equality predicate (~50% rows) must pick Seq Scan.
    let low_sel_explain = run_explain(
      &mut session,
      "EXPLAIN SELECT id, payload FROM items WHERE bucket = 0",
    )
    .await?;
    assert!(
      low_sel_explain.contains("Seq Scan") && !low_sel_explain.contains("Index Scan"),
      "expected Seq Scan for low-selectivity predicate, got:\n{low_sel_explain}"
    );
    let low_sel_cnt = run_rows(
      &mut session,
      "SELECT count(*) FROM items WHERE bucket = 0",
    )
    .await?;
    assert_eq!(low_sel_cnt, vec![vec![String::from("25")]]);

    // 2. High-selectivity equality predicate (1/50000 rows) must pick Index Scan.
    let high_sel_explain = run_explain(
      &mut session,
      "EXPLAIN SELECT id, payload FROM items WHERE grp = 42",
    )
    .await?;
    assert!(
      high_sel_explain.contains("Index Scan") || high_sel_explain.contains("Index Only Scan"),
      "expected Index Scan for high-selectivity predicate, got:\n{high_sel_explain}"
    );
    let high_sel_rows = run_rows(
      &mut session,
      "SELECT id, payload FROM items WHERE grp = 42",
    )
    .await?;
    assert_eq!(
      high_sel_rows,
      vec![vec![String::from("42"), String::from("payload-42")]]
    );

    // 3. Large outer table joined to PK table uses HashJoin and returns exact rows.
    let big_join_explain = run_explain(
      &mut session,
      "EXPLAIN SELECT b.id, i.id FROM big_probe b JOIN items i ON b.item_id = i.id",
    )
    .await?;
    assert!(
      big_join_explain.contains("Hash Join"),
      "expected Hash Join for big_probe JOIN items, got:\n{big_join_explain}"
    );
    let big_join_cnt = run_rows(
      &mut session,
      "SELECT count(*) FROM big_probe b JOIN items i ON b.item_id = i.id",
    )
    .await?;
    assert_eq!(big_join_cnt, vec![vec![String::from("50")]]);

    // 4. Small outer table joined to large PK table returns exact rows.
    let small_join_rows = run_rows(
      &mut session,
      "SELECT s.id, i.payload FROM small_probe s JOIN items i ON s.item_id = i.id ORDER BY s.id",
    )
    .await?;
    assert_eq!(small_join_rows.len(), 5);
    assert_eq!(
      small_join_rows[0],
      vec![String::from("1"), String::from("payload-1")]
    );
    assert_eq!(
      small_join_rows[4],
      vec![String::from("5"), String::from("payload-5")]
    );

    Ok(())
  }))
}
