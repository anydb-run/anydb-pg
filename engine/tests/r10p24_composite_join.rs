//! r10p24 PostgreSQL adapter checks for composite primary/unique key join
//! selectivity feeding `EXPLAIN` row estimates.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, Datum, OrgId, PgDiag, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::TableMeta;
use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_plan::stats::{AnalyzeColumnResp, AnalyzeResp, encode_sample, frequency_key};
use hio::MockRuntime;
use hio_sync::AbortSource;
type TestResult = Result<(), Box<dyn error::Error>>;
type ColStatSpec<'a> = (i64, u64, &'a [(&'a str, u64)]);

struct TestDb {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  session: EmbedSqlSession<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
}

impl TestDb {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let lookup = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids");
    let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
    Ok(Self {
      engine,
      session,
      org_id,
      db_id,
    })
  }

  fn table_meta(&self, name: &str) -> Result<TableMeta, Box<dyn error::Error>> {
    self
      .engine
      .probe()
      .dir
      .borrow()
      .table(self.org_id, self.db_id, name)
      .map(|entry| entry.meta.clone())
      .ok_or_else(|| format!("missing table {name}").into())
  }

  async fn exec(&mut self, sql: &str) -> Result<(), Box<dyn error::Error>> {
    let abort = AbortSource::new();
    self
      .session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    Ok(())
  }

  async fn rows(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
    let abort = AbortSource::new();
    let out = self
      .session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    let Some(ExecOutput::RowSet(batch)) = out.into_iter().last() else {
      return Ok(Vec::new());
    };
    Ok(
      batch
        .row_li
        .iter()
        .map(|row| {
          row
            .iter()
            .map(|cell| cell.map(|b| String::from_utf8_lossy(b).into_owned()))
            .collect()
        })
        .collect(),
    )
  }

  async fn explain(&mut self, sql: &str) -> Result<String, Box<dyn error::Error>> {
    let rows = self.rows(&format!("EXPLAIN {sql}")).await?;
    Ok(
      rows
        .into_iter()
        .filter_map(|row| row.into_iter().next().flatten())
        .collect::<Vec<_>>()
        .join("\n"),
    )
  }

  async fn put_sys_stats(
    &self,
    table_name: &str,
    row_cnt: u64,
    col_spec_li: &[ColStatSpec<'_>],
  ) -> Result<(), Box<dyn error::Error>> {
    let meta = self.table_meta(table_name)?;
    let resp = AnalyzeResp {
      table_id: meta.phys_table_id,
      row_cnt,
      column_li: col_spec_li
        .iter()
        .map(|&(column_id, ndv, mcv)| AnalyzeColumnResp {
          column_id,
          row_cnt,
          null_cnt: 0,
          ndv,
          histogram: None,
          sketch: None,
          distribution: Default::default(),
          mcv_li: mcv
            .iter()
            .map(|&(k, c)| {
              let buf = frequency_key(Datum::Text(k), SqlType::Text).unwrap();
              (buf.into_vec(), c)
            })
            .collect(),
        })
        .collect(),
    };
    let key = stats_key(self.org_id, self.db_id, meta.phys_table_id, TABLE_STAT_COL);
    let mut txn = self.engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    txn.put(
      &key,
      &encode_sample(resp.table_id, resp.row_cnt, &resp.column_li),
    )?;
    txn.commit().await?;
    Ok(())
  }
}

fn diag(err: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", err.message, err.sqlstate).into()
}

fn s(value: &str) -> Option<String> {
  Some(value.to_owned())
}

fn root_rows(explain: &str) -> Option<f64> {
  let first = explain.lines().next()?;
  let idx = first.find("rows=")?;
  let rest = &first[idx + 5..];
  let end = rest
    .find(|c: char| !c.is_ascii_digit() && c != '.')
    .unwrap_or(rest.len());
  rest[..end].parse::<f64>().ok()
}

#[test]
fn composite_primary_key_join_estimates_unique_side_rows_and_executes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE lineitem (l_partkey int4, l_suppkey int4, l_extendedprice int4)")
      .await?;
    db.exec(
      "CREATE TABLE partsupp (ps_partkey int4, ps_suppkey int4, ps_supplycost int4, \
       PRIMARY KEY (ps_partkey, ps_suppkey))",
    )
    .await?;
    db.exec("CREATE TABLE part (p_partkey int4 PRIMARY KEY, p_size int4)")
      .await?;
    db.exec("INSERT INTO lineitem VALUES (1, 10, 100), (1, 20, 200), (2, 10, 300)")
      .await?;
    db.exec("INSERT INTO partsupp VALUES (1, 10, 5), (1, 20, 6), (2, 10, 7)")
      .await?;
    db.exec("INSERT INTO part VALUES (1, 15), (2, 20)").await?;

    db.put_sys_stats(
      "lineitem",
      6_001_215,
      &[(1, 200_000, &[]), (2, 10_000, &[]), (3, 1_000, &[])],
    )
    .await?;
    db.put_sys_stats(
      "partsupp",
      800_000,
      &[(1, 200_000, &[]), (2, 10_000, &[]), (3, 1_000, &[])],
    )
    .await?;
    db.put_sys_stats("part", 200_000, &[(1, 200_000, &[]), (2, 50, &[])])
      .await?;

    let sql = "\
      SELECT l_partkey, ps_suppkey, p_size \
      FROM lineitem, partsupp, part \
      WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey \
        AND l_partkey = p_partkey AND p_size = 15 \
      ORDER BY l_partkey, ps_suppkey";
    assert_eq!(
      db.rows(sql).await?,
      vec![
        vec![s("1"), s("10"), s("15")],
        vec![s("1"), s("20"), s("15")],
      ]
    );
    let explain = db.explain(sql).await?;
    assert!(
      explain.contains("Hash Join"),
      "missing hash join: {explain}"
    );
    let rows = root_rows(&explain).ok_or("missing root rows estimate")?;
    assert!(
      rows > 50_000.0 && rows < 200_000.0,
      "composite PK join must not collapse to a tiny estimate, got {rows}\n{explain}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn composite_unique_index_join_estimates_unique_side_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE uk (x int4, y int4)").await?;
    db.exec("CREATE UNIQUE INDEX uk_xy ON uk (x, y)").await?;
    db.exec("CREATE TABLE probe (x int4, y int4)").await?;
    db.exec("INSERT INTO uk VALUES (1, 1), (2, 2)").await?;
    db.exec("INSERT INTO probe VALUES (1, 1), (1, 2), (2, 2)")
      .await?;
    db.put_sys_stats("uk", 1_000, &[(1, 100, &[]), (2, 100, &[])])
      .await?;
    db.put_sys_stats("probe", 10_000, &[(1, 100, &[]), (2, 100, &[])])
      .await?;

    let sql = "SELECT uk.x, uk.y FROM uk, probe WHERE uk.x = probe.x AND uk.y = probe.y \
               ORDER BY uk.x, uk.y";
    assert_eq!(
      db.rows(sql).await?,
      vec![vec![s("1"), s("1")], vec![s("2"), s("2")],]
    );
    let explain = db.explain(sql).await?;
    let rows = root_rows(&explain).ok_or("missing root rows estimate")?;
    assert!(
      rows > 5_000.0 && rows < 15_000.0,
      "composite unique index join must use 1/rows(unique side), got {rows}\n{explain}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
