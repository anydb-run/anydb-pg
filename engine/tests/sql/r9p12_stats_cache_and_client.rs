//! `SYS_STATS` core-local cache, corrupt-row diagnostics and shared coprocessor client.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::TableMeta;
use anydb_exec::{AnalyzeColumnResp, AnalyzeResp, TABLE_STAT_COL, encode_analyze_resp, stats_key};
use anydb_kv::{CoprClient, CoprValue};
use anydb_kv_mock::{CoprRow, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::SimEngine;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowMatrix = Vec<Vec<Option<String>>>;

struct TestDb {
  engine: Rc<EngineCtx<MockTiKvClient>>,
  session: EmbedSqlSession<MockTiKvClient>,
  org_id: OrgId,
  db_id: DatabaseId,
}

impl TestDb {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    Self::from_engine(engine).await
  }

  async fn from_engine(
    engine: Rc<EngineCtx<MockTiKvClient>>,
  ) -> Result<Self, Box<dyn error::Error>> {
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let lookup = auth_lookup(org, database, role);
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
      .map_err(|err| diag_box(err))?;
    Ok(())
  }

  async fn query(&mut self, sql: &str) -> Result<RowMatrix, Box<PgDiag>> {
    let abort = AbortSource::new();
    let out = self
      .session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await?;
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

  async fn put_raw(&self, key: &[u8], raw: &[u8]) -> Result<(), Box<dyn error::Error>> {
    let mut txn = self.engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    txn.put(key, raw)?;
    txn.commit().await?;
    Ok(())
  }

  async fn put_table_stats(
    &self,
    table_name: &str,
    row_cnt: u64,
    col_li: &[(i64, u64)],
  ) -> Result<(), Box<dyn error::Error>> {
    let meta = self.table_meta(table_name)?;
    let resp = AnalyzeResp {
      table_id: meta.phys_table_id,
      row_cnt,
      column_li: col_li
        .iter()
        .map(|&(column_id, ndv)| AnalyzeColumnResp {
          column_id,
          row_cnt,
          null_cnt: 0,
          ndv,
          histogram: None,
          sketch: None,
          mcv_li: Vec::new(),
        })
        .collect(),
    };
    let key = stats_key(self.org_id, self.db_id, meta.phys_table_id, TABLE_STAT_COL);
    self.put_raw(&key, &encode_analyze_resp(&resp)).await
  }

  async fn put_col_stats(
    &self,
    table_name: &str,
    col_id: i64,
    row_cnt: u64,
    ndv: u64,
  ) -> Result<(), Box<dyn error::Error>> {
    let meta = self.table_meta(table_name)?;
    let resp = AnalyzeResp {
      table_id: meta.phys_table_id,
      row_cnt,
      column_li: vec![AnalyzeColumnResp {
        column_id: col_id,
        row_cnt,
        null_cnt: 0,
        ndv,
        histogram: None,
        sketch: None,
        mcv_li: Vec::new(),
      }],
    };
    let key = stats_key(self.org_id, self.db_id, meta.phys_table_id, col_id);
    self.put_raw(&key, &encode_analyze_resp(&resp)).await
  }

  async fn table_key(&self, table_name: &str) -> Result<Vec<u8>, Box<dyn error::Error>> {
    let meta = self.table_meta(table_name)?;
    Ok(stats_key(
      self.org_id,
      self.db_id,
      meta.phys_table_id,
      TABLE_STAT_COL,
    ))
  }

  async fn col_key(&self, table_name: &str, col_id: i64) -> Result<Vec<u8>, Box<dyn error::Error>> {
    let meta = self.table_meta(table_name)?;
    Ok(stats_key(
      self.org_id,
      self.db_id,
      meta.phys_table_id,
      col_id,
    ))
  }
}

fn diag_box(err: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", err.message, err.sqlstate).into()
}

fn s(val: &str) -> Option<String> {
  Some(val.to_owned())
}

fn seed_copr_rows(db: &TestDb, table_name: &str, row_li: Vec<Vec<CoprValue>>) -> TestResult {
  let cluster = db.engine.sim_cluster().ok_or("missing sim cluster")?;
  let meta = db.table_meta(table_name)?;
  let copr_li = row_li
    .into_iter()
    .enumerate()
    .map(|(i, cols)| CoprRow::new(format!("r{i}").into_bytes(), cols))
    .collect();
  cluster.seed_table(meta.phys_table_id, copr_li);
  Ok(())
}

#[test]
fn stats_cache_hits_columns_and_rejects_corrupt_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE c1 (id int4 PRIMARY KEY, v text)")
      .await?;
    db.exec("CREATE TABLE c2 (id int4 PRIMARY KEY, c1_id int4)")
      .await?;
    db.exec("INSERT INTO c1 VALUES (1, 'a'), (2, 'b')").await?;
    db.exec("INSERT INTO c2 VALUES (10, 1), (20, 2)").await?;

    let join_sql = "SELECT c1.v, c2.id FROM c1, c2 WHERE c1.id = c2.c1_id ORDER BY c1.id";
    // Missing SYS_STATS rows are valid and fall back to default estimates.
    assert_eq!(
      db.query(join_sql).await.map_err(diag_box)?,
      vec![vec![s("a"), s("10")], vec![s("b"), s("20")]]
    );

    // Partial table-level stats force c1.v to be loaded from its per-column key.
    db.put_table_stats("c1", 2, &[(1, 2)]).await?;
    db.put_col_stats("c1", 2, 2, 2).await?;
    db.put_table_stats("c2", 2, &[(1, 2), (2, 2)]).await?;
    assert_eq!(
      db.query(join_sql).await.map_err(diag_box)?,
      vec![vec![s("a"), s("10")], vec![s("b"), s("20")]]
    );

    // Corrupting only the per-column payload leaves the table generation
    // unchanged, so the cached merged catalog must answer without re-reading it.
    let v_key = db.col_key("c1", 2).await?;
    db.put_raw(&v_key, b"BAD_COLUMN_PAYLOAD").await?;
    assert_eq!(
      db.query(join_sql).await.map_err(diag_box)?,
      vec![vec![s("a"), s("10")], vec![s("b"), s("20")]]
    );

    // Changing the table-level payload invalidates the cached generation and
    // surfaces the decode failure instead of silently using defaults.
    let table_key = db.table_key("c1").await?;
    db.put_raw(&table_key, b"BAD_TABLE_PAYLOAD").await?;
    let err = db
      .query(join_sql)
      .await
      .expect_err("corrupt SYS_STATS table payload must fail planning");
    assert!(
      err.message.contains("SYS_STATS"),
      "unexpected diagnostic: {} ({})",
      err.message,
      err.sqlstate
    );

    // Replacing the corrupt row with a valid generation restores the query.
    db.put_table_stats("c1", 2, &[(1, 2), (2, 2)]).await?;
    assert_eq!(
      db.query(join_sql).await.map_err(diag_box)?,
      vec![vec![s("a"), s("10")], vec![s("b"), s("20")]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn analyze_reuses_shared_copr_client_across_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut engine = support::mock_engine(&AnyDbConfig::default())?;
    let shared = Rc::new(CoprClient::new(engine.kv_backend()));
    engine.install_copr_client(Rc::clone(&shared));
    let engine = Rc::new(engine);
    let mut db = TestDb::from_engine(engine).await?;

    db.exec("CREATE TABLE a1 (id int4 PRIMARY KEY, v int4)")
      .await?;
    db.exec("CREATE TABLE a2 (id int4 PRIMARY KEY, v int4)")
      .await?;
    db.exec("CREATE TABLE a3 (id int4 PRIMARY KEY, v int4)")
      .await?;
    seed_copr_rows(&db, "a1", vec![vec![CoprValue::Int(1), CoprValue::Int(10)]])?;
    seed_copr_rows(&db, "a2", vec![vec![CoprValue::Int(2), CoprValue::Int(20)]])?;
    seed_copr_rows(&db, "a3", vec![vec![CoprValue::Int(3), CoprValue::Int(30)]])?;

    assert!(
      shared.backend().cache().borrow().is_empty(),
      "shared client must start with a cold region cache"
    );
    let calls_before = db
      .engine
      .sim_cluster()
      .ok_or("missing sim cluster")?
      .copr_call_li()
      .len();
    db.exec("ANALYZE a1, a2, a3").await?;
    let calls_after = db
      .engine
      .sim_cluster()
      .ok_or("missing sim cluster")?
      .copr_call_li()
      .len();
    assert_eq!(calls_after - calls_before, 3, "one analyze call per table");
    assert!(
      !shared.backend().cache().borrow().is_empty(),
      "ANALYZE must route through the engine's shared coprocessor client"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
