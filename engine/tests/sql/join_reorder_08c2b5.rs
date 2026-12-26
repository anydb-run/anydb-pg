//! End-to-end PostgreSQL engine tests for `SYS_STATS` loading, join-order
//! optimization, TPC-H Q2 `EXPLAIN` + execution, outer/`LATERAL` boundaries,
//! missing statistics fallback and corrupt statistics rejection.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, Datum, OrgId, PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::TableMeta;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_plan::stats::{AnalyzeColumnResp, AnalyzeResp, encode_sample, frequency_key};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{stats_write, support};

type TestResult = Result<(), Box<dyn error::Error>>;
type RowMatrix = Vec<Vec<Option<String>>>;
type ColStatSpec<'a> = (i64, u64, &'a [(Datum<'a>, u64)]);

fn diag(err: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", err.message, err.sqlstate).into()
}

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

  async fn rows(&mut self, sql: &str) -> Result<RowMatrix, Box<dyn error::Error>> {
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
    let query = if sql.trim_start().to_ascii_uppercase().starts_with("EXPLAIN") {
      sql.to_owned()
    } else {
      format!("EXPLAIN {sql}")
    };
    let rows = self.rows(&query).await?;
    let lines: Vec<String> = rows
      .into_iter()
      .filter_map(|r| r.into_iter().next().flatten())
      .collect();
    Ok(lines.join("\n"))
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
              let buf = frequency_key(k, k.sql_type().expect("non-null frequent key")).unwrap();
              (buf.into_vec(), c)
            })
            .collect(),
        })
        .collect(),
    };
    stats_write::publish(
      &self.engine,
      self.org_id,
      self.db_id,
      meta.phys_table_id,
      &encode_sample(resp.table_id, resp.row_cnt, &resp.column_li),
    )
    .await
  }
}

fn s(val: &str) -> Option<String> {
  Some(val.to_owned())
}

fn parse_first_rows_estimate(explain: &str) -> Option<f64> {
  let first_line = explain.lines().next()?;
  let idx = first_line.find("rows=")?;
  let rest = &first_line[idx + 5..];
  let end = rest
    .find(|c: char| !c.is_ascii_digit() && c != '.')
    .unwrap_or(rest.len());
  rest[..end].parse::<f64>().ok()
}

#[test]
fn tpch_q2_5_way_join_eliminates_cross_joins_and_executes_equivalently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // ANALYZE runs over the SQL-inserted KV rows directly on KvStore.
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE region (r_regionkey int4 PRIMARY KEY, r_name text)")
      .await?;
    db.exec("CREATE TABLE nation (n_nationkey int4 PRIMARY KEY, n_name text, n_regionkey int4)")
      .await?;
    db.exec(
      "CREATE TABLE supplier (s_suppkey int4 PRIMARY KEY, s_name text, s_address text, \
       s_nationkey int4, s_phone text, s_acctbal numeric, s_comment text)",
    )
    .await?;
    db.exec(
      "CREATE TABLE part (p_partkey int4 PRIMARY KEY, p_mfgr text, p_type text, p_size int4)",
    )
    .await?;
    db.exec(
      "CREATE TABLE partsupp (ps_partkey int4, ps_suppkey int4, ps_supplycost numeric, \
       PRIMARY KEY (ps_partkey, ps_suppkey))",
    )
    .await?;

    db.exec("INSERT INTO region VALUES (1, 'EUROPE'), (2, 'ASIA')")
      .await?;
    db.exec("INSERT INTO nation VALUES (10, 'FRANCE', 1), (11, 'GERMANY', 1), (20, 'JAPAN', 2)")
      .await?;
    db.exec(
      "INSERT INTO supplier VALUES \
       (100, 'Supp#0100', 'Addr 100', 10, '11-111', 500.0, 'c1'), \
       (101, 'Supp#0101', 'Addr 101', 11, '22-222', 900.0, 'c2'), \
       (102, 'Supp#0102', 'Addr 102', 20, '33-333', 999.0, 'c3')",
    )
    .await?;
    db.exec(
      "INSERT INTO part VALUES \
       (1000, 'Manufacturer#1', 'STANDARD BRASS', 15), \
       (1001, 'Manufacturer#2', 'SMALL COPPER', 15), \
       (1002, 'Manufacturer#3', 'MEDIUM BRASS', 20)",
    )
    .await?;
    db.exec(
      "INSERT INTO partsupp VALUES \
       (1000, 100, 12.50), \
       (1000, 101, 10.00), \
       (1000, 102, 5.00), \
       (1001, 100, 8.00), \
       (1002, 101, 7.00)",
    )
    .await?;

    // Run native ANALYZE over inserted KV rows first to verify SYS_STATS E2E.
    db.exec("ANALYZE region").await?;
    db.exec("ANALYZE nation").await?;

    // Publish SF1-scale stats into SYS_STATS to verify EXPLAIN eliminates the
    // 100,000,000,000-row cross-join explosion.
    db.put_sys_stats(
      "region",
      5,
      &[(1, 5, &[]), (2, 5, &[(Datum::Text("EUROPE"), 1)])],
    )
    .await?;
    db.put_sys_stats("nation", 25, &[(1, 25, &[]), (3, 5, &[])])
      .await?;
    db.put_sys_stats("supplier", 10_000, &[(1, 10_000, &[]), (4, 25, &[])])
      .await?;
    db.put_sys_stats(
      "part",
      200_000,
      &[(1, 200_000, &[]), (4, 50, &[(Datum::Int4(15), 2_000)])],
    )
    .await?;
    db.put_sys_stats("partsupp", 800_000, &[(1, 200_000, &[]), (2, 10_000, &[])])
      .await?;

    let point = db
      .explain("SELECT p_partkey FROM part WHERE p_size = 15")
      .await?;
    assert_eq!(parse_first_rows_estimate(&point), Some(2000.), "{point}");

    let q2_join = "\
      SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr \
      FROM part, supplier, partsupp, nation, region \
      WHERE p_partkey = ps_partkey \
        AND s_suppkey = ps_suppkey \
        AND p_size = 15 \
        AND p_type LIKE '%BRASS' \
        AND s_nationkey = n_nationkey \
        AND n_regionkey = r_regionkey \
        AND r_name = 'EUROPE' \
      ORDER BY s_acctbal DESC, n_name, s_name, p_partkey";

    let explain_join = db.explain(q2_join).await?;
    assert!(
      explain_join.contains("Hash Join"),
      "Q2 EXPLAIN must use Hash Join: {explain_join}"
    );
    assert!(
      !explain_join
        .lines()
        .any(|l| l.trim_start().starts_with("Join ") || l.contains("->  Join ")),
      "Q2 EXPLAIN must not emit unjoined Join nodes: {explain_join}"
    );
    let est_rows = parse_first_rows_estimate(&explain_join).ok_or("missing rows= in EXPLAIN")?;
    assert!(
      est_rows < 10_000.0,
      "Q2 estimated rows must drop below 10k (was 10^11), got {est_rows}\n{explain_join}"
    );

    let q2_full = "\
      SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment \
      FROM part, supplier, partsupp, nation, region \
      WHERE p_partkey = ps_partkey \
        AND s_suppkey = ps_suppkey \
        AND p_size = 15 \
        AND p_type LIKE '%BRASS' \
        AND s_nationkey = n_nationkey \
        AND n_regionkey = r_regionkey \
        AND r_name = 'EUROPE' \
        AND ps_supplycost = ( \
          SELECT min(ps_supplycost) \
          FROM partsupp, supplier, nation, region \
          WHERE p_partkey = ps_partkey \
            AND s_suppkey = ps_suppkey \
            AND s_nationkey = n_nationkey \
            AND n_regionkey = r_regionkey \
            AND r_name = 'EUROPE' \
        ) \
      ORDER BY s_acctbal DESC, n_name, s_name, p_partkey \
      LIMIT 100";

    let explain_full = db.explain(q2_full).await?;
    assert!(
      explain_full.contains("Hash Join"),
      "Full Q2 EXPLAIN must use Hash Join: {explain_full}"
    );

    let rows = db.rows(q2_full).await?;
    // For part 1000 ('STANDARD BRASS', size 15) in EUROPE:
    // min(ps_supplycost) among EUROPE suppliers (100=12.50, 101=10.00; 102 is ASIA) is 10.00 -> Supp#0101 (GERMANY).
    assert_eq!(
      rows,
      vec![vec![
        s("900.0"),
        s("Supp#0101"),
        s("GERMANY"),
        s("1000"),
        s("Manufacturer#1"),
        s("Addr 101"),
        s("22-222"),
        s("c2"),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn outer_joins_mixed_with_inner_joins_preserve_semantics_and_projection_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE t1 (id int4 PRIMARY KEY, k int4, v1 text)")
      .await?;
    db.exec("CREATE TABLE t2 (id int4 PRIMARY KEY, k int4, v2 text)")
      .await?;
    db.exec("CREATE TABLE t3 (id int4 PRIMARY KEY, k int4, v3 text)")
      .await?;
    db.exec("CREATE TABLE t4 (id int4 PRIMARY KEY, k int4, v4 text)")
      .await?;

    db.exec("INSERT INTO t1 VALUES (1, 10, 'a1'), (2, 20, 'a2')")
      .await?;
    db.exec("INSERT INTO t2 VALUES (1, 10, 'b1'), (2, 99, 'b2')")
      .await?;
    db.exec("INSERT INTO t3 VALUES (1, 30, 'c1'), (3, 30, 'c3')")
      .await?;
    db.exec("INSERT INTO t4 VALUES (1, 30, 'd1'), (3, 99, 'd3')")
      .await?;

    // Skewed statistics so inner join children swap build/probe sides.
    db.put_sys_stats("t1", 50, &[(1, 50, &[]), (2, 50, &[])])
      .await?;
    db.put_sys_stats("t2", 5_000, &[(1, 5_000, &[]), (2, 5_000, &[])])
      .await?;
    db.put_sys_stats("t3", 20, &[(1, 20, &[]), (2, 20, &[])])
      .await?;
    db.put_sys_stats("t4", 8_000, &[(1, 8_000, &[]), (2, 8_000, &[])])
      .await?;

    let left_sql = "\
      SELECT t1.id, t1.v1, t2.v2, t3.v3, t4.v4 \
      FROM (t1 INNER JOIN t2 ON t1.k = t2.k) \
      LEFT JOIN (t3 INNER JOIN t4 ON t3.k = t4.k) ON t1.id = t3.id \
      ORDER BY t1.id";
    assert_eq!(
      db.rows(left_sql).await?,
      vec![vec![s("1"), s("a1"), s("b1"), s("c1"), s("d1")]]
    );

    // Unmatched outer left row keeps NULL right columns.
    let left_unmatched_sql = "\
      SELECT t1.id, t1.v1, t3.v3, t4.v4 \
      FROM t1 \
      LEFT JOIN (t3 INNER JOIN t4 ON t3.k = t4.k) ON t1.id = t3.id \
      ORDER BY t1.id";
    assert_eq!(
      db.rows(left_unmatched_sql).await?,
      vec![
        vec![s("1"), s("a1"), s("c1"), s("d1")],
        vec![s("2"), s("a2"), None, None],
      ]
    );

    // RIGHT JOIN mixed with INNER JOIN.
    let right_sql = "\
      SELECT t1.v1, t2.id, t2.v2, t3.v3 \
      FROM (t1 RIGHT JOIN t2 ON t1.k = t2.k) \
      INNER JOIN t3 ON t2.id = t3.id \
      ORDER BY t2.id";
    assert_eq!(
      db.rows(right_sql).await?,
      vec![vec![s("a1"), s("1"), s("b1"), s("c1")]]
    );

    // FULL JOIN mixed with INNER JOIN.
    let full_sql = "\
      SELECT t1.v1, t2.v2, t3.v3 \
      FROM (t1 FULL JOIN t2 ON t1.k = t2.k) \
      INNER JOIN t3 ON COALESCE(t1.id, t2.id) = t3.id \
      ORDER BY COALESCE(t1.id, t2.id)";
    assert_eq!(
      db.rows(full_sql).await?,
      vec![vec![s("a1"), s("b1"), s("c1")]]
    );

    let exp = db.explain(left_sql).await?;
    assert!(exp.contains("Hash Join"), "expected Hash Join in {exp}");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn lateral_subquery_and_table_func_remap_outer_refs_without_crossing_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE lt1 (id int4 PRIMARY KEY, x int4, arr int4[])")
      .await?;
    db.exec("CREATE TABLE lt2 (id int4 PRIMARY KEY, tag text)")
      .await?;
    db.exec("CREATE TABLE lt3 (id int4 PRIMARY KEY, k int4, y int4)")
      .await?;

    db.exec("INSERT INTO lt1 VALUES (1, 10, ARRAY[7, 8]), (2, 20, ARRAY[9])")
      .await?;
    db.exec("INSERT INTO lt2 VALUES (1, 'one'), (2, 'two')")
      .await?;
    db.exec("INSERT INTO lt3 VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300)")
      .await?;

    // Skew lt1 (10) vs lt2 (5000) so lt1 & lt2 swap sides in the left join subtree.
    db.put_sys_stats("lt1", 10, &[(1, 10, &[])]).await?;
    db.put_sys_stats("lt2", 5_000, &[(1, 5_000, &[])]).await?;
    db.put_sys_stats("lt3", 1_000, &[(1, 1_000, &[]), (2, 500, &[])])
      .await?;

    let lat_sub_sql = "\
      SELECT lt1.id, lt2.tag, l.val \
      FROM lt1, lt2, LATERAL (SELECT lt1.x + lt3.y AS val FROM lt3 WHERE lt3.k = lt1.id) l \
      WHERE lt1.id = lt2.id \
      ORDER BY lt1.id, l.val";
    assert_eq!(
      db.rows(lat_sub_sql).await?,
      vec![
        vec![s("1"), s("one"), s("110")],
        vec![s("1"), s("one"), s("210")],
        vec![s("2"), s("two"), s("320")],
      ]
    );

    let lat_tf_sql = "\
      SELECT lt1.id, lt2.tag, u \
      FROM lt1 JOIN lt2 ON lt1.id = lt2.id, LATERAL unnest(lt1.arr) AS u \
      ORDER BY lt1.id, u";
    assert_eq!(
      db.rows(lat_tf_sql).await?,
      vec![
        vec![s("1"), s("one"), s("7")],
        vec![s("1"), s("one"), s("8")],
        vec![s("2"), s("two"), s("9")],
      ]
    );

    let exp = db.explain(lat_sub_sql).await?;
    assert!(
      exp.contains("Nested Loop"),
      "LATERAL boundary must stay Nested Loop: {exp}"
    );
    assert!(
      exp.contains("Hash Join"),
      "left inner join must still optimize to Hash Join: {exp}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn missing_sys_stats_fall_back_and_corrupt_rows_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE m1 (id int4 PRIMARY KEY, v text)")
      .await?;
    db.exec("CREATE TABLE m2 (id int4 PRIMARY KEY, m1_id int4, w text)")
      .await?;
    db.exec("INSERT INTO m1 VALUES (1, 'x'), (2, 'y')").await?;
    db.exec("INSERT INTO m2 VALUES (10, 1, 'ok')").await?;

    // No ANALYZE has run yet: query and EXPLAIN both succeed with default estimates.
    let exp_missing = db
      .explain("SELECT m1.v, m2.w FROM m1, m2 WHERE m1.id = m2.m1_id")
      .await?;
    assert!(
      exp_missing.contains("Hash Join"),
      "expected Hash Join: {exp_missing}"
    );
    assert_eq!(
      db.rows("SELECT m1.v, m2.w FROM m1, m2 WHERE m1.id = m2.m1_id")
        .await?,
      vec![vec![s("x"), s("ok")]]
    );

    // A corrupt SYS_STATS row must fail planning instead of using defaults.
    let meta = db.table_meta("m1")?;
    stats_write::publish(
      &db.engine,
      db.org_id,
      db.db_id,
      meta.phys_table_id,
      b"BAD_PAYLOAD",
    )
    .await?;

    let corrupt = db
      .explain("SELECT m1.v, m2.w FROM m1, m2 WHERE m1.id = m2.m1_id")
      .await;
    assert!(
      corrupt.is_err(),
      "corrupt SYS_STATS row must fail EXPLAIN: {corrupt:?}"
    );
    let corrupt = db
      .rows("SELECT m1.v, m2.w FROM m1, m2 WHERE m1.id = m2.m1_id")
      .await;
    assert!(
      corrupt.is_err(),
      "corrupt SYS_STATS row must fail query: {corrupt:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn analyze_restores_frequency_and_ranges_beyond_heavy_hitters() -> TestResult {
  use anydb_base::{ColId, Tso};
  use anydb_cdc::InvalidationKey;
  use anydb_exec::{TABLE_STAT_COL, stats_key};
  use anydb_pg_engine::RuntimeInvalidation;
  use anydb_plan::{StatsCatalog, StatsCatalogSpi, stats::TableSample};

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut db = TestDb::new().await?;
    db.exec("CREATE TABLE tail_stats (id int4 PRIMARY KEY, qty int4, label text)")
      .await?;
    // Eight keys occur six times each. The ninth has three rows and no MCV entry.
    let rows = (0..53)
      .map(|i| {
        let qty = match i {
          0..48 => i / 6 + 1,
          48..51 => 9,
          _ => i - 41,
        };
        format!("({i},{qty},'v{i:03}')")
      })
      .collect::<Vec<_>>()
      .join(",");
    db.exec(&format!(
      "INSERT INTO tail_stats VALUES {rows},(53,NULL,NULL)"
    ))
    .await?;
    db.exec("ANALYZE tail_stats").await?;
    let meta = db.table_meta("tail_stats")?;
    let key = stats_key(db.org_id, db.db_id, meta.phys_table_id, TABLE_STAT_COL);
    let mut txn = db.engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let raw = txn.get(&key).await?.ok_or("missing analyzed table")?;
    txn.rollback().await?;
    let mut catalog = StatsCatalog::new();
    catalog.insert_sample(meta.table_id, Some(&meta), TableSample::decode(&raw)?)?;
    let qty = catalog
      .col_stat(meta.table_id, ColId::new(2))
      .ok_or("missing qty")?;
    let encoded = frequency_key(Datum::Int4(9), qty.kind)?;
    assert_eq!(qty.top_n.as_ref().unwrap().count(&encoded), None);
    assert_eq!(qty.sketch.as_ref().unwrap().total(), 53);
    assert!((qty.selectivity_eq(9.) * 54. - 3.).abs() < 1e-8);
    let label = catalog
      .col_stat(meta.table_id, ColId::new(3))
      .ok_or("missing label")?;
    assert_eq!(label.byte_histogram.as_ref().unwrap().total(), 53);
    db.engine
      .apply_runtime_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::Stats {
          org_id: db.org_id,
          db_id: db.db_id,
          phys_table_id: meta.phys_table_id,
        },
        Tso::new(100),
      ));
    for (filter, expected) in [
      ("qty = 9", 3),
      ("label LIKE 'v04%'", 10),
      ("label LIKE 'v05%'", 3),
      ("label >= 'v050'", 3),
    ] {
      let sql = format!("SELECT id FROM tail_stats WHERE {filter}");
      let explain = db.explain(&sql).await?;
      assert_eq!(
        parse_first_rows_estimate(&explain),
        Some(expected as f64),
        "{sql}: {explain}"
      );
      assert_eq!(db.rows(&sql).await?.len(), expected);
    }
    Ok(())
  }))
}
