//! End-to-end PostgreSQL covering index scan verification.
//!
//! Covers three-way comparison (key-only vs key + INCLUDE vs non-covering),
//! EXPLAIN plan inspection, 1 / 257 / 10000 row cardinalities, single hotspot,
//! multi-region interleaved PK splits, duplicate keys across pages, ASC / DESC
//! ordering, residual filters, LIMIT 1 truncation, normalized/sys-col/lock
//! fallbacks, and transactional overlay/savepoint/rollback/isolation/abort.

use core::fmt::Write as _;
use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  probe_store::{ProbeMetric, ProbeStore},
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[path = "r6s6_pg_covering/txn_covering.rs"]
mod txn_covering;

#[derive(Debug, Clone, Copy, Default)]
struct MetricSnap {
  base_get_key_cnt: usize,
  base_scan_cnt: usize,
  index_scan_cnt: usize,
}

struct RecordLog {
  metric: Rc<ProbeMetric>,
}

impl RecordLog {
  fn reset(&self) {
    self.metric.reset();
  }

  fn snap(&self) -> MetricSnap {
    MetricSnap {
      base_get_key_cnt: self.metric.base_get_key_cnt.get(),
      base_scan_cnt: self.metric.base_scan_cnt.get(),
      index_scan_cnt: self.metric.index_scan_cnt.get(),
    }
  }
}

struct Fixture {
  log: RecordLog,
  session_a: EmbedSqlSession<ProbeStore>,
  session_b: EmbedSqlSession<ProbeStore>,
}

impl Fixture {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let log = RecordLog { metric };
    let engine = EngineCtx::from_backend_with_keyspace(store, keyspace, &cfg)?;
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let session_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), database.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let session_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    Ok(Self {
      log,
      session_a,
      session_b,
    })
  }
}

fn diag(err: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", err.message, err.sqlstate).into()
}

async fn exec_ok<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

async fn exec_rows<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(ExecOutput::RowSet(batch)) = out_li.into_iter().next() else {
    return Ok(Vec::new());
  };
  let mut out = Vec::with_capacity(batch.row_li.len());
  for row in batch.row_li {
    let mut col_out = Vec::with_capacity(row.len());
    for cell in row.iter() {
      let text = match cell {
        Some(raw) => Some(String::from_utf8(raw.to_vec())?),
        None => None,
      };
      col_out.push(text);
    }
    out.push(col_out);
  }
  Ok(out)
}

async fn exec_explain<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let row_li = exec_rows(session, sql).await?;
  let mut out = String::new();
  for row in row_li {
    if let Some(Some(line)) = row.first() {
      out.push_str(line);
      out.push('\n');
    }
  }
  Ok(out)
}

fn assert_zero_base(snap: MetricSnap, ctx: &str) {
  assert_eq!(snap.base_get_key_cnt, 0, "{ctx}: base_get_key_cnt");
  assert_eq!(snap.base_scan_cnt, 0, "{ctx}: base_scan_cnt");
}

async fn batch_insert_item<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  table: &str,
  row_cnt: usize,
  hotspot_mod: i64,
  interleave_stride: usize,
) -> TestResult {
  let batch = 500;
  let mut start = 0;
  while start < row_cnt {
    let end = (start + batch).min(row_cnt);
    let mut sql = format!("INSERT INTO {table} (id, k, x, body) VALUES ");
    for idx in start..end {
      if idx > start {
        sql.push_str(", ");
      }
      // Interleave primary-key handles across distinct buckets when requested.
      let id = if interleave_stride > 1 {
        let bucket = idx % interleave_stride;
        let offset = idx / interleave_stride;
        i64::try_from(bucket * 100_000 + offset + 1)?
      } else {
        i64::try_from(idx + 1)?
      };
      let k = if hotspot_mod == 0 {
        42
      } else {
        i64::try_from(idx)? % hotspot_mod
      };
      let x = i64::try_from(idx * 10)?;
      let _ = write!(
        sql,
        "({id}, {k}, {x}, 'payload-{idx:05}-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')"
      );
    }
    exec_ok(session, &sql).await?;
    start = end;
  }
  Ok(())
}

#[test]
fn three_way_comparison_and_explain_plan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE item (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)",
      "CREATE INDEX idx_item_k_x ON item (k) INCLUDE (x)",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }
    batch_insert_item(&mut f.session_a, "item", 300, 100, 3).await?;

    let exp_key = exec_explain(
      &mut f.session_a,
      "EXPLAIN SELECT k FROM item WHERE k >= 10 AND k < 60 ORDER BY k",
    )
    .await?;
    assert!(exp_key.contains("Index Only Scan"), "plan: {exp_key}");
    assert!(exp_key.contains("idx_item_k_x"), "plan: {exp_key}");

    let exp_inc = exec_explain(
      &mut f.session_a,
      "EXPLAIN SELECT k, x FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    assert!(exp_inc.contains("Index Only Scan"), "plan: {exp_inc}");

    let exp_full = exec_explain(
      &mut f.session_a,
      "EXPLAIN SELECT k, x, body FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    assert!(exp_full.contains("Index Scan"), "plan: {exp_full}");
    assert!(!exp_full.contains("Index Only Scan"), "plan: {exp_full}");

    // Ground truth from full sequential scan.
    let mut seq_all = exec_rows(&mut f.session_a, "SELECT k, x, body FROM item").await?;
    seq_all.retain(|row| {
      row[0]
        .as_deref()
        .and_then(|s| s.parse::<i64>().ok())
        .is_some_and(|k| (10..60).contains(&k))
    });
    seq_all.sort();

    // 1. Key-only covering scan.
    f.log.reset();
    let mut rows_key = exec_rows(
      &mut f.session_a,
      "SELECT k FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    let snap_key = f.log.snap();
    rows_key.sort();
    let expected_key: Vec<Vec<Option<String>>> =
      seq_all.iter().map(|r| vec![r[0].clone()]).collect();
    assert_eq!(rows_key, expected_key);
    assert_zero_base(snap_key, "key_only");
    assert!(snap_key.index_scan_cnt > 0);

    // 2. Key + INCLUDE covering scan.
    f.log.reset();
    let mut rows_inc = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    let snap_inc = f.log.snap();
    rows_inc.sort();
    let expected_inc: Vec<Vec<Option<String>>> = seq_all
      .iter()
      .map(|r| vec![r[0].clone(), r[1].clone()])
      .collect();
    assert_eq!(rows_inc, expected_inc);
    assert_zero_base(snap_inc, "key_include");
    assert!(snap_inc.index_scan_cnt > 0);

    // 3. Non-covering lookup (`body`).
    f.log.reset();
    let mut rows_full = exec_rows(
      &mut f.session_a,
      "SELECT k, x, body FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    let snap_full = f.log.snap();
    rows_full.sort();
    assert_eq!(rows_full, seq_all);
    assert!(snap_full.base_get_key_cnt > 0);
    assert!(snap_full.index_scan_cnt > 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cardinalities_hotspot_interleaved_regions_reverse_residual_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for (name, cnt, mod_k, stride) in [
      ("t1", 1_usize, 10_i64, 1_usize),
      ("t257", 257, 64, 4),
      ("t10k", 10_000, 128, 8),
    ] {
      exec_ok(
        &mut f.session_a,
        &format!(
          "CREATE TABLE {name} (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)"
        ),
      )
      .await?;
      exec_ok(
        &mut f.session_a,
        &format!("CREATE INDEX idx_{name}_k_x ON {name} (k) INCLUDE (x)"),
      )
      .await?;
      batch_insert_item(&mut f.session_a, name, cnt, mod_k, stride).await?;

      // Forward + residual filter.
      let expected_all =
        exec_rows(&mut f.session_a, &format!("SELECT id, k, x FROM {name}")).await?;
      let mut expected_filt: Vec<Vec<Option<String>>> = expected_all
        .iter()
        .filter(|row| {
          let k = row[1]
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(-1);
          let x = row[2]
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(-1);
          (0..10).contains(&k) && x % 2 == 0
        })
        .map(|row| vec![row[1].clone(), row[2].clone()])
        .collect();
      expected_filt.sort();

      f.log.reset();
      let mut got = exec_rows(
        &mut f.session_a,
        &format!("SELECT k, x FROM {name} WHERE k >= 0 AND k < 10 AND x % 2 = 0"),
      )
      .await?;
      got.sort();
      assert_eq!(got, expected_filt, "table {name} forward mismatch");
      assert_zero_base(f.log.snap(), name);

      // Reverse + LIMIT 1.
      f.log.reset();
      let got_lim = exec_rows(
        &mut f.session_a,
        &format!("SELECT k FROM {name} WHERE k >= 0 ORDER BY k DESC LIMIT 1"),
      )
      .await?;
      let max_k = expected_all
        .iter()
        .filter_map(|r| r[1].as_deref()?.parse::<i64>().ok())
        .max()
        .ok_or("non-empty max_k")?;
      assert_eq!(got_lim, vec![vec![Some(max_k.to_string())]], "table {name}");
      assert_zero_base(f.log.snap(), &format!("{name} desc limit 1"));
    }

    // Dedicated single-hotspot table (`k = 42` for all 600 rows across multiple pages).
    for sql in [
      "CREATE TABLE hotspot (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)",
      "CREATE INDEX idx_hotspot_k_x ON hotspot (k) INCLUDE (x)",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }
    batch_insert_item(&mut f.session_a, "hotspot", 600, 0, 5).await?;

    f.log.reset();
    let got_hot = exec_rows(&mut f.session_a, "SELECT k, x FROM hotspot WHERE k = 42").await?;
    assert_eq!(got_hot.len(), 600);
    assert_zero_base(f.log.snap(), "hotspot");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
