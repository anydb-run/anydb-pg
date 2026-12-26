//! r9p1a regressions: short and NUL-bearing text primary-key bounds must be
//! pushed down for every comparison instead of degrading to a full scan.

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use anydb_store::row_prefix;
use anydb_tuple::{BYTEA_TAG, encode_memcmp};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ordkey::prefix_end;
use probe_store::{ProbeMetric, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;
type Range = (Vec<u8>, Vec<u8>);

const ROW_LI: [(&str, i32); 9] = [
  ("", 1),
  ("a", 2),
  ("a\0", 3),
  ("a\0b", 4),
  ("aa", 5),
  ("aaa", 6),
  ("aaaa", 7),
  ("b", 8),
  ("b\0", 9),
];

struct Fixture {
  engine: Rc<EngineCtx<ProbeStore>>,
  session: EmbedSqlSession<ProbeStore>,
  metric: Rc<ProbeMetric>,
  org_id: OrgId,
  db_id: DatabaseId,
  prefix: Vec<u8>,
}

fn text_handle(text: &str) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(BYTEA_TAG);
  encode_memcmp(text.as_bytes(), &mut out);
  out
}

impl Fixture {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut fixture = Self {
      engine,
      session,
      metric,
      org_id,
      db_id,
      prefix: Vec::new(),
    };
    fixture.setup().await?;
    Ok(fixture)
  }

  async fn setup(&mut self) -> Result<(), Box<dyn error::Error>> {
    run_row_li(
      &mut self.session,
      "CREATE TABLE text_pk (k text PRIMARY KEY, v int4)",
    )
    .await?;
    let values = ROW_LI
      .iter()
      .map(|(k, v)| format!("('{k}', {v})"))
      .collect::<Vec<_>>()
      .join(", ");
    run_row_li(
      &mut self.session,
      &format!("INSERT INTO text_pk VALUES {values}"),
    )
    .await?;
    let meta = self
      .engine
      .probe()
      .dir
      .borrow()
      .table(self.org_id, self.db_id, "text_pk")
      .map(|entry| entry.meta.clone())
      .ok_or("text_pk meta is missing")?;
    self.prefix = row_prefix(meta.phys_table_id);
    Ok(())
  }

  fn clear(&self) {
    self.metric.reset();
  }

  fn table_scan_li(&self) -> Vec<Range> {
    self
      .metric
      .scan_range_li
      .borrow()
      .iter()
      .filter(|(begin, _)| begin.starts_with(&self.prefix))
      .cloned()
      .collect()
  }
}

async fn run_row_li<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}

fn row_li_of(key_li: &[&str]) -> Vec<Vec<Option<Vec<u8>>>> {
  key_li
    .iter()
    .map(|key| {
      let (_, value) = ROW_LI
        .iter()
        .find(|(row_key, _)| row_key == key)
        .expect("expected key is in ROW_LI");
      vec![
        Some(key.as_bytes().to_vec()),
        Some(value.to_string().into_bytes()),
      ]
    })
    .collect()
}

struct Case {
  pred: &'static str,
  expected: &'static [&'static str],
  start: Option<Vec<u8>>,
  stop: Option<Vec<u8>>,
}

#[test]
fn short_and_nul_text_pk_bounds_match_kv_ranges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut fixture = Fixture::new().await?;
    let full_start = fixture.prefix.clone();
    let full_stop = prefix_end(&full_start).expect("table prefix successor");
    fixture.clear();
    run_row_li(
      &mut fixture.session,
      "SELECT k, v FROM text_pk ORDER BY v, k",
    )
    .await?;
    let full_scans = fixture.table_scan_li();
    assert_eq!(
      full_scans.first().cloned(),
      Some((full_start.clone(), full_stop.clone())),
      "baseline scan must cover the full table span"
    );

    let eq_a = text_handle("a");
    let gt_a = prefix_end(&eq_a).expect("text handle always has a successor");
    let le_a0 = text_handle("a\0");
    let lt_aa = text_handle("aa");
    let ge_a0b = text_handle("a\0b");
    let gt_a0b = prefix_end(&ge_a0b).expect("text handle always has a successor");
    let le_aaa = prefix_end(&text_handle("aaa")).expect("text handle always has a successor");
    let ge_b = text_handle("b");
    let gt_b = prefix_end(&ge_b).expect("text handle always has a successor");
    let case_li = [
      Case {
        pred: "k = 'a'",
        expected: &["a"],
        start: Some(eq_a.clone()),
        stop: Some({
          let mut stop = eq_a;
          stop.push(0);
          stop
        }),
      },
      Case {
        pred: "k = 'a\0'",
        expected: &["a\0"],
        start: Some(le_a0.clone()),
        stop: Some({
          let mut stop = le_a0.clone();
          stop.push(0);
          stop
        }),
      },
      Case {
        pred: "k < 'aa'",
        expected: &["", "a", "a\0", "a\0b"],
        start: None,
        stop: Some(lt_aa),
      },
      Case {
        pred: "k <= 'a\0'",
        expected: &["", "a", "a\0"],
        start: None,
        stop: Some(prefix_end(&le_a0).expect("text handle always has a successor")),
      },
      Case {
        pred: "k > 'a'",
        expected: &["a\0", "a\0b", "aa", "aaa", "aaaa", "b", "b\0"],
        start: Some(gt_a),
        stop: None,
      },
      Case {
        pred: "k >= 'a\0b'",
        expected: &["a\0b", "aa", "aaa", "aaaa", "b", "b\0"],
        start: Some(ge_a0b),
        stop: None,
      },
      Case {
        pred: "k > 'a\0b'",
        expected: &["aa", "aaa", "aaaa", "b", "b\0"],
        start: Some(gt_a0b),
        stop: None,
      },
      Case {
        pred: "k <= 'aaa'",
        expected: &["", "a", "a\0", "a\0b", "aa", "aaa"],
        start: None,
        stop: Some(le_aaa),
      },
      Case {
        pred: "k < 'a'",
        expected: &[""],
        start: None,
        stop: Some(text_handle("a")),
      },
      Case {
        pred: "k >= 'aaa'",
        expected: &["aaa", "aaaa", "b", "b\0"],
        start: Some(text_handle("aaa")),
        stop: None,
      },
      Case {
        pred: "k >= 'b'",
        expected: &["b", "b\0"],
        start: Some(ge_b),
        stop: None,
      },
      Case {
        pred: "k > 'b'",
        expected: &["b\0"],
        start: Some(gt_b),
        stop: None,
      },
    ];

    for case in &case_li {
      let sql = format!("SELECT k, v FROM text_pk WHERE {} ORDER BY v, k", case.pred);
      let mut expected = row_li_of(case.expected);
      expected.sort_by(|left, right| left[0].cmp(&right[0]));

      let expected_begin = match &case.start {
        Some(start) => {
          let mut key = full_start.clone();
          key.extend_from_slice(start);
          key
        }
        None => full_start.clone(),
      };
      let expected_end = match &case.stop {
        Some(stop) => {
          let mut key = full_start.clone();
          key.extend_from_slice(stop);
          key.min(full_stop.clone())
        }
        None => full_stop.clone(),
      };

      fixture.clear();
      let rows = run_row_li(&mut fixture.session, &sql).await?;
      let range_li = fixture.table_scan_li();
      assert_eq!(rows, expected, "scan rows: {}", case.pred);
      if range_li.is_empty() {
        assert!(
          fixture.metric.get_key_li.borrow().contains(&expected_begin),
          "point key missing for {}: {:?}",
          case.pred,
          fixture.metric.get_key_li.borrow()
        );
      } else {
        assert_eq!(
          range_li.first().cloned(),
          Some((expected_begin, expected_end)),
          "scan bounds for {}",
          case.pred
        );
        for range in &range_li {
          assert_ne!(
            range,
            &(full_start.clone(), full_stop.clone()),
            "scan for {} degraded to full table span",
            case.pred
          );
        }
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
