//! r9p1a regressions: short and NUL-bearing text primary-key bounds must be
//! pushed down for every comparison instead of degrading to a full scan.

#[path = "support/mod.rs"]
mod support;

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, strinc};
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, CoprValue, DestroyReq, GetReq, KeyspaceCodec, KvClient,
  KvIdentity, KvResult, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_store::row_prefix;
use anydb_tuple::{BYTEA_TAG, encode_memcmp};
use hio::MockRuntime;
use hio_sync::AbortSource;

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

#[derive(Default)]
struct RecordLog {
  scan_li: RefCell<Vec<Range>>,
  get_li: RefCell<Vec<Vec<u8>>>,
  copr_li: RefCell<Vec<Range>>,
}

#[derive(Clone)]
struct RecordingClient {
  inner: MockTiKvClient,
  log: Rc<RecordLog>,
}

impl KvIdentity for RecordingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for RecordingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for RecordingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .log
      .get_li
      .borrow_mut()
      .extend(req.key_li.iter().cloned());
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .log
      .scan_li
      .borrow_mut()
      .push((req.begin.clone(), req.end.clone()));
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .log
      .scan_li
      .borrow_mut()
      .push((req.begin.clone(), req.end.clone()));
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    for task in &req.task_li {
      self
        .log
        .copr_li
        .borrow_mut()
        .push((task.range.start.clone(), task.range.end.clone()));
    }
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_suffix(start, end, max_region, budget).await
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

struct Fixture {
  engine: Rc<EngineCtx<RecordingClient>>,
  session: EmbedSqlSession<RecordingClient>,
  log: Rc<RecordLog>,
  org_id: OrgId,
  db_id: DatabaseId,
  cluster: MockCluster,
  prefix: Vec<u8>,
}

fn text_handle(text: &str) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(BYTEA_TAG);
  encode_memcmp(text.as_bytes(), &mut out);
  out
}

impl Fixture {
  async fn new(copr: bool) -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let log = Rc::new(RecordLog::default());
    let client = RecordingClient {
      inner: MockTiKvClient::new(cluster.clone(), keyspace),
      log: Rc::clone(&log),
    };
    let mut engine = EngineCtx::from_backend(client.clone(), &cfg)?;
    if copr {
      engine.install_copr_client(Rc::new(CoprClient::new(client)));
    }
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, database, role).identity,
    );
    let mut fixture = Self {
      engine,
      session,
      log,
      org_id,
      db_id,
      cluster,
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
    let row_li = ROW_LI
      .iter()
      .map(|(k, v)| {
        let mut handle = self.prefix.clone();
        handle.extend_from_slice(&text_handle(k));
        CoprRow::new(
          handle,
          vec![CoprValue::Text((*k).into()), CoprValue::Int(i64::from(*v))],
        )
      })
      .collect();
    self.cluster.seed_table(meta.phys_table_id, row_li);
    Ok(())
  }

  fn clear(&self) {
    self.log.scan_li.borrow_mut().clear();
    self.log.get_li.borrow_mut().clear();
    self.log.copr_li.borrow_mut().clear();
  }

  fn table_scan_li(&self) -> Vec<Range> {
    self
      .log
      .scan_li
      .borrow()
      .iter()
      .filter(|(begin, _)| begin.starts_with(&self.prefix))
      .cloned()
      .collect()
  }
}

async fn run_row_li(
  session: &mut EmbedSqlSession<RecordingClient>,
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
fn short_and_nul_text_pk_bounds_match_local_and_dag() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut local = Fixture::new(false).await?;
    let mut dag = Fixture::new(true).await?;
    let full_start = local.prefix.clone();
    let full_stop = strinc(&full_start).expect("table prefix successor");
    local.clear();
    run_row_li(&mut local.session, "SELECT k, v FROM text_pk ORDER BY v, k").await?;
    let local_full = local.table_scan_li();
    assert_eq!(
      local_full.first().cloned(),
      Some((full_start.clone(), full_stop.clone())),
      "baseline local scan must cover the full table span"
    );
    dag.clear();
    run_row_li(&mut dag.session, "SELECT k, v FROM text_pk ORDER BY v, k").await?;
    let dag_full = dag.log.copr_li.borrow().clone();
    assert!(!dag_full.is_empty(), "baseline DAG scan must hit TiKV");

    let eq_a = text_handle("a");
    let gt_a = strinc(&eq_a).expect("text handle always has a successor");
    let le_a0 = text_handle("a\0");
    let lt_aa = text_handle("aa");
    let ge_a0b = text_handle("a\0b");
    let gt_a0b = strinc(&ge_a0b).expect("text handle always has a successor");
    let le_aaa = strinc(&text_handle("aaa")).expect("text handle always has a successor");
    let ge_b = text_handle("b");
    let gt_b = strinc(&ge_b).expect("text handle always has a successor");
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
        stop: Some(strinc(&le_a0).expect("text handle always has a successor")),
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

      local.clear();
      let local_rows = run_row_li(&mut local.session, &sql).await?;
      let local_range_li = local.table_scan_li();
      assert_eq!(local_rows, expected, "local scan: {}", case.pred);
      if local_range_li.is_empty() {
        assert!(
          local.log.get_li.borrow().contains(&expected_begin),
          "local point key missing for {}: {:?}",
          case.pred,
          local.log.get_li.borrow()
        );
      } else {
        assert_eq!(
          local_range_li.first().cloned(),
          Some((expected_begin.clone(), expected_end)),
          "local scan bounds for {}",
          case.pred
        );
      }

      dag.clear();
      let dag_rows = run_row_li(&mut dag.session, &sql).await?;
      let dag_range_li = dag.log.copr_li.borrow().clone();
      if dag_range_li.is_empty() {
        assert_eq!(dag_rows, expected, "DAG scan: {}", case.pred);
        assert!(
          dag.log.get_li.borrow().contains(&expected_begin),
          "DAG point key missing for {}: {:?}",
          case.pred,
          dag.log.get_li.borrow()
        );
      } else {
        // The in-memory coprocessor only evaluates text equality, so text
        // range selections stay unverified there; assert the narrowed TiKV
        // range itself instead of replaying an unsupported scalar.
        let (full_beg, full_end) = dag_full.first().expect("DAG baseline span");
        for range in &dag_range_li {
          assert!(
            !dag_full.contains(range),
            "DAG scan for {} degraded to the full table span: {range:?}",
            case.pred
          );
          if case.start.is_some() {
            assert!(
              range.0.as_slice() > full_beg.as_slice(),
              "DAG lower bound missing for {}: {range:?}",
              case.pred
            );
          }
          if case.stop.is_some() {
            assert!(
              !range.1.is_empty() && range.1.as_slice() < full_end.as_slice(),
              "DAG upper bound missing for {}: {range:?}",
              case.pred
            );
          }
        }
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
