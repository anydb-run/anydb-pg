//! `r15k4`: zero-rewrite `ADD COLUMN DEFAULT` encodes `ColumnInfo.default_val`
//! and unencodable `missing_val` falls back to local scan without error.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{
  AdaptiveWindow, ColId, OwnedDatum, SqlDecimal, SqlType, TableId, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::TableMeta;
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, CoprValue, DestroyReq, GetReq, KeyLi, KeyPage, KeyspaceCodec,
  KvClient, KvIdentity, KvResult, REQ_TYPE_DAG, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, auth::auth_lookup, sql::exec_bridge::compile_leaf_scan_dag,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_plan::{
  PlanId, PlanIr, PlanNode, ScanNode, ScanRoute,
  opt::{PushdownPlan, REQ_TYPE_DAG as PLAN_REQ_TYPE_DAG, ReadStrategy, TiKvExec},
};
use anydb_runtime::AnyDbConfig;
use anydb_store::row_prefix;
use anydb_tuple::{encode_i64, encode_tikv_column_default};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type EncodedRow = Vec<Option<Vec<u8>>>;

/// `MockTiKvClient` wrapper counting dispatched DAG requests and recording the
/// last protobuf `DagRequest` payload.
#[derive(Clone)]
struct RecordingKv {
  inner: MockTiKvClient,
  dag_cnt: Rc<Cell<u64>>,
  last_dag: Rc<RefCell<Vec<u8>>>,
}

impl RecordingKv {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      dag_cnt: Rc::new(Cell::new(0)),
      last_dag: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn dag_cnt(&self) -> u64 {
    self.dag_cnt.get()
  }

  fn reset_dag_cnt(&self) {
    self.dag_cnt.set(0);
    self.last_dag.borrow_mut().clear();
  }

  fn last_dag_contains(&self, needle: &[u8]) -> bool {
    let raw = self.last_dag.borrow();
    raw.windows(needle.len()).any(|win| win == needle)
  }
}

impl KvIdentity for RecordingKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for RecordingKv {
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

impl KvClient for RecordingKv {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_multi(&self, req_li: Vec<ScanReq>) -> KvResult<Vec<Vec<(Vec<u8>, Vec<u8>)>>> {
    self.inner.scan_multi(req_li).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key(req).await
  }

  async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key_reverse(req).await
  }

  async fn scan_key_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<KeyPage> {
    self.inner.scan_key_byte(req, byte_max).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_byte(req, byte_max).await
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
    if req.req_type == REQ_TYPE_DAG {
      self.dag_cnt.set(self.dag_cnt.get().saturating_add(1));
      *self.last_dag.borrow_mut() = req.dag_data.to_vec();
    }
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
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
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_row_li<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult<Vec<EncodedRow>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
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

async fn exec_ok<B: KvClient>(session: &mut EmbedSqlSession<B>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

fn seed_default_rows(cluster: &MockCluster, meta: &TableMeta) {
  let prefix = row_prefix(meta.phys_table_id, meta.scope_id);
  let mut row_li = Vec::with_capacity(2);
  for id in [1_i64, 2_i64] {
    let mut handle = prefix.clone();
    handle.extend_from_slice(&encode_i64(id));
    row_li.push(CoprRow::new(handle, vec![CoprValue::Int(id), CoprValue::Int(42)]));
  }
  cluster.seed_table(meta.phys_table_id, row_li);
}

fn table_scan_dag_for_cols(meta: &TableMeta, col_li: &[ColId]) -> TestResult<anydb_kv::ExecNode> {
  let mut plan = PlanIr::new();
  let start = u32::try_from(plan.col_ref_li.len())?;
  plan.col_ref_li.extend_from_slice(col_li);
  let end = u32::try_from(plan.col_ref_li.len())?;
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: meta.table_id,
    schema_sig: 1,
    scope_id: meta.scope_id,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: meta.tier_policy,
    order_li: Vec::new(),
  })))?;
  let plan_rc = Rc::new(plan.with_root(scan));
  let pushdown = PushdownPlan {
    exec_li: vec![TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: meta.scope_id,
    }],
    local_li: Vec::new(),
    read: ReadStrategy::default(),
    range_li: Vec::new(),
    paging_size: 0,
    scope_id: meta.scope_id,
    has_join: false,
    runtime_filter: None,
    output_offset_li: (0..u32::try_from(col_li.len())?).collect(),
    out_field_li: col_li
      .iter()
      .filter_map(|col_id| meta.column(*col_id).map(|col| col.pg_type))
      .collect(),
    primary_col_id_li: vec![ColId::new(1)],
    req_type: PLAN_REQ_TYPE_DAG,
    scan_route: ScanRoute::HotTiKv,
    scan_plan_id: Some(PlanId(0)),
    scan_table_id: Some(TableId::new(meta.table_id.get())),
  };
  let (_, compiled) = compile_leaf_scan_dag(&plan_rc, &pushdown, meta, &[])
    .map_err(diag)?
    .ok_or("expected compiled table scan DAG")?;
  Ok(compiled.plan.root)
}

#[test]
fn add_column_default_encodes_column_info_default_val_and_matches_local() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = RecordingKv::new(MockTiKvClient::new(cluster.clone(), keyspace.clone()));
    let mut dag_engine = EngineCtx::from_backend(backend.clone(), cfg.as_inner())?;
    dag_engine.install_copr_client(Rc::new(CoprClient::new(backend.clone())));
    let dag_engine = Rc::new(dag_engine);
    let (org, database, role) = dag_engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let mut dag_session =
      EmbedSqlSession::new(Rc::clone(&dag_engine), auth_lookup(org, database, role).identity);

    let local_engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (lorg, ldb, lrole) = local_engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut local_session = EmbedSqlSession::new(
      Rc::clone(&local_engine),
      auth_lookup(lorg, ldb, lrole).identity,
    );

    for sql in [
      "CREATE TABLE t (id int8 PRIMARY KEY)",
      "INSERT INTO t VALUES (1), (2)",
      "ALTER TABLE t ADD COLUMN c int4 DEFAULT 42",
    ] {
      exec_ok(&mut dag_session, sql).await?;
      exec_ok(&mut local_session, sql).await?;
    }

    let meta = dag_engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "t")
      .map(|entry| entry.meta.clone())
      .ok_or("missing table t metadata")?;
    let c_col = meta
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "c")
      .ok_or("missing column c")?;
    assert_eq!(c_col.missing_val, Some(OwnedDatum::Int4(42)));

    let expected_default =
      encode_tikv_column_default(SqlType::Int4, None, None, true, &OwnedDatum::Int4(42))
        .ok_or("expected encoded Int4(42) default")?;
    assert!(!expected_default.is_empty());

    let root = table_scan_dag_for_cols(&meta, &[ColId::new(1), c_col.col_id])?;
    let anydb_kv::ExecNode::TableScan { column_li, .. } = root else {
      return Err("expected TableScan root".into());
    };
    let wire_c = column_li
      .iter()
      .find(|col| col.column_id == i64::from(c_col.col_id.get()))
      .ok_or("missing wire column c")?;
    assert_eq!(wire_c.default_val, expected_default);

    seed_default_rows(&cluster, &meta);
    let mut field_needle = Vec::with_capacity(2 + expected_default.len());
    // Protobuf field 8 (`ColumnInfo.default_val`), wire type 2.
    field_needle.push(0x42);
    field_needle.push(u8::try_from(expected_default.len())?);
    field_needle.extend_from_slice(&expected_default);

    for sql in [
      "SELECT c FROM t ORDER BY id",
      "SELECT id FROM t WHERE c = 42 ORDER BY id",
    ] {
      backend.reset_dag_cnt();
      let dag_row_li = run_row_li(&mut dag_session, sql).await?;
      let local_row_li = run_row_li(&mut local_session, sql).await?;
      assert_eq!(dag_row_li, local_row_li, "mismatch for {sql}");
      assert!(backend.dag_cnt() > 0, "expected DAG pushdown for {sql}");
      assert!(
        backend.last_dag_contains(&field_needle),
        "expected encoded default_val in DagRequest for {sql}"
      );
    }

    // `MockTiKvClient::coprocessor` clips empty-handle aggregate rows against
    // `task.range.start` and `MockCluster::eval_node` does not project wide
    // seeded rows by `column_id`, so verify the pushed DAG wire payload and
    // local evaluation separately for `SELECT SUM(c) FROM t`.
    backend.reset_dag_cnt();
    let _ = run_row_li(&mut dag_session, "SELECT SUM(c) FROM t").await?;
    let local_sum_li = run_row_li(&mut local_session, "SELECT SUM(c) FROM t").await?;
    assert_eq!(local_sum_li, vec![vec![Some(b"84".to_vec())]]);
    assert!(backend.dag_cnt() > 0, "expected DAG pushdown for SELECT SUM(c) FROM t");
    assert!(
      backend.last_dag_contains(&field_needle),
      "expected encoded default_val in DagRequest for SELECT SUM(c) FROM t"
    );

    // An unencodable `missing_val` must fall back to local scan cleanly.
    exec_ok(
      &mut dag_session,
      "CREATE TABLE t_bad (id int8 PRIMARY KEY, x numeric(10, 2))",
    )
    .await?;
    exec_ok(&mut dag_session, "INSERT INTO t_bad VALUES (1, 12.50)").await?;
    {
      let mut dir = dag_engine.probe().dir.borrow_mut();
      let entry = dir
        .table_mut(org_id, db_id, "t_bad")
        .ok_or("missing table t_bad")?;
      let x_col = entry
        .meta
        .column_li
        .iter_mut()
        .find(|col| col.name.as_str() == "x")
        .ok_or("missing column x")?;
      x_col.missing_val = Some(OwnedDatum::Numeric(SqlDecimal::NaN));
    }
    backend.reset_dag_cnt();
    let bad_row_li = run_row_li(&mut dag_session, "SELECT id, x FROM t_bad").await?;
    assert_eq!(bad_row_li.len(), 1);
    assert_eq!(
      backend.dag_cnt(),
      0,
      "unencodable missing_val must stay local without error"
    );

    // Bounded NUMERIC(10, 2) stays pushable while finite, then flips its
    // monotonic metadata flag off TiKV TableScan once NaN/±Infinity is stored.
    // (`MockCluster::eval_node` does not project `TableScan` decimal payloads
    // by `column_id`, so check the DAG dispatch here and exact rows after the
    // column falls back to the local scan path.)
    exec_ok(
      &mut dag_session,
      "CREATE TABLE t_nf (id int8 PRIMARY KEY, v numeric(10, 2))",
    )
    .await?;
    exec_ok(&mut dag_session, "INSERT INTO t_nf VALUES (1, 1.25)").await?;
    backend.reset_dag_cnt();
    let _ = run_row_li(&mut dag_session, "SELECT id, v FROM t_nf ORDER BY id").await?;
    assert!(
      backend.dag_cnt() > 0,
      "finite bounded NUMERIC(10, 2) must keep TiKV TableScan pushdown"
    );
    exec_ok(
      &mut dag_session,
      "INSERT INTO t_nf VALUES (2, 'NaN'), (3, 'Infinity'), (4, '-Infinity')",
    )
    .await?;
    backend.reset_dag_cnt();
    let nf_row_li = run_row_li(&mut dag_session, "SELECT id, v FROM t_nf ORDER BY id").await?;
    assert_eq!(
      nf_row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"1.25".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"NaN".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"Infinity".to_vec())],
        vec![Some(b"4".to_vec()), Some(b"-Infinity".to_vec())],
      ]
    );
    assert_eq!(
      backend.dag_cnt(),
      0,
      "column holding non-finite numeric must stay local"
    );
    backend.reset_dag_cnt();
    let nf_cnt_li = run_row_li(&mut dag_session, "SELECT COUNT(v) FROM t_nf").await?;
    assert_eq!(nf_cnt_li, vec![vec![Some(b"4".to_vec())]]);
    assert_eq!(
      backend.dag_cnt(),
      0,
      "COUNT(v) over non-finite numeric must stay local"
    );
    let sum_err = run_row_li(&mut dag_session, "SELECT SUM(v) FROM t_nf").await;
    assert!(
      sum_err.is_err(),
      "local SUM on non-finite numeric must report 22000 instead of TiKV corruption"
    );
    Ok(())
  }))
}
