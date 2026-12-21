//! End-to-end PostgreSQL `INSERT` and `COPY FROM` cross-region batch probe tests (`r6s5`).

use core::cell::RefCell;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt};
use worker::{diag, on_worker};

use crate::{support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

const REGION_WINDOW_CONCURRENCY: usize = 8;

#[derive(Clone, Debug, Default)]
struct ProbeStat {
  get_round_cnt: u64,
  lock_round_cnt: u64,
  region_req_cnt: u64,
  window_round_cnt: u64,
  last_prewrite_key_li: Vec<Vec<u8>>,
}

#[derive(Clone)]
struct ProbeCountClient {
  inner: MockTiKvClient,
  stat: Rc<RefCell<ProbeStat>>,
}

impl ProbeCountClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      stat: Rc::new(RefCell::new(ProbeStat::default())),
    }
  }

  fn stat(&self) -> ProbeStat {
    self.stat.borrow().clone()
  }

  fn reset_stat(&self) {
    let prev = self.stat.borrow().last_prewrite_key_li.clone();
    *self.stat.borrow_mut() = ProbeStat {
      last_prewrite_key_li: prev,
      ..ProbeStat::default()
    };
  }

  fn record_batch(&self, key_li: &[Vec<u8>], is_lock: bool) {
    let region_cnt = self.distinct_region_cnt(key_li);
    let mut stat = self.stat.borrow_mut();
    if is_lock {
      stat.lock_round_cnt = stat.lock_round_cnt.saturating_add(1);
    } else {
      stat.get_round_cnt = stat.get_round_cnt.saturating_add(1);
    }
    stat.region_req_cnt = stat
      .region_req_cnt
      .saturating_add(u64::try_from(region_cnt).unwrap_or(u64::MAX));
    let win = region_cnt.div_ceil(REGION_WINDOW_CONCURRENCY).max(1);
    stat.window_round_cnt = stat
      .window_round_cnt
      .saturating_add(u64::try_from(win).unwrap_or(u64::MAX));
  }

  fn distinct_region_cnt(&self, key_li: &[Vec<u8>]) -> usize {
    let region_li = self.inner.cluster().region_li();
    let mut id_set = HashSet::with_capacity(key_li.len());
    for key in key_li {
      let physical = self.inner.keyspace().pack_key(key);
      if let Some(region) = region_li.iter().find(|region| {
        region.start_key.as_slice() <= physical.as_slice()
          && (region.end_key.is_empty() || physical.as_slice() < region.end_key.as_slice())
      }) {
        id_set.insert(region.id);
      }
    }
    id_set.len().max(1)
  }
}

impl KvIdentity for ProbeCountClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for ProbeCountClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let key_li: Vec<Vec<u8>> = req
      .mutation_li
      .iter()
      .map(|entry| entry.key.clone())
      .filter(|key| !anydb_catalog::is_system_key(key))
      .collect();
    if !key_li.is_empty() {
      self.stat.borrow_mut().last_prewrite_key_li = key_li;
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    if req.request_source.as_deref() != Some("internal_catalog") {
      self.record_batch(&req.key_li, true);
    }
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

impl KvClient for ProbeCountClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if req.request_source.as_deref() != Some("internal_catalog") {
      self.record_batch(&req.key_li, false);
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: anydb_kv::ScanLockReq) -> KvResult<anydb_kv::ScanLockResp> {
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

async fn new_session() -> Result<
  (
    EmbedSqlSession<ProbeCountClient>,
    ProbeCountClient,
    MockCluster,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let client = ProbeCountClient::new(MockTiKvClient::new(cluster.clone(), keyspace));
  let engine = Rc::new(EngineCtx::from_backend(client.clone(), &cfg)?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, database, role).identity.clone();
  Ok((EmbedSqlSession::new(engine, auth), client, cluster))
}

async fn exec_ok<'s>(
  session: &'s mut EmbedSqlSession<ProbeCountClient>,
  sql: &str,
) -> Result<Vec<ExecOutput<'s>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)
}

fn first_cell_text(out: &[ExecOutput]) -> Result<String, Box<dyn error::Error>> {
  let [ExecOutput::RowSet(batch)] = out else {
    return Err("row set expected".into());
  };
  let raw = batch
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_ref())
    .ok_or("missing first cell")?;
  Ok(String::from_utf8_lossy(raw).into_owned())
}

fn build_values_insert(table: &str, start: i64, cnt: usize) -> String {
  let mut sql = format!("INSERT INTO {table} (id, u1, u2) VALUES ");
  for idx in 0..cnt {
    if idx > 0 {
      sql.push(',');
    }
    let id = start + i64::try_from(idx).unwrap_or(0);
    sql.push_str(&format!("({id}, 'k{id:06}', {})", id * 10));
  }
  sql
}

fn build_copy_payload(start: i64, cnt: usize) -> Vec<u8> {
  let mut buf = Vec::with_capacity(cnt * 24);
  for idx in 0..cnt {
    let id = start + i64::try_from(idx).unwrap_or(0);
    buf.extend_from_slice(format!("{id}\tk{id:06}\t{}\n", id * 10).as_bytes());
  }
  buf
}

fn split_from_last_prewrite(client: &ProbeCountClient, cluster: &MockCluster) {
  let mut key_li = client.stat().last_prewrite_key_li;
  key_li.sort();
  key_li.dedup();
  for key in key_li.into_iter().skip(1) {
    let packed = client.keyspace().pack_key(&key);
    let _ = cluster.split_region(&packed);
  }
}

#[test]
fn r6s5_pg_insert_and_copy_batch_probe_counts_and_equivalence() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (mut session, client, cluster) = new_session().await?;
      exec_ok(
        &mut session,
        "CREATE TABLE t_ins (id int PRIMARY KEY, u1 text UNIQUE, u2 int UNIQUE)",
      )
      .await?;
      exec_ok(&mut session, "INSERT INTO t_ins VALUES (0, 'k000000', 0)").await?;
      split_from_last_prewrite(&client, &cluster);
      exec_ok(&mut session, "DELETE FROM t_ins WHERE id = 0").await?;

      exec_ok(
        &mut session,
        "CREATE TABLE t_cp (id int PRIMARY KEY, u1 text UNIQUE, u2 int UNIQUE)",
      )
      .await?;

      // 1-row fast path uses 0 probe rounds; 2-row uses 1 round; 1024-row uses <= 8 rounds.
      for (cnt, expected_round) in [(1_usize, 0_u64), (2, 1), (1024, 8)] {
        exec_ok(&mut session, "DELETE FROM t_ins").await?;
        exec_ok(&mut session, "DELETE FROM t_cp").await?;

        let sql = build_values_insert("t_ins", 1, cnt);
        client.reset_stat();
        exec_ok(&mut session, &sql).await?;
        let ins_stat = client.stat();
        assert_eq!(ins_stat.get_round_cnt, expected_round);
        if cnt > 1 {
          assert_eq!(ins_stat.region_req_cnt, expected_round * 3);
        } else {
          assert_eq!(ins_stat.region_req_cnt, 0);
        }

        let copy_buf = build_copy_payload(1, cnt);
        client.reset_stat();
        exec_ok(&mut session, "COPY t_cp FROM STDIN").await?;
        session
          .copy_in_data(
            &copy_buf,
            TimeoutBudget::empty(),
            &AbortSource::new().token(),
          )
          .await
          .map_err(diag)?;
        let copied = session
          .copy_in_finish(TimeoutBudget::empty(), &AbortSource::new().token())
          .await
          .map_err(diag)?;
        assert_eq!(copied, u64::try_from(cnt).unwrap_or(0));
        let cp_stat = client.stat();
        assert_eq!(cp_stat.get_round_cnt, expected_round);
      }

      // Equivalence on duplicate rejection (first error + final row count).
      exec_ok(&mut session, "DELETE FROM t_ins").await?;
      exec_ok(&mut session, "DELETE FROM t_cp").await?;
      exec_ok(&mut session, "INSERT INTO t_ins VALUES (50, 'dup', 500)").await?;
      exec_ok(&mut session, "INSERT INTO t_cp VALUES (50, 'dup', 500)").await?;

      let dup_ins = format!(
        "{}, (51, 'dup', 510), (52, 'ok52', 520)",
        build_values_insert("t_ins", 1, 10)
      );
      let ins_err = session
        .execute_simple(
          &dup_ins,
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("insert duplicate must fail");
      assert_eq!(ins_err.sqlstate, "23505");

      let mut dup_copy = build_copy_payload(1, 10);
      dup_copy.extend_from_slice(b"51\tdup\t510\n52\tok52\t520\n");
      exec_ok(&mut session, "COPY t_cp FROM STDIN").await?;
      session
        .copy_in_data(
          &dup_copy,
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let cp_err = session
        .copy_in_finish(TimeoutBudget::empty(), &AbortSource::new().token())
        .await
        .expect_err("copy duplicate must fail");
      assert_eq!(cp_err.sqlstate, ins_err.sqlstate);

      let ins_cnt = first_cell_text(&exec_ok(&mut session, "SELECT count(*) FROM t_ins").await?)?;
      let cp_cnt = first_cell_text(&exec_ok(&mut session, "SELECT count(*) FROM t_cp").await?)?;
      assert_eq!(ins_cnt, "1");
      assert_eq!(cp_cnt, "1");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn r6s5_pg_insert_select_returning_over_chunk_and_partition() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (mut session, client, _) = new_session().await?;
      exec_ok(
        &mut session,
        "CREATE TABLE src_t (id int PRIMARY KEY, u1 text, u2 int)",
      )
      .await?;
      exec_ok(
        &mut session,
        "CREATE TABLE dst_t (id int PRIMARY KEY, u1 text UNIQUE, u2 int UNIQUE)",
      )
      .await?;
      exec_ok(&mut session, &build_values_insert("src_t", 1, 1500)).await?;

      client.reset_stat();
      let out = exec_ok(
        &mut session,
        "INSERT INTO dst_t SELECT id, u1, u2 FROM src_t ORDER BY id RETURNING id",
      )
      .await?;
      let stat = client.stat();
      assert_eq!(stat.get_round_cnt, 12, "ceil(1500/128) == 12 batches");
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("returning row set expected".into());
      };
      assert_eq!(
        batch.row_li.len(),
        1500,
        "all returning chunks > 1024 must be drained"
      );
      assert_eq!(
        batch.row_li[0][0],
        Some(b"1".as_slice()),
        "returning order must preserve input order"
      );
      assert_eq!(batch.row_li[1499][0], Some(b"1500".as_slice()));

      // Partitioned table cross-partition batch insert & copy.
      exec_ok(
        &mut session,
        "CREATE TABLE pt (id int PRIMARY KEY, u1 text UNIQUE) PARTITION BY RANGE (id); \
         CREATE TABLE pt_a PARTITION OF pt FOR VALUES FROM (0) TO (200); \
         CREATE TABLE pt_b PARTITION OF pt FOR VALUES FROM (200) TO (500)",
      )
      .await?;
      let mut ins_pt = String::from("INSERT INTO pt (id, u1) VALUES ");
      for id in 1..=256 {
        if id > 1 {
          ins_pt.push(',');
        }
        ins_pt.push_str(&format!("({id}, 'p{id}')"));
      }
      client.reset_stat();
      exec_ok(&mut session, &ins_pt).await?;
      let pt_stat = client.stat();
      assert_eq!(
        pt_stat.get_round_cnt, 2,
        "256 rows across partitions = 2 rounds"
      );
      assert_eq!(
        first_cell_text(&exec_ok(&mut session, "SELECT count(*) FROM pt").await?)?,
        "256"
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn r6s5_pg_savepoint_conflict_update_nextval_and_trigger_fallback() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (mut session, client, _) = new_session().await?;
      exec_ok(
        &mut session,
        "CREATE TABLE sp_t (id int PRIMARY KEY, u1 text UNIQUE)",
      )
      .await?;
      exec_ok(&mut session, "INSERT INTO sp_t VALUES (1, 'keep')").await?;
      exec_ok(&mut session, "BEGIN").await?;
      exec_ok(&mut session, "INSERT INTO sp_t VALUES (2, 'outer')").await?;
      exec_ok(&mut session, "SAVEPOINT s1").await?;
      client.reset_stat();
      let err = session
        .execute_simple(
          "INSERT INTO sp_t VALUES (3, 'a'), (4, 'keep'), (5, 'b')",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("conflict inside savepoint must fail");
      assert_eq!(err.sqlstate, "23505");
      assert_eq!(
        client.stat().lock_round_cnt,
        2,
        "savepoint depth > 0 uses 1 batch_get_for_update plus 1 fresh_row lock on conflict"
      );
      exec_ok(&mut session, "ROLLBACK TO SAVEPOINT s1").await?;
      exec_ok(&mut session, "COMMIT").await?;
      assert_eq!(
        first_cell_text(&exec_ok(&mut session, "SELECT count(*) FROM sp_t").await?)?,
        "2"
      );

      // ON CONFLICT DO UPDATE keeps sequential conflict resolution semantics.
      exec_ok(
        &mut session,
        "CREATE TABLE oc_t (id int PRIMARY KEY, u1 text UNIQUE, cnt int)",
      )
      .await?;
      exec_ok(&mut session, "INSERT INTO oc_t VALUES (1, 'a', 10)").await?;
      exec_ok(
        &mut session,
        "INSERT INTO oc_t VALUES (2, 'a', 5), (3, 'b', 7) \
         ON CONFLICT (u1) DO UPDATE SET cnt = oc_t.cnt + EXCLUDED.cnt",
      )
      .await?;
      assert_eq!(
        first_cell_text(&exec_ok(&mut session, "SELECT cnt FROM oc_t WHERE id = 1").await?)?,
        "15"
      );

      // Deferred nextval does not over-consume sequence when an earlier row conflicts.
      exec_ok(&mut session, "CREATE SEQUENCE r6s5_seq").await?;
      exec_ok(
        &mut session,
        "CREATE TABLE seq_t (id int PRIMARY KEY, u1 text UNIQUE, s bigint DEFAULT nextval('r6s5_seq'))",
      )
      .await?;
      exec_ok(&mut session, "INSERT INTO seq_t (id, u1) VALUES (1, 'dup')").await?;
      let seq_err = session
        .execute_simple(
          "INSERT INTO seq_t (id, u1) VALUES (2, 'dup'), (3, 'after')",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("first row conflict must reject");
      assert_eq!(seq_err.sqlstate, "23505");
      exec_ok(&mut session, "INSERT INTO seq_t (id, u1) VALUES (4, 'ok')").await?;
      assert_eq!(
        first_cell_text(&exec_ok(&mut session, "SELECT s FROM seq_t WHERE id = 4").await?)?,
        "3",
        "only row 2 consumed seq=2 before failing; row 3 never burned seq"
      );

      // BEFORE INSERT trigger falls back to sequential per-row execution.
      exec_ok(
        &mut session,
        "CREATE TABLE trig_t (id int PRIMARY KEY, u1 text UNIQUE, note text)",
      )
      .await?;
      exec_ok(
        &mut session,
        "CREATE FUNCTION r6s5_bi_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF NEW.id = 2 THEN RETURN NULL; END IF; \
           NEW.note := NEW.u1 || '_ok'; \
           RETURN NEW; \
         END; $$",
      )
      .await?;
      exec_ok(
        &mut session,
        "CREATE TRIGGER r6s5_bi_trig BEFORE INSERT ON trig_t \
         FOR EACH ROW EXECUTE FUNCTION r6s5_bi_fn()",
      )
      .await?;
      exec_ok(
        &mut session,
        "INSERT INTO trig_t (id, u1) VALUES (1, 'a'), (2, 'skip'), (3, 'c')",
      )
      .await?;
      assert_eq!(
        first_cell_text(&exec_ok(&mut session, "SELECT count(*) FROM trig_t").await?)?,
        "2"
      );
      assert_eq!(
        first_cell_text(&exec_ok(&mut session, "SELECT note FROM trig_t WHERE id = 3").await?)?,
        "c_ok"
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
