//! End-to-end PostgreSQL `INSERT` and `COPY FROM` batch probe tests (`r6s5`).

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeMetric, ProbeStore};
use worker::{diag, on_worker};

use crate::{probe_store, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session() -> Result<
  (
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    EmbedSqlSession<ProbeStore>,
    Rc<ProbeMetric>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(client, keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let engine = instance.engine_handle();
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, database, role).identity.clone();
  Ok((instance, EmbedSqlSession::new(engine, auth), metric))
}

async fn exec_ok<'s, B: KvStore + Clone + 'static>(
  session: &'s mut EmbedSqlSession<B>,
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

fn ddl_fence_get_cnt(metric: &ProbeMetric) -> usize {
  metric
    .get_key_li
    .borrow()
    .iter()
    .filter(|key| key.len() == 12 && key.starts_with(b"t") && key.ends_with(b"_s\x01"))
    .count()
}

fn build_copy_payload(start: i64, cnt: usize) -> Vec<u8> {
  let mut buf = Vec::with_capacity(cnt * 24);
  for idx in 0..cnt {
    let id = start + i64::try_from(idx).unwrap_or(0);
    buf.extend_from_slice(format!("{id}\tk{id:06}\t{}\n", id * 10).as_bytes());
  }
  buf
}

#[test]
fn r6s5_pg_insert_and_copy_batch_probe_counts_and_equivalence() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (instance, mut session, metric) = new_session().await?;
      exec_ok(
        &mut session,
        "CREATE TABLE t_ins (id int PRIMARY KEY, u1 text UNIQUE, u2 int UNIQUE)",
      )
      .await?;
      exec_ok(&mut session, "INSERT INTO t_ins VALUES (0, 'k000000', 0)").await?;
      exec_ok(&mut session, "DELETE FROM t_ins WHERE id = 0").await?;

      exec_ok(
        &mut session,
        "CREATE TABLE t_cp (id int PRIMARY KEY, u1 text UNIQUE, u2 int UNIQUE)",
      )
      .await?;

      // 1-row fast path uses 0 probe rounds; 2-row uses 1 round; 1024-row uses 8 rounds.
      // Under R2L8_01, each commit adds 1 `batch_get` on `table_ddl_fence_key` while
      // hot-leased `SchemaValidator` keeps `obj_key` (`meta_obj_get_cnt`) at 0.
      for (cnt, expected_round) in [(1_usize, 0_u64), (2, 1), (1024, 8)] {
        exec_ok(&mut session, "DELETE FROM t_ins").await?;
        exec_ok(&mut session, "DELETE FROM t_cp").await?;

        let sql = build_values_insert("t_ins", 1, cnt);
        metric.reset();
        exec_ok(&mut session, &sql).await?;
        assert_eq!(
          metric.meta_obj_get_cnt.get(),
          0,
          "hot lease must skip obj_key catalog read on t_ins"
        );
        assert_eq!(
          ddl_fence_get_cnt(&metric),
          1,
          "commit must read table_ddl_fence_key once"
        );
        assert_eq!(metric.batch_get_req_cnt.get(), expected_round + 1);

        let copy_buf = build_copy_payload(1, cnt);
        metric.reset();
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
        // The first non-pristine write to `t_cp` verifies its schema fence once
        // (+1 batch_get on obj_key); later COPY rounds skip obj_key via the
        // verified node-lease proof, while R2L8_01 adds 1 `table_ddl_fence_key`
        // `batch_get` per commit.
        assert_eq!(
          metric.meta_obj_get_cnt.get(),
          u64::from(cnt == 1),
          "only first non-pristine COPY checks obj_key"
        );
        assert_eq!(
          ddl_fence_get_cnt(&metric),
          1,
          "COPY commit must read table_ddl_fence_key once"
        );
        let expected_copy_round = if cnt == 1 {
          expected_round + 2
        } else {
          expected_round + 1
        };
        assert_eq!(metric.batch_get_req_cnt.get(), expected_copy_round);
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
      instance.shutdown().await?;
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
      let (instance, mut session, metric) = new_session().await?;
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

      metric.reset();
      let out = exec_ok(
        &mut session,
        "INSERT INTO dst_t SELECT id, u1, u2 FROM src_t ORDER BY id RETURNING id",
      )
      .await?;
      // 12 batch probe rounds (ceil(1500/128)) + 4 first-write checks on
      // unverified `dst_t` (1 schema fence batch_get + 3 durable table-lock checks)
      // + 1 R2L8_01 `table_ddl_fence_key` batch_get on commit.
      assert_eq!(
        metric.meta_obj_get_cnt.get(),
        1,
        "first write on unverified dst_t checks obj_key once"
      );
      assert_eq!(
        ddl_fence_get_cnt(&metric),
        1,
        "commit must read table_ddl_fence_key once"
      );
      assert_eq!(
        metric.batch_get_req_cnt.get(),
        17,
        "ceil(1500/128) == 12 batches + initial fence/table-lock checks + 1 table_ddl_fence_key batch_get"
      );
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
      metric.reset();
      exec_ok(&mut session, &ins_pt).await?;
      // 2 batch probe rounds + 1 initial schema-fence check for leaf partitions
      // `pt_a`/`pt_b` + 1 R2L8_01 `batch_get` covering both leaf `table_ddl_fence_key`s.
      assert_eq!(
        ddl_fence_get_cnt(&metric),
        2,
        "commit must read table_ddl_fence_key once per written leaf partition"
      );
      assert_eq!(
        metric.batch_get_req_cnt.get(),
        4,
        "256 rows across partitions = 2 probe rounds + 1 initial partition fence check + 1 table_ddl_fence_key batch_get"
      );
      assert_eq!(
        first_cell_text(&exec_ok(&mut session, "SELECT count(*) FROM pt").await?)?,
        "256"
      );
      instance.shutdown().await?;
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
      let (instance, mut session, metric) = new_session().await?;
      exec_ok(
        &mut session,
        "CREATE TABLE sp_t (id int PRIMARY KEY, u1 text UNIQUE)",
      )
      .await?;
      exec_ok(&mut session, "INSERT INTO sp_t VALUES (1, 'keep')").await?;
      exec_ok(&mut session, "BEGIN").await?;
      exec_ok(&mut session, "INSERT INTO sp_t VALUES (2, 'outer')").await?;
      exec_ok(&mut session, "SAVEPOINT s1").await?;
      metric.reset();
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
        metric.lock_req_cnt.get(),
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
      instance.shutdown().await?;
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
