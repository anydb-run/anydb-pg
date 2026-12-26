//! End-to-end coverage for streaming large `UPDATE`/`DELETE` batches under a
//! tight `work_mem` budget (`r7d5b2`).

use std::{error, future::Future, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, auth::try_auth_lookup,
};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use probe_store::{ProbeMetric, ProbeStore};
use simple::{exec, try_exec};
use stack::on_test_stack;
use support::resolve_keyspace;

use crate::{probe_store, simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn run_on_stack<F, Fut>(body: F) -> TestResult
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = TestResult>,
{
  on_test_stack(move || {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(body())).map_err(|err| err.to_string())
  })
}

async fn open_session(
  work_mem: usize,
  tag: &str,
) -> Result<(Rc<ProbeMetric>, EmbedSqlSession<ProbeStore>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig {
    work_mem,
    ..AnyDbConfig::default()
  };
  let cluster = MockKvCluster::new();
  let keyspace = resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    store, keyspace, &cfg,
  )?);
  let (org, database, role) = engine
    .seed(
      &format!("org_{tag}"),
      &format!("db_{tag}"),
      &format!("role_{tag}"),
      TimeoutCeiling::default(),
    )
    .await?;
  let session = EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((metric, session))
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|line| line.get(col))
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn seed_table<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  row_cnt: i64,
) -> TestResult {
  exec(
    session,
    "CREATE TABLE batch_t (id int8 PRIMARY KEY, v int8)",
  )
  .await?;
  for start in (1..=row_cnt).step_by(500) {
    let end = (start + 499).min(row_cnt);
    exec(
      session,
      &format!("INSERT INTO batch_t SELECT g, 0 FROM generate_series({start}, {end}) AS g"),
    )
    .await?;
  }
  Ok(())
}

#[test]
fn large_update_and_delete_stream_under_tight_work_mem() -> TestResult {
  run_on_stack(|| async {
    const ROW_CNT: i64 = 10_000;
    let (metric, mut session) = open_session(256 * 1024, "dml").await?;
    seed_table(&mut session, ROW_CNT).await?;

    let before_update = metric.lock_req_cnt.get();
    let updated = exec(&mut session, "UPDATE batch_t SET v = v + 1").await?;
    let update_lock_cnt = metric.lock_req_cnt.get().saturating_sub(before_update);
    assert_eq!(updated.tag, format!("UPDATE {ROW_CNT}"));
    assert!(
      update_lock_cnt <= 20,
      "source locks must be batched: {update_lock_cnt} calls for {ROW_CNT} rows"
    );
    let updated_cnt = exec(&mut session, "SELECT count(*) FROM batch_t WHERE v = 1").await?;
    assert_eq!(cell_text(&updated_cnt, 0, 0), ROW_CNT.to_string());

    let before_delete = metric.lock_req_cnt.get();
    let deleted = exec(&mut session, "DELETE FROM batch_t").await?;
    let delete_lock_cnt = metric.lock_req_cnt.get().saturating_sub(before_delete);
    assert_eq!(deleted.tag, format!("DELETE {ROW_CNT}"));
    assert!(
      delete_lock_cnt <= 20,
      "source locks must be batched: {delete_lock_cnt} calls for {ROW_CNT} rows"
    );
    let left_cnt = exec(&mut session, "SELECT count(*) FROM batch_t").await?;
    assert_eq!(cell_text(&left_cnt, 0, 0), "0");
    Ok(())
  })
}

#[test]
fn df1_38_invalid_scalar_text_reports_type_name_not_column_name() -> TestResult {
  run_on_stack(|| async {
    let (_, mut session) = open_session(256 * 1024, "df1_38_diag").await?;
    exec(&mut session, "CREATE TABLE df1_38_t (user_token uuid)").await?;
    let Err(diag) = try_exec(
      &mut session,
      "INSERT INTO df1_38_t (user_token) VALUES ('abc')",
    )
    .await
    else {
      return Err("expected 22P02 diagnostic for invalid uuid literal".into());
    };
    assert_eq!(diag.sqlstate, "22P02");
    assert!(
      diag.message.contains("invalid input syntax for type uuid"),
      "unexpected diagnostic message: {}",
      diag.message
    );
    assert!(
      !diag.message.contains("user_token"),
      "diagnostic must name type rather than column: {}",
      diag.message
    );
    Ok(())
  })
}
