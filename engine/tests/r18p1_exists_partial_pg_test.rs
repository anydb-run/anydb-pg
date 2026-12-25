//! End-to-end `EXISTS` `PartialAgg` leaf wiring checks against `anydb_pg_engine`.

use std::{error, rc::Rc};

use anydb_mock_kv::ScopedMemKvStore;
use anydb_spi_kv::KvStore;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_ids<B: KvStore + Clone + 'static>(session: &mut EmbedSqlSession<B>, sql: &str) -> TestResult<Vec<String>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  let mut ids = Vec::new();
  if let ExecOutput::RowSet(batch) = last {
    for row in batch.row_li {
      if let Some(Some(cell)) = row.first() {
        ids.push(String::from_utf8_lossy(cell).into_owned());
      }
    }
  }
  Ok(ids)
}

async fn run_explain<B: KvStore + Clone + 'static>(session: &mut EmbedSqlSession<B>, sql: &str) -> TestResult<String> {
  Ok(run_ids(session, sql).await?.join("\n"))
}

use anydb_base::{TimeoutBudget, TimeoutCeiling};

#[test]
fn exists_partial_agg_wires_dedupe_and_minmax_and_falls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = anydb_base::OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session: EmbedSqlSession<ScopedMemKvStore> =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, database, role).identity);

    run_ids(&mut session, "CREATE TABLE p (id BIGINT PRIMARY KEY, tag BIGINT)").await?;
    run_ids(
      &mut session,
      "CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT, tag BIGINT)",
    )
    .await?;
    run_ids(
      &mut session,
      "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)",
    )
    .await?;
    run_ids(
      &mut session,
      "INSERT INTO c VALUES (1, 1, 10), (2, 1, 10), (3, 2, 20), (4, 2, 99), (5, 3, NULL), (6, 4, NULL), (7, 4, 40)",
    )
    .await?;

    // 1. Residual-free EXISTS pushes `PartialAgg` deduplication (`group_by_cnt=1 agg_cnt=0`).
    let q1 = "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c WHERE c.pid = p.id) ORDER BY id";
    let got = run_ids(&mut session, q1).await?;
    assert_eq!(got, vec!["1", "2", "3", "4"]);
    let exp1 = run_explain(&mut session, &format!("EXPLAIN (SCAN) {q1}")).await?;
    assert!(
      exp1.contains("PartialAgg group_by_cnt=1 agg_cnt=0"),
      "expected PartialAgg dedupe pushdown in EXPLAIN (SCAN):\n{exp1}"
    );

    // 2. Single-column `<>` residual pushes `GROUP BY pid, MIN(tag), MAX(tag)` (`agg_cnt=2`).
    let q2 = "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c WHERE c.pid = p.id AND c.tag <> p.tag) ORDER BY id";
    let got = run_ids(&mut session, q2).await?;
    assert_eq!(got, vec!["2"]);
    let exp2 = run_explain(&mut session, &format!("EXPLAIN (SCAN) {q2}")).await?;
    assert!(
      exp2.contains("PartialAgg group_by_cnt=1 agg_cnt=2"),
      "expected PartialAgg MIN/MAX pushdown in EXPLAIN (SCAN):\n{exp2}"
    );

    // 3. Non-pushable local filter skips PartialAgg pushdown and preserves exact output.
    let q3 = "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c WHERE c.pid = p.id AND c.tag::text ~ '^1') ORDER BY id";
    let got = run_ids(&mut session, q3).await?;
    assert_eq!(got, vec!["1"]);
    let exp3 = run_explain(&mut session, &format!("EXPLAIN (SCAN) {q3}")).await?;
    assert!(
      !exp3.contains("PartialAgg"),
      "non-pushable regex filter must skip PartialAgg:\n{exp3}"
    );

    // 4. Static system table scan (`<= STATIC_MAX`) skips PartialAgg in both EXPLAIN (SCAN) and execution.
    let q_sys = "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM pg_catalog.pg_class pc WHERE pc.oid::bigint = p.id) ORDER BY id";
    let sys_got = run_ids(&mut session, q_sys).await?;
    assert!(sys_got.is_empty());
    let exp_sys = run_explain(&mut session, &format!("EXPLAIN (SCAN) {q_sys}")).await?;
    assert!(
      !exp_sys.contains("PartialAgg"),
      "static system table scan must skip PartialAgg in EXPLAIN (SCAN):\n{exp_sys}"
    );

    // 5. `LocalExec::KvScan` (non-finite numeric default) skips PartialAgg in both EXPLAIN (SCAN) and execution.
    run_ids(
      &mut session,
      "CREATE TABLE c_kv (id BIGINT PRIMARY KEY, pid BIGINT, v NUMERIC(10, 2))",
    )
    .await?;
    run_ids(
      &mut session,
      "INSERT INTO c_kv VALUES (1, 1, 1.50), (2, 3, 2.50)",
    )
    .await?;
    {
      let mut dir = engine.probe().dir.borrow_mut();
      let entry = dir
        .table_mut(org_id, db_id, "c_kv")
        .ok_or("missing table c_kv")?;
      let col = entry
        .meta
        .column_li
        .iter_mut()
        .find(|col| col.name.as_str() == "v")
        .ok_or("missing column v")?;
      col.has_non_finite_numeric = true;
    }
    let q_kv = "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c_kv WHERE c_kv.pid = p.id AND c_kv.v IS NOT NULL) ORDER BY id";
    let kv_got = run_ids(&mut session, q_kv).await?;
    assert_eq!(kv_got, vec!["1", "3"]);
    let exp_kv = run_explain(&mut session, &format!("EXPLAIN (SCAN) {q_kv}")).await?;
    assert!(
      !exp_kv.contains("PartialAgg"),
      "LocalExec::KvScan scan must skip PartialAgg in EXPLAIN (SCAN):\n{exp_kv}"
    );

    // 6. Trigger transition table scan executes EXISTS without PartialAgg error (EXPLAIN inside routine is unsupported).
    run_ids(&mut session, "CREATE TABLE t_src (pid BIGINT)").await?;
    run_ids(&mut session, "CREATE TABLE t_log (matched BIGINT)").await?;
    run_ids(
      &mut session,
      "CREATE FUNCTION trg_nt_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
       DECLARE cnt BIGINT; \
       BEGIN \
         SELECT count(*) INTO cnt FROM p WHERE EXISTS (SELECT 1 FROM nt WHERE nt.pid = p.id); \
         INSERT INTO t_log VALUES (cnt); \
         RETURN NULL; \
       END; $$",
    )
    .await?;
    run_ids(
      &mut session,
      "CREATE TRIGGER trg_nt AFTER INSERT ON t_src REFERENCING NEW TABLE AS nt FOR EACH STATEMENT EXECUTE FUNCTION trg_nt_fn()",
    )
    .await?;
    run_ids(&mut session, "INSERT INTO t_src VALUES (2), (4), (4)").await?;
    let trg_cnt = run_ids(&mut session, "SELECT matched FROM t_log").await?;
    assert_eq!(trg_cnt, vec!["2"]);

    Ok(())
  }))
}
