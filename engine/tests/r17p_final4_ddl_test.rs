//! End-to-end PG acceptance tests for the final 4 online DDL cards:
//! - r17p11: bound-expression volatility (no name guessing; stable zero-scan)
//! - r17p3: inline `ADD COLUMN` constraints (`UNIQUE`/`PK`/`CHECK`/`REFERENCES`)
//! - r17p5: durable `ADD COLUMN` task identity & heterogeneous conflict rejection
//! - r17p8: atomic multi-action `ALTER TABLE` with unified rollback

use std::{error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{ConstraintKind, SYS_META_OBJ, TableMeta, table_range};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvStore};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn new_session_on(
  cluster: &MockKvCluster,
) -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let keyspace = support::resolve_keyspace(cluster, &cfg)?;
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    cluster.scoped(keyspace.clone()),
    keyspace,
    &cfg,
  )?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok((engine.clone(), EmbedSqlSession::new(engine, auth)))
}

async fn new_probe_session_on(
  cluster: &MockKvCluster,
) -> Result<
  (
    Rc<ProbeMetric>,
    Rc<EngineCtx<ProbeStore>>,
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let keyspace = support::resolve_keyspace(cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    store, keyspace, &cfg,
  )?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok((
    metric,
    Rc::clone(&engine),
    EmbedSqlSession::new(engine, auth),
  ))
}

async fn new_session() -> Result<
  (
    MockKvCluster,
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let cluster = MockKvCluster::new();
  let (engine, session) = new_session_on(&cluster).await?;
  Ok((cluster, engine, session))
}

async fn exec_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<PgDiag>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn run_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

async fn load_persisted_table_meta(
  cluster: &MockKvCluster,
  table_name: &str,
) -> Result<TableMeta, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let keyspace = support::resolve_keyspace(cluster, &cfg)?;
  let kv = cluster.scoped(keyspace);
  let (begin, end) = table_range(SYS_META_OBJ).to_kv_bounds();
  let range = SpiKeyRange::forward(begin, end, 1_024);
  let page = kv.scan(&range, None, None).await?;
  for pair in page {
    if let Ok((meta, ..)) = TableMeta::decode_with_ext_epoch(&pair.val)
      && meta.name.as_str() == table_name
    {
      return Ok(meta);
    }
  }
  Err(format!("missing persisted table meta for {table_name}").into())
}

async fn column_names<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  table_name: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let rows = run_sql(
    session,
    &format!(
      "SELECT a.attname FROM pg_attribute a \
       JOIN pg_class cl ON cl.oid = a.attrelid \
       WHERE cl.relname = '{table_name}' AND a.attnum > 0 \
       ORDER BY a.attnum"
    ),
  )
  .await?;
  Ok(rows.iter().filter_map(|row| cell_text(row, 0)).collect())
}

#[test]
fn r17p11_stable_defaults_skip_backfill_and_volatile_uses_bound_identity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (metric, _engine, mut session) = new_probe_session_on(&cluster).await?;
    run_sql(&mut session, "CREATE TABLE a (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO a VALUES (1), (2)").await?;

    // Stable time builtins and constants perform zero DDL row scans.
    let scans_before = metric.base_scan_cnt.get();
    run_sql(
      &mut session,
      "ALTER TABLE a ADD COLUMN t timestamp DEFAULT now()",
    )
    .await?;
    assert_eq!(metric.base_scan_cnt.get(), scans_before);

    let scans_stmt = metric.base_scan_cnt.get();
    run_sql(
      &mut session,
      "ALTER TABLE a ADD COLUMN st timestamp DEFAULT statement_timestamp()",
    )
    .await?;
    assert_eq!(metric.base_scan_cnt.get(), scans_stmt);

    let scans_const = metric.base_scan_cnt.get();
    run_sql(&mut session, "ALTER TABLE a ADD COLUMN c int DEFAULT 1").await?;
    assert_eq!(metric.base_scan_cnt.get(), scans_const);

    let ts_rows = run_sql(&mut session, "SELECT id, t FROM a ORDER BY id").await?;
    assert_eq!(ts_rows.len(), 2);
    let t1 = cell_text(&ts_rows[0], 1).ok_or("missing t1")?;
    let t2 = cell_text(&ts_rows[1], 1).ok_or("missing t2")?;
    assert_eq!(t1, t2);

    // Value persists identically across restart.
    let (restarted_metric, _e2, mut restarted) = new_probe_session_on(&cluster).await?;
    let restarted_rows = run_sql(&mut restarted, "SELECT id, t FROM a ORDER BY id").await?;
    assert_eq!(
      cell_text(&restarted_rows[0], 1).as_deref(),
      Some(t1.as_str())
    );
    assert_eq!(
      cell_text(&restarted_rows[1], 1).as_deref(),
      Some(t1.as_str())
    );

    // Schema-qualified same-name volatile function still runs backfill.
    run_sql(&mut restarted, "CREATE SCHEMA alt_s").await?;
    run_sql(
      &mut restarted,
      "CREATE FUNCTION alt_s.now() RETURNS int LANGUAGE sql VOLATILE AS $$ SELECT 99 $$",
    )
    .await?;
    let scans_alt = restarted_metric.base_scan_cnt.get();
    run_sql(
      &mut restarted,
      "ALTER TABLE a ADD COLUMN vn int DEFAULT alt_s.now()",
    )
    .await?;
    assert!(restarted_metric.base_scan_cnt.get() > scans_alt);

    // Overloaded routines resolve strictly by bound argument types.
    run_sql(
      &mut restarted,
      "CREATE FUNCTION ov_fn(x int) RETURNS int LANGUAGE sql STABLE AS $$ SELECT $1 + 1 $$",
    )
    .await?;
    run_sql(
      &mut restarted,
      "CREATE FUNCTION ov_fn(x text) RETURNS int LANGUAGE sql VOLATILE AS $$ SELECT 7 $$",
    )
    .await?;
    let scans_ov_stable = restarted_metric.base_scan_cnt.get();
    run_sql(
      &mut restarted,
      "ALTER TABLE a ADD COLUMN ov_s int DEFAULT ov_fn(10)",
    )
    .await?;
    assert_eq!(restarted_metric.base_scan_cnt.get(), scans_ov_stable);

    let scans_ov_vol = restarted_metric.base_scan_cnt.get();
    run_sql(
      &mut restarted,
      "ALTER TABLE a ADD COLUMN ov_v int DEFAULT ov_fn('x'::text)",
    )
    .await?;
    assert!(restarted_metric.base_scan_cnt.get() > scans_ov_vol);

    // Nested volatile function inside COALESCE still backfills.
    let scans_nested = restarted_metric.base_scan_cnt.get();
    run_sql(
      &mut restarted,
      "ALTER TABLE a ADD COLUMN nest_v int DEFAULT COALESCE(1, alt_s.now())",
    )
    .await?;
    assert!(restarted_metric.base_scan_cnt.get() > scans_nested);

    // Unresolved function fails before any catalog write.
    let cols_before = column_names(&mut restarted, "a").await?;
    let err = exec_sql(
      &mut restarted,
      "ALTER TABLE a ADD COLUMN bad_fn int DEFAULT no_such_fn_r17p11()",
    )
    .await
    .err()
    .ok_or("expected missing function error")?;
    assert_eq!(err.sqlstate, "42883");
    assert_eq!(column_names(&mut restarted, "a").await?, cols_before);
    Ok(())
  })
}

#[test]
fn r17p3_add_column_enforces_unique_pk_check_fk_and_rejects_unsupported() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, _engine, mut session) = new_session().await?;

    // UNIQUE on empty table rejects duplicate inserts with 23505.
    run_sql(&mut session, "CREATE TABLE u (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "ALTER TABLE u ADD COLUMN k int UNIQUE").await?;
    run_sql(&mut session, "INSERT INTO u VALUES (1, 7)").await?;
    let dup = exec_sql(&mut session, "INSERT INTO u VALUES (2, 7)")
      .await
      .err()
      .ok_or("expected 23505 on inline UNIQUE")?;
    assert_eq!(dup.sqlstate, "23505");

    // Duplicate constant default with UNIQUE on a 2-row table rejects cleanly
    // and leaves neither column nor index after restart.
    run_sql(&mut session, "CREATE TABLE u2 (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO u2 VALUES (1), (2)").await?;
    let dup_def = exec_sql(
      &mut session,
      "ALTER TABLE u2 ADD COLUMN c int DEFAULT 3 UNIQUE",
    )
    .await
    .err()
    .ok_or("expected 23505 on duplicate DEFAULT UNIQUE")?;
    assert_eq!(dup_def.sqlstate, "23505");
    let (_e2, mut restarted) = new_session_on(&cluster).await?;
    assert_eq!(column_names(&mut restarted, "u2").await?, vec!["id"]);
    let u2_meta = load_persisted_table_meta(&cluster, "u2").await?;
    assert!(u2_meta.index_li.is_empty());

    // PRIMARY KEY on keyless table rejects duplicates (23505) and NULL (23502).
    run_sql(&mut restarted, "CREATE TABLE p (id int)").await?;
    run_sql(&mut restarted, "ALTER TABLE p ADD COLUMN k int PRIMARY KEY").await?;
    run_sql(&mut restarted, "INSERT INTO p VALUES (1, 7)").await?;
    let pk_dup = exec_sql(&mut restarted, "INSERT INTO p VALUES (2, 7)")
      .await
      .err()
      .ok_or("expected 23505 on inline PRIMARY KEY")?;
    assert_eq!(pk_dup.sqlstate, "23505");
    let pk_null = exec_sql(&mut restarted, "INSERT INTO p (id) VALUES (3)")
      .await
      .err()
      .ok_or("expected 23502 on inline PRIMARY KEY NULL")?;
    assert_eq!(pk_null.sqlstate, "23502");

    // CHECK enforces on existing rows and future writes with 23514.
    run_sql(
      &mut restarted,
      "ALTER TABLE p ADD COLUMN chk int CHECK (chk > 0)",
    )
    .await?;
    let chk_err = exec_sql(&mut restarted, "INSERT INTO p VALUES (4, 8, -2)")
      .await
      .err()
      .ok_or("expected 23514 on inline CHECK")?;
    assert_eq!(chk_err.sqlstate, "23514");
    run_sql(&mut restarted, "INSERT INTO p VALUES (4, 8, 5)").await?;
    let chk_def_err = exec_sql(
      &mut restarted,
      "ALTER TABLE u2 ADD COLUMN bad_chk int DEFAULT -1 CHECK (bad_chk > 0)",
    )
    .await
    .err()
    .ok_or("expected 23514 on existing row CHECK")?;
    assert_eq!(chk_def_err.sqlstate, "23514");
    assert_eq!(column_names(&mut restarted, "u2").await?, vec!["id"]);

    // REFERENCES enforces parent existence with 23503.
    run_sql(&mut restarted, "CREATE TABLE parent (id int PRIMARY KEY)").await?;
    run_sql(&mut restarted, "CREATE TABLE child (id int PRIMARY KEY)").await?;
    run_sql(
      &mut restarted,
      "ALTER TABLE child ADD COLUMN parent_id int REFERENCES parent(id)",
    )
    .await?;
    let fk_err = exec_sql(&mut restarted, "INSERT INTO child VALUES (1, 99)")
      .await
      .err()
      .ok_or("expected 23503 on inline REFERENCES")?;
    assert_eq!(fk_err.sqlstate, "23503");
    run_sql(&mut restarted, "INSERT INTO parent VALUES (10)").await?;
    run_sql(&mut restarted, "INSERT INTO child VALUES (1, 10)").await?;
    let child_meta = load_persisted_table_meta(&cluster, "child").await?;
    assert!(
      child_meta
        .constraint_li
        .iter()
        .any(|c| c.kind == ConstraintKind::ForeignKey)
    );

    // Unsupported inline constraints fail with 0A000 before any catalog write.
    let unsup_id = exec_sql(
      &mut restarted,
      "ALTER TABLE u2 ADD COLUMN gid int GENERATED ALWAYS AS IDENTITY",
    )
    .await
    .err()
    .ok_or("expected 0A000 for inline IDENTITY")?;
    assert_eq!(unsup_id.sqlstate, "0A000");
    let unsup_col = exec_sql(
      &mut restarted,
      "ALTER TABLE u2 ADD COLUMN ct text COLLATE \"C\"",
    )
    .await
    .err()
    .ok_or("expected 0A000 for inline COLLATE")?;
    assert_eq!(unsup_col.sqlstate, "0A000");
    let unsup_match = exec_sql(
      &mut restarted,
      "ALTER TABLE u2 ADD COLUMN mp int REFERENCES parent(id) MATCH PARTIAL",
    )
    .await
    .err()
    .ok_or("expected 0A000 for inline MATCH PARTIAL")?;
    assert_eq!(unsup_match.sqlstate, "0A000");
    assert_eq!(column_names(&mut restarted, "u2").await?, vec!["id"]);
    Ok(())
  })
}

#[test]
fn r17p5_heterogeneous_retry_conflicts_and_succeeds_after_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, _engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE a (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO a VALUES (1), (2)").await?;
    run_sql(&mut session, "CREATE SEQUENCE s START 32767").await?;

    let err = exec_sql(
      &mut session,
      "ALTER TABLE a ADD COLUMN v smallint DEFAULT nextval('s')",
    )
    .await
    .err()
    .ok_or("expected 22003 overflow")?;
    assert_eq!(err.sqlstate, "22003");

    // Heterogeneous type / default / nullability requests must conflict
    // instead of publishing the old int2 slot.
    for sql in [
      "ALTER TABLE a ADD COLUMN v text DEFAULT 'good'",
      "ALTER TABLE a ADD COLUMN v int DEFAULT 101",
      "ALTER TABLE a ADD COLUMN v smallint NOT NULL DEFAULT nextval('s')",
    ] {
      let conflict = exec_sql(&mut session, sql)
        .await
        .err()
        .ok_or_else(|| format!("expected conflict for {sql}"))?;
      assert_eq!(conflict.sqlstate, "55006", "sql={sql}");
    }
    assert_eq!(column_names(&mut session, "a").await?, vec!["id"]);

    // Explicitly abort the unfinished job through DdlExecutor.
    let cfg = AnyDbConfig::default();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let kv = cluster.scoped(keyspace);
    let executor = DdlExecutor::new(kv, DEFAULT_DDL_SHARD_CNT, 1)?;
    let meta = load_persisted_table_meta(&cluster, "a").await?;
    let active = executor
      .active_add_column_job(&meta, TimeoutBudget::empty())
      .await?
      .ok_or("expected active unfinished add-column job")?;
    let abort = AbortSource::new();
    let call = DdlCall {
      budget: TimeoutBudget::empty(),
      abort: &abort.token(),
    };
    let _ = executor
      .abort_add_column_job(&meta, active.job_id, call)
      .await?;

    // Fresh session after abort sees no unfinished job and publishes text cleanly.
    let (_e2, mut restarted) = new_session_on(&cluster).await?;
    run_sql(
      &mut restarted,
      "ALTER TABLE a ADD COLUMN v text DEFAULT 'good'",
    )
    .await?;
    let rows = run_sql(
      &mut restarted,
      "SELECT id, v, pg_typeof(v) FROM a ORDER BY id",
    )
    .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("good"));
    assert_eq!(cell_text(&rows[1], 1).as_deref(), Some("good"));
    assert_eq!(cell_text(&rows[0], 2).as_deref(), Some("text"));
    Ok(())
  })
}

#[test]
fn r17p8_multi_action_alter_is_atomic_on_failure_and_success() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, _engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE x (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO x VALUES (1)").await?;

    // Action 2 evaluation error (1/0 -> 22012) leaves zero trace of action 1.
    let div0 = exec_sql(
      &mut session,
      "ALTER TABLE x ADD COLUMN c int DEFAULT 4, ADD COLUMN bad int DEFAULT 1/0",
    )
    .await
    .err()
    .ok_or("expected 22012 on second action")?;
    assert_eq!(div0.sqlstate, "22012");
    assert_eq!(column_names(&mut session, "x").await?, vec!["id"]);

    let (_e2, mut restarted) = new_session_on(&cluster).await?;
    assert_eq!(column_names(&mut restarted, "x").await?, vec!["id"]);
    run_sql(
      &mut restarted,
      "ALTER TABLE x ADD COLUMN c text DEFAULT 't'",
    )
    .await?;
    let rows = run_sql(
      &mut restarted,
      "SELECT id, c, pg_typeof(c) FROM x ORDER BY id",
    )
    .await?;
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("t"));
    assert_eq!(cell_text(&rows[0], 2).as_deref(), Some("text"));

    // Action 2 backfill overflow (22003) aborts action 1 and action 2 together.
    run_sql(&mut restarted, "CREATE TABLE x2 (id int PRIMARY KEY)").await?;
    run_sql(&mut restarted, "INSERT INTO x2 VALUES (1), (2)").await?;
    run_sql(&mut restarted, "CREATE SEQUENCE s_ov START 32767").await?;
    let ov = exec_sql(
      &mut restarted,
      "ALTER TABLE x2 ADD COLUMN c int DEFAULT 4, ADD COLUMN bad smallint DEFAULT nextval('s_ov')",
    )
    .await
    .err()
    .ok_or("expected 22003 on second action backfill")?;
    assert_eq!(ov.sqlstate, "22003");
    assert_eq!(column_names(&mut restarted, "x2").await?, vec!["id"]);

    let (_e3, mut restarted2) = new_session_on(&cluster).await?;
    assert_eq!(column_names(&mut restarted2, "x2").await?, vec!["id"]);
    run_sql(
      &mut restarted2,
      "ALTER TABLE x2 ADD COLUMN c text DEFAULT 'ok'",
    )
    .await?;
    let x2_rows = run_sql(&mut restarted2, "SELECT id, c FROM x2 ORDER BY id").await?;
    assert_eq!(cell_text(&x2_rows[0], 1).as_deref(), Some("ok"));
    assert_eq!(cell_text(&x2_rows[1], 1).as_deref(), Some("ok"));

    // Success control: both columns become visible together in one version bump.
    run_sql(&mut restarted2, "CREATE TABLE x3 (id int PRIMARY KEY)").await?;
    let ver_before = load_persisted_table_meta(&cluster, "x3")
      .await?
      .table_version;
    run_sql(
      &mut restarted2,
      "ALTER TABLE x3 ADD COLUMN c1 int DEFAULT 10, ADD COLUMN c2 int DEFAULT 20",
    )
    .await?;
    let ver_after = load_persisted_table_meta(&cluster, "x3")
      .await?
      .table_version;
    assert_eq!(ver_after, ver_before + 1);
    assert_eq!(
      column_names(&mut restarted2, "x3").await?,
      vec!["id", "c1", "c2"]
    );
    Ok(())
  })
}
