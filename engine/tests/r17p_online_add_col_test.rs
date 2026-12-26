//! End-to-end PG tests for r17p4 (fallible backfill), r17p1 (NOT NULL add
//! column validation), r17p6 (case-sensitive IF NOT EXISTS), and r17p2 (stored
//! generated column backfill).

use std::{error, rc::Rc};

use anydb_base::{ColId, OrgId, PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{FIRST_NORMAL_TXID, SYS_META_OBJ, TableMeta, handle_col, table_range};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvErr, KvStore};
use anydb_store::TableStore;
use anydb_tuple::RowKeyAad;
use hio::MockRuntime;
use hio_sync::AbortSource;
use ordkey::next_key;
use probe_store::{ProbeFault, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn new_session_on(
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
  Ok((metric, engine.clone(), EmbedSqlSession::new(engine, auth)))
}

async fn new_session() -> Result<
  (
    MockKvCluster,
    Rc<ProbeMetric>,
    Rc<EngineCtx<ProbeStore>>,
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cluster = MockKvCluster::new();
  let (metric, engine, session) = new_session_on(&cluster).await?;
  Ok((cluster, metric, engine, session))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<ProbeStore>,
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

async fn run_sql(
  session: &mut EmbedSqlSession<ProbeStore>,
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

async fn load_raw_col_presence(
  cluster: &MockKvCluster,
  table_name: &str,
  col_name: &str,
) -> Result<(Vec<bool>, Vec<u64>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let keyspace = support::resolve_keyspace(cluster, &cfg)?;
  let ks_id = keyspace.id();
  let kv = cluster.scoped(keyspace);
  let meta = load_persisted_table_meta(cluster, table_name).await?;
  let col_id = meta
    .column_li
    .iter()
    .find(|c| c.name.as_str() == col_name)
    .map(|c| c.col_id)
    .ok_or("missing persisted WriteReorg column")?;
  let store = TableStore::new(meta.clone(), handle_col(&meta))?;
  let span = store.row_range().to_kv_bounds();
  let mut cursor = span.0;
  let end = span.1;
  let mut has_li = Vec::new();
  let mut xmin_li = Vec::new();
  loop {
    let range = SpiKeyRange::forward(cursor.clone(), end.clone(), 1_024);
    let page = kv.scan(&range, None, None).await?;
    if page.is_empty() {
      break;
    }
    let short = page.len() < 1_024;
    for pair in &page {
      let aad = RowKeyAad::new(ks_id, &pair.key);
      let prepared = store.prepare_row(&pair.val, aad)?;
      has_li.push(prepared.has_col(col_id)?);
      xmin_li.push(prepared.xmin());
    }
    if short {
      break;
    }
    let Some(last) = page.last() else {
      break;
    };
    cursor = next_key(&last.key);
    if !end.is_empty() && cursor >= end {
      break;
    }
  }
  Ok((has_li, xmin_li))
}

#[test]
fn r17p4_overflow_never_persists_null_and_retry_rejects() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, metric, _engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE a (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO a VALUES (1), (2)").await?;
    run_sql(&mut session, "CREATE SEQUENCE s START 32767").await?;

    let err = exec_sql(
      &mut session,
      "ALTER TABLE a ADD COLUMN v smallint DEFAULT nextval('s')",
    )
    .await
    .err()
    .ok_or("expected smallint overflow")?;
    assert_eq!(err.sqlstate, "22003");

    // Table still exposes only `id`.
    let rows = run_sql(&mut session, "SELECT * FROM a ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].len(), 1);
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("1"));
    assert_eq!(cell_text(&rows[1], 0).as_deref(), Some("2"));

    // Raw WriteReorg frames must not contain the failed column.
    let (has_li, _) = load_raw_col_presence(&cluster, "a", "v").await?;
    assert_eq!(has_li, vec![false, false]);

    // Retrying the same statement must still fail with 22003 and keep the
    // column absent from every raw row frame.
    let retry_err = exec_sql(
      &mut session,
      "ALTER TABLE a ADD COLUMN v smallint DEFAULT nextval('s')",
    )
    .await
    .err()
    .ok_or("expected retry smallint overflow")?;
    assert_eq!(retry_err.sqlstate, "22003");
    let (has_li_retry, _) = load_raw_col_presence(&cluster, "a", "v").await?;
    assert_eq!(has_li_retry, vec![false, false]);

    // Next-page first row overflow commits page 1 and leaves page 2 untouched.
    run_sql(&mut session, "CREATE TABLE mp (id int PRIMARY KEY)").await?;
    let vals: Vec<String> = (1..=1_025).map(|i| format!("({i})")).collect();
    run_sql(
      &mut session,
      &format!("INSERT INTO mp VALUES {}", vals.join(",")),
    )
    .await?;
    run_sql(&mut session, "CREATE SEQUENCE mp_s START 31744").await?;
    let mp_err = exec_sql(
      &mut session,
      "ALTER TABLE mp ADD COLUMN v smallint DEFAULT nextval('mp_s')",
    )
    .await
    .err()
    .ok_or("expected page-2 first row overflow")?;
    assert_eq!(mp_err.sqlstate, "22003");
    let (mp_has, _) = load_raw_col_presence(&cluster, "mp", "v").await?;
    assert_eq!(mp_has.len(), 1_025);
    assert!(mp_has[..1_024].iter().all(|has| *has));
    assert!(!mp_has[1_024]);

    // In-range sequence succeeds across a write conflict and keeps xmin intact.
    run_sql(&mut session, "CREATE TABLE ok_t (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO ok_t VALUES (1), (2)").await?;
    run_sql(&mut session, "CREATE SEQUENCE ok_s START 10").await?;
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    run_sql(
      &mut session,
      "ALTER TABLE ok_t ADD COLUMN v smallint DEFAULT nextval('ok_s')",
    )
    .await?;
    let ok_rows = run_sql(&mut session, "SELECT id, v FROM ok_t ORDER BY id").await?;
    assert_eq!(cell_text(&ok_rows[0], 1).as_deref(), Some("10"));
    assert_eq!(cell_text(&ok_rows[1], 1).as_deref(), Some("11"));
    let (ok_has, ok_xmin) = load_raw_col_presence(&cluster, "ok_t", "v").await?;
    assert_eq!(ok_has, vec![true, true]);
    assert!(ok_xmin.iter().all(|x| *x >= FIRST_NORMAL_TXID));

    let _ = ColId::new(1);
    Ok(())
  })
}

#[test]
fn r17p1_not_null_add_column_validates_old_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, _metric, _engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE t (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO t VALUES (1)").await?;

    let err1 = exec_sql(&mut session, "ALTER TABLE t ADD COLUMN n int NOT NULL")
      .await
      .err()
      .ok_or("expected 23502 for ADD COLUMN NOT NULL")?;
    assert_eq!(err1.sqlstate, "23502");

    let err2 = exec_sql(
      &mut session,
      "ALTER TABLE t ADD COLUMN n int NOT NULL DEFAULT NULL",
    )
    .await
    .err()
    .ok_or("expected 23502 for ADD COLUMN NOT NULL DEFAULT NULL")?;
    assert_eq!(err2.sqlstate, "23502");

    // Restarting on the same cluster must see no new column `n`.
    let (metric, _restarted_engine, mut restarted) = new_session_on(&cluster).await?;
    let attrs = run_sql(
      &mut restarted,
      "SELECT a.attname FROM pg_attribute a \
       JOIN pg_class cl ON cl.oid = a.attrelid \
       WHERE cl.relname = 't' AND a.attnum > 0 \
       ORDER BY a.attnum",
    )
    .await?;
    assert_eq!(attrs.len(), 1);
    assert_eq!(cell_text(&attrs[0], 0).as_deref(), Some("id"));

    // Submitting with a non-null constant succeeds without rewriting rows.
    let scans_before = metric.base_scan_cnt.get();
    run_sql(
      &mut restarted,
      "ALTER TABLE t ADD COLUMN n int NOT NULL DEFAULT 4",
    )
    .await?;
    assert_eq!(metric.base_scan_cnt.get(), scans_before);
    let rows = run_sql(&mut restarted, "SELECT id, n FROM t ORDER BY id").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("1"));
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("4"));

    // Empty table accepts ADD COLUMN NOT NULL, then rejects inserting NULL.
    run_sql(&mut restarted, "CREATE TABLE empty_t (id int PRIMARY KEY)").await?;
    run_sql(
      &mut restarted,
      "ALTER TABLE empty_t ADD COLUMN n int NOT NULL",
    )
    .await?;
    let ins_err = exec_sql(&mut restarted, "INSERT INTO empty_t (id) VALUES (1)")
      .await
      .err()
      .ok_or("expected 23502 when inserting null into new NOT NULL column")?;
    assert_eq!(ins_err.sqlstate, "23502");
    run_sql(&mut restarted, "INSERT INTO empty_t (id, n) VALUES (1, 9)").await?;
    let empty_rows = run_sql(&mut restarted, "SELECT id, n FROM empty_t").await?;
    assert_eq!(cell_text(&empty_rows[0], 1).as_deref(), Some("9"));
    Ok(())
  })
}

#[test]
fn r17p6_if_not_exists_respects_quoted_identifier_case() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, _metric, _engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE o (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "ALTER TABLE o ADD COLUMN \"A\" int DEFAULT 1").await?;
    run_sql(
      &mut session,
      "ALTER TABLE o ADD COLUMN IF NOT EXISTS \"a\" int DEFAULT 2",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO o (id) VALUES (1)").await?;

    let rows = run_sql(&mut session, "SELECT \"A\", \"a\" FROM o").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("1"));
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("2"));

    let version_before = load_persisted_table_meta(&cluster, "o")
      .await?
      .table_version;

    // Duplicate IF NOT EXISTS (exact quoted and unquoted folded) leaves version unchanged.
    run_sql(
      &mut session,
      "ALTER TABLE o ADD COLUMN IF NOT EXISTS \"a\" int DEFAULT 9",
    )
    .await?;
    run_sql(
      &mut session,
      "ALTER TABLE o ADD COLUMN IF NOT EXISTS A int DEFAULT 9",
    )
    .await?;
    let version_after = load_persisted_table_meta(&cluster, "o")
      .await?
      .table_version;
    assert_eq!(version_before, version_after);

    // Unconditional duplicate name must fail.
    let dup_err = exec_sql(&mut session, "ALTER TABLE o ADD COLUMN \"a\" int DEFAULT 9")
      .await
      .err()
      .ok_or("expected duplicate column error")?;
    assert!(!dup_err.sqlstate.is_empty());

    // Restarted session still treats repeated IF NOT EXISTS as a no-op.
    let (_m2, _e2, mut restarted) = new_session_on(&cluster).await?;
    run_sql(
      &mut restarted,
      "ALTER TABLE o ADD COLUMN IF NOT EXISTS \"a\" int DEFAULT 5",
    )
    .await?;
    let rows2 = run_sql(&mut restarted, "SELECT \"A\", \"a\" FROM o").await?;
    assert_eq!(cell_text(&rows2[0], 0).as_deref(), Some("1"));
    assert_eq!(cell_text(&rows2[0], 1).as_deref(), Some("2"));
    Ok(())
  })
}

#[test]
fn r17p2_stored_generated_column_backfills_and_checks_unique_and_overflow() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, _metric, _engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE g (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO g VALUES (2)").await?;
    run_sql(
      &mut session,
      "ALTER TABLE g ADD COLUMN v int GENERATED ALWAYS AS (id + 1) STORED",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO g (id) VALUES (3)").await?;
    run_sql(&mut session, "CREATE INDEX g_v_idx ON g (v)").await?;

    // Full scan, PK lookup, and generated-column index lookup all agree.
    let scan_rows = run_sql(&mut session, "SELECT id, v FROM g ORDER BY id").await?;
    assert_eq!(cell_text(&scan_rows[0], 1).as_deref(), Some("3"));
    assert_eq!(cell_text(&scan_rows[1], 1).as_deref(), Some("4"));
    let pk_row = run_sql(&mut session, "SELECT v FROM g WHERE id = 2").await?;
    assert_eq!(cell_text(&pk_row[0], 0).as_deref(), Some("3"));
    let idx_row = run_sql(&mut session, "SELECT id, v FROM g WHERE v = 3").await?;
    assert_eq!(cell_text(&idx_row[0], 0).as_deref(), Some("2"));
    assert_eq!(cell_text(&idx_row[0], 1).as_deref(), Some("3"));

    // Restart preserves computed generated values.
    let (_m2, _e2, mut restarted) = new_session_on(&cluster).await?;
    let after_restart = run_sql(&mut restarted, "SELECT id, v FROM g ORDER BY id").await?;
    assert_eq!(cell_text(&after_restart[0], 1).as_deref(), Some("3"));
    assert_eq!(cell_text(&after_restart[1], 1).as_deref(), Some("4"));

    // Unique index over backfilled generated column rejects duplicate values.
    run_sql(&mut restarted, "CREATE TABLE z (id int PRIMARY KEY)").await?;
    run_sql(&mut restarted, "INSERT INTO z VALUES (1), (2)").await?;
    run_sql(
      &mut restarted,
      "ALTER TABLE z ADD COLUMN v int GENERATED ALWAYS AS (id * 2) STORED",
    )
    .await?;
    run_sql(&mut restarted, "CREATE UNIQUE INDEX z_v_uidx ON z (v)").await?;
    let z_rows = run_sql(&mut restarted, "SELECT id, v FROM z ORDER BY id").await?;
    assert_eq!(cell_text(&z_rows[0], 1).as_deref(), Some("2"));
    assert_eq!(cell_text(&z_rows[1], 1).as_deref(), Some("4"));

    // Expression overflow hides column; fixing data and retrying completes backfill.
    run_sql(&mut restarted, "CREATE TABLE ov (id int PRIMARY KEY)").await?;
    run_sql(&mut restarted, "INSERT INTO ov VALUES (1), (32767)").await?;
    let ov_err = exec_sql(
      &mut restarted,
      "ALTER TABLE ov ADD COLUMN v smallint GENERATED ALWAYS AS (id + 1) STORED",
    )
    .await
    .err()
    .ok_or("expected generated column overflow")?;
    assert_eq!(ov_err.sqlstate, "22003");
    let hidden = run_sql(&mut restarted, "SELECT * FROM ov ORDER BY id").await?;
    assert_eq!(hidden[0].len(), 1);

    run_sql(&mut restarted, "DELETE FROM ov WHERE id = 32767").await?;
    run_sql(&mut restarted, "INSERT INTO ov VALUES (2)").await?;
    run_sql(
      &mut restarted,
      "ALTER TABLE ov ADD COLUMN v smallint GENERATED ALWAYS AS (id + 1) STORED",
    )
    .await?;
    let fixed = run_sql(&mut restarted, "SELECT id, v FROM ov ORDER BY id").await?;
    assert_eq!(cell_text(&fixed[0], 1).as_deref(), Some("2"));
    assert_eq!(cell_text(&fixed[1], 1).as_deref(), Some("3"));
    Ok(())
  })
}

#[test]
fn aborted_add_column_keeps_tombstone_and_never_reuses_col_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(&mut session, "CREATE TABLE tomb_t (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO tomb_t VALUES (1), (2)").await?;

    // Generated backfill writes 5 for both rows, then UNIQUE constraint
    // materialization fails with 23505 and calls abort_add_column_job +
    // merge_version_after_abort.
    let err = exec_sql(
      &mut session,
      "ALTER TABLE tomb_t ADD COLUMN bad_c int GENERATED ALWAYS AS (5) STORED UNIQUE",
    )
    .await
    .err()
    .ok_or("expected UNIQUE violation during ADD COLUMN")?;
    assert_eq!(err.sqlstate, "23505");

    let aborted_col_id = {
      let meta = engine
        .dir_table_meta(org_id, db_id, "tomb_t")
        .ok_or("tomb_t missing from catalog dir")?;
      let tomb = meta
        .column_li
        .iter()
        .find(|col| col.dropped)
        .ok_or("dropped tombstone column missing after aborted ADD COLUMN")?;
      tomb.col_id
    };

    // A subsequent ADD COLUMN must allocate a fresh col_id rather than reusing
    // the aborted column's identifier, and must not expose stale backfilled 5s.
    run_sql(
      &mut session,
      "ALTER TABLE tomb_t ADD COLUMN good_c int DEFAULT 7",
    )
    .await?;
    let next_col_id = {
      let meta = engine
        .dir_table_meta(org_id, db_id, "tomb_t")
        .ok_or("tomb_t missing from catalog dir")?;
      meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name == "good_c")
        .ok_or("good_c missing after ADD COLUMN")?
        .col_id
    };
    assert!(
      next_col_id > aborted_col_id,
      "good_c col_id ({next_col_id:?}) must exceed aborted tombstone ({aborted_col_id:?})"
    );
    let rows = run_sql(&mut session, "SELECT id, good_c FROM tomb_t ORDER BY id").await?;
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("7"));
    assert_eq!(cell_text(&rows[1], 1).as_deref(), Some("7"));
    Ok(())
  })
}
