//! Stage 5 SQL compute seal: splitter pushdown, DAG statistics, composite
//! primary keys and trigger/savepoint cooperation through the executor bridge.

use std::{
  cell::RefCell,
  env, error, fs, process,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, OwnedDatum, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{DatabaseMeta, TableMeta};
use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, auth::try_auth_lookup, tier2::HioSpill,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plan::stats::decode_analyze_resp;
use anydb_spi_tenant::CapMask;
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{RoutineOutput, RoutineVm};
use anydb_tenant::TenantMeta;
use anydb_trigger::{
  Event, EventSet, Level, ReplRole, RowImage, StackGuard, Timing, TransitionCapture, TriggerMeta,
  TriggerRunner, TriggerSet,
};
use encoded::{EncodedRow, diag, run_row_li};
use hio::{MockRuntime, Runtime, fs as hio_fs};
use hio_sync::AbortSource;

use crate::{encoded, support};

#[path = "../stage5_seal_support/mod.rs"]
mod stage5_seal_support;

use stage5_seal_support::{SessionRoutineHost, SpillTriggerHost, routine_block};

#[path = "../stage5_suite/mod.rs"]
mod stage5_suite;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let lookup = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids");
  Ok(EmbedSqlSession::new(engine, lookup.identity))
}

/// One mock engine plus the session and identity that own it.
struct TestEngine {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  session: EmbedSqlSession<ScopedMemKvStore>,
  org: TenantMeta,
  database: DatabaseMeta,
  org_id: OrgId,
  db_id: DatabaseId,
}

impl TestEngine {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    Self::new_cfg(AnyDbConfig::default().work_mem).await
  }

  async fn new_cfg(work_mem: usize) -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig {
      work_mem,
      ..AnyDbConfig::default()
    };
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let lookup = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids");
    let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
    Ok(Self {
      engine,
      session,
      org,
      database,
      org_id,
      db_id,
    })
  }

  async fn new_plain() -> Result<Self, Box<dyn error::Error>> {
    Self::new().await
  }

  async fn new_copr() -> Result<Self, Box<dyn error::Error>> {
    Self::new().await
  }

  /// Opens a session for a fresh non-owner role so row security applies.
  async fn role_session(
    &mut self,
    name: &str,
  ) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
    let role = self
      .engine
      .create_role(CreateRoleSpec::login(
        self.org_id,
        self.db_id,
        name,
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;
    exec_ok(
      &mut self.session,
      &format!("GRANT USAGE ON SCHEMA public TO {name}"),
    )
    .await?;
    exec_ok(
      &mut self.session,
      &format!("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {name}"),
    )
    .await?;
    let lookup = try_auth_lookup(self.org.clone(), self.database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids");
    Ok(EmbedSqlSession::new(
      Rc::clone(&self.engine),
      lookup.identity,
    ))
  }

  fn table_meta(&self, name: &str) -> Result<TableMeta, Box<dyn error::Error>> {
    self
      .engine
      .probe()
      .dir
      .borrow()
      .table(self.org_id, self.db_id, name)
      .map(|entry| entry.meta.clone())
      .ok_or_else(|| format!("table {name} is missing").into())
  }
}

async fn exec_ok(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

fn text_li(row_li: &[EncodedRow]) -> Vec<String> {
  row_li
    .iter()
    .filter_map(|row| row.first().and_then(|cell| cell.as_deref()))
    .map(|raw| String::from_utf8_lossy(raw).into_owned())
    .collect()
}

#[test]
fn explain_scan_renders_plan_and_analyze_stat() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_copr().await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE metrics (id int8 PRIMARY KEY, name text, score int4)",
    )
    .await?;
    exec_ok(
      &mut te.session,
      "INSERT INTO metrics VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
    )
    .await?;
    let meta = te.table_meta("metrics")?;

    let scan_li = text_li(
      &run_row_li(
        &mut te.session,
        "EXPLAIN (SCAN) SELECT id, name, score FROM metrics WHERE score >= 20",
      )
      .await?,
    );
    assert!(
      scan_li
        .iter()
        .any(|line| line.contains("Seq Scan on metrics")),
      "planned explain must expose its scan: {scan_li:?}"
    );

    let analyze_li = text_li(
      &run_row_li(
        &mut te.session,
        "EXPLAIN (ANALYZE, SCAN) SELECT id, name, score FROM metrics \
         WHERE score >= 20 ORDER BY id",
      )
      .await?,
    );
    assert!(
      analyze_li
        .iter()
        .any(|line| line.contains("Seq Scan on metrics")),
      "analyzed scan must keep the scan plan: {analyze_li:?}"
    );
    assert!(
      analyze_li
        .iter()
        .any(|line| line.contains("ScanStats request_cnt=") && !line.contains("request_cnt=0")),
      "executed scan must publish real runtime counters: {analyze_li:?}"
    );

    // The same pushed DAG must return the seeded rows.
    assert_eq!(
      run_row_li(
        &mut te.session,
        "SELECT id, name, score FROM metrics WHERE score >= 20 ORDER BY id",
      )
      .await?,
      vec![
        vec![
          Some(b"2".to_vec()),
          Some(b"b".to_vec()),
          Some(b"20".to_vec())
        ],
        vec![
          Some(b"3".to_vec()),
          Some(b"c".to_vec()),
          Some(b"30".to_vec())
        ],
      ]
    );
    // A primary-key range consumes the splitter's pruned range bounds.
    assert_eq!(
      run_row_li(
        &mut te.session,
        "SELECT id FROM metrics WHERE id <= 2 ORDER BY id",
      )
      .await?,
      vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
    );

    exec_ok(&mut te.session, "ANALYZE metrics(score)").await?;
    exec_ok(&mut te.session, "ANALYZE metrics").await?;
    exec_ok(&mut te.session, "ANALYZE public.metrics").await?;
    exec_ok(
      &mut te.session,
      "ANALYZE \"public\".\"metrics\" (\"score\")",
    )
    .await?;
    exec_ok(&mut te.session, "ANALYZE").await?;
    assert!(
      run_row_li(&mut te.session, "ANALYZE \"public\".\"missing_table\"")
        .await
        .is_err(),
      "a quoted missing relation must still be rejected"
    );
    let mut txn = te.engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let key = stats_key(te.org_id, te.db_id, meta.phys_table_id, TABLE_STAT_COL);
    let Some(raw) = txn.get(&key).await? else {
      return Err("ANALYZE did not publish table statistics".into());
    };
    let stat = decode_analyze_resp(&raw).map_err(|err| err.to_string())?;
    assert_eq!(stat.row_cnt, 3);
    let _ = txn.rollback().await;
    assert!(
      run_row_li(&mut te.session, "ANALYZE metrics(missing_col)")
        .await
        .is_err(),
      "ANALYZE must reject an unknown column"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn composite_primary_key_crud_and_upsert() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE comp (a int4, b int4, v text, PRIMARY KEY (a, b))",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO comp VALUES (1, 1, 'x'), (1, 2, 'y'), (2, 1, 'z')",
    )
    .await?;
    exec_ok(
      &mut session,
      "UPDATE comp SET v = 'u' WHERE a = 1 AND b = 2",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT v FROM comp WHERE a = 1 AND b = 2").await?,
      vec![vec![Some(b"u".to_vec())]]
    );
    exec_ok(
      &mut session,
      "INSERT INTO comp VALUES (1, 2, 'w') ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT a, b, v FROM comp ORDER BY a, b").await?,
      vec![
        vec![
          Some(b"1".to_vec()),
          Some(b"1".to_vec()),
          Some(b"x".to_vec())
        ],
        vec![
          Some(b"1".to_vec()),
          Some(b"2".to_vec()),
          Some(b"w".to_vec())
        ],
        vec![
          Some(b"2".to_vec()),
          Some(b"1".to_vec()),
          Some(b"z".to_vec())
        ],
      ]
    );
    exec_ok(&mut session, "DELETE FROM comp WHERE a = 1 AND b = 1").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT count(*) FROM comp").await?,
      vec![vec![Some(b"2".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn row_trigger_and_routine_savepoint_share_one_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE items (id int8 PRIMARY KEY, tag text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE item_audit (id int8, tag text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION item_row_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.tag = 'tagged'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION item_stmt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO item_audit SELECT id, tag FROM new_rows; RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER item_before BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION item_row_trg()",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER item_after AFTER INSERT ON items REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION item_stmt_trg()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO items VALUES (1, 'raw')").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT id, tag FROM items ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"tagged".to_vec())]]
    );
    assert_eq!(
      run_row_li(&mut session, "SELECT id, tag FROM item_audit ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"tagged".to_vec())]]
    );

    // A routine savepoint rolls its inner block back without touching the
    // outer statement, and the same session keeps firing row triggers.
    exec_ok(&mut session, "CREATE TABLE pl_log (v int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION savepoint_demo() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO pl_log VALUES (10); \
         BEGIN \
           INSERT INTO pl_log VALUES (20); \
           RAISE EXCEPTION 'rollback inner'; \
         EXCEPTION WHEN OTHERS THEN \
           INSERT INTO pl_log VALUES (30); \
         END; \
         RETURN 1; \
       END $$",
    )
    .await?;
    let _ = run_row_li(&mut session, "SELECT savepoint_demo()").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT v FROM pl_log ORDER BY v").await?,
      vec![
        vec![Some(b"10".to_vec())],
        vec![Some(b"30".to_vec())],
      ]
    );
    exec_ok(&mut session, "INSERT INTO items VALUES (2, 'plain')").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT tag FROM items WHERE id = 2").await?,
      vec![vec![Some(b"tagged".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn secondary_index_ignores_primary_key_pushdown_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_plain().await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE sec_pk (id int8 PRIMARY KEY, sec int4, tag text)",
    )
    .await?;
    exec_ok(&mut te.session, "CREATE INDEX sec_pk_sec ON sec_pk (sec)").await?;
    exec_ok(
      &mut te.session,
      "INSERT INTO sec_pk VALUES \
       (99, 5, 'x'), (100, 5, 'a'), (101, 5, 'b'), (102, 5, 'c'), (103, 6, 'd')",
    )
    .await?;
    assert_eq!(
      text_li(
        &run_row_li(
          &mut te.session,
          "SELECT id FROM sec_pk WHERE id >= 100 AND sec = 5 ORDER BY id",
        )
        .await?
      ),
      vec!["100", "101", "102"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dag_scan_reapplies_row_security_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_copr().await?;
    for sql in [
      "CREATE TABLE rls_gate (id int8 PRIMARY KEY, owner text)",
      "INSERT INTO rls_gate VALUES (1, 'alice'), (2, 'bob'), (3, 'bob')",
      "ALTER TABLE rls_gate ENABLE ROW LEVEL SECURITY",
      "CREATE POLICY p_sel ON rls_gate FOR SELECT USING (owner = 'bob')",
    ] {
      exec_ok(&mut te.session, sql).await?;
    }
    let mut bob = te.role_session("bob").await?;
    assert_eq!(
      run_row_li(&mut bob, "SELECT id FROM rls_gate ORDER BY id").await?,
      vec![vec![Some(b"2".to_vec())], vec![Some(b"3".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r10p23_analyze_resolves_target_through_search_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_copr().await?;
    for sql in [
      "CREATE SCHEMA s1",
      "CREATE SCHEMA s2",
      "CREATE TABLE s1.t (id int8 PRIMARY KEY)",
      "CREATE TABLE s2.t (id int8 PRIMARY KEY)",
      "INSERT INTO s1.t VALUES (1)",
      "INSERT INTO s2.t VALUES (1), (2), (3)",
    ] {
      exec_ok(&mut te.session, sql).await?;
    }
    let (s1_meta, s2_meta) = {
      let dir = te.engine.probe().dir.borrow();
      let s1 = dir
        .schema(te.org_id, te.db_id, "s1")
        .ok_or("missing schema s1")?
        .schema_id;
      let s2 = dir
        .schema(te.org_id, te.db_id, "s2")
        .ok_or("missing schema s2")?
        .schema_id;
      (
        dir
          .table_in(te.org_id, te.db_id, s1, "t")
          .ok_or("missing table s1.t")?
          .meta
          .clone(),
        dir
          .table_in(te.org_id, te.db_id, s2, "t")
          .ok_or("missing table s2.t")?
          .meta
          .clone(),
      )
    };
    let s1_key = stats_key(te.org_id, te.db_id, s1_meta.phys_table_id, TABLE_STAT_COL);
    let s2_key = stats_key(te.org_id, te.db_id, s2_meta.phys_table_id, TABLE_STAT_COL);

    exec_ok(&mut te.session, "SET search_path = s2").await?;
    exec_ok(&mut te.session, "ANALYZE t").await?;
    let mut txn = te.engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let raw = txn
      .get(&s2_key)
      .await?
      .ok_or("ANALYZE did not publish s2.t statistics")?;
    let stat = decode_analyze_resp(&raw).map_err(|err| err.to_string())?;
    assert_eq!(stat.row_cnt, 3);
    assert!(
      txn.get(&s1_key).await?.is_none(),
      "ANALYZE must not analyze s1.t"
    );
    let _ = txn.rollback().await;

    exec_ok(&mut te.session, "SET search_path = s1").await?;
    exec_ok(&mut te.session, "VACUUM ANALYZE t").await?;
    let mut txn = te.engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let raw = txn
      .get(&s1_key)
      .await?
      .ok_or("VACUUM ANALYZE did not publish s1.t statistics")?;
    let stat = decode_analyze_resp(&raw).map_err(|err| err.to_string())?;
    assert_eq!(stat.row_cnt, 1);
    let raw = txn
      .get(&s2_key)
      .await?
      .ok_or("s2.t statistics disappeared")?;
    let stat = decode_analyze_resp(&raw).map_err(|err| err.to_string())?;
    assert_eq!(stat.row_cnt, 3);
    let _ = txn.rollback().await;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
