//! Regression tests for `R3L9_06`: comment-prefixed & escaped inline constraint
//! names in `ALTER TABLE ... ADD COLUMN`, corrupt `SYS_META_EXT` CFunc index error
//! propagation, and `DROP EXTENSION` fault preservation without split-brain.

use std::{error, rc::Rc};

use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{CatalogNameKind, DatabaseMeta, meta_name_key};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup,
  engine::PgRoleRecord,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_tenant::TenantMeta;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeFault, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type Row = Vec<Option<Vec<u8>>>;
type TestResult = Result<(), Box<dyn error::Error>>;

fn diag_str(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Row>, Box<PgDiag>> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell(rows: &[Row], row: usize, col: usize) -> String {
  rows[row][col].as_deref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

async fn setup_probe(
  db_name: &str,
) -> Result<
  (
    ProbeStore,
    Rc<ProbeMetric>,
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    Rc<EngineCtx<ProbeStore>>,
    (TenantMeta, DatabaseMeta, PgRoleRecord),
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (probe, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(probe.clone(), keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let handle = instance.engine_handle();
  let (org, db, role) = handle
    .seed("r3l9_org", db_name, "alice", TimeoutCeiling::default())
    .await?;
  let sess = EmbedSqlSession::new(
    Rc::clone(&handle),
    auth_lookup(org.clone(), db.clone(), role.clone()).identity,
  );
  Ok((probe, metric, instance, handle, (org, db, role), sess))
}

#[test]
fn r3l9_06_alter_table_add_column_parses_comment_and_escaped_constraint_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, _engine, _ids, mut sess) = setup_probe("r3l9_alter_db").await?;

    exec(&mut sess, "CREATE TABLE r3l9_t (id int PRIMARY KEY);")
      .await
      .map_err(diag_str)?;
    exec(
      &mut sess,
      r#"ALTER TABLE r3l9_t ADD COLUMN x int /* c */ CONSTRAINT "a""b" UNIQUE;"#,
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut sess,
      r#"ALTER TABLE r3l9_t ADD COLUMN y int CONSTRAINT /* mid */ "c""d" CHECK (y > 0);"#,
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut sess,
      "ALTER TABLE r3l9_t ADD COLUMN z int CONSTRAINT my_plain_chk CHECK (z > 0);",
    )
    .await
    .map_err(diag_str)?;

    let uniq = exec(
      &mut sess,
      "SELECT conname FROM pg_constraint WHERE conrelid = 'r3l9_t'::regclass AND contype = 'u';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(uniq.len(), 1);
    assert_eq!(cell(&uniq, 0, 0), "a\"b");

    let chks = exec(
      &mut sess,
      "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid = 'r3l9_t'::regclass AND contype = 'c';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(chks.len(), 1);
    assert_eq!(cell(&chks, 0, 0), "c\"d,my_plain_chk");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l9_06_corrupt_c_func_name_index_fails_explicitly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, engine, (org, db, _role), mut sess) =
      setup_probe("r3l9_cfunc_db").await?;

    let name_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      1,
      CatalogNameKind::CFunc,
      "bad_cfunc",
    );
    engine
      .probe()
      .kv
      .put_raw(&name_key, &[0x01, 0x02, 0x03], TimeoutBudget::empty())
      .await?;

    let err = exec(
      &mut sess,
      "CREATE FUNCTION bad_cfunc() RETURNS int AS '/tmp/nonexistent_r3l9.so', 'sym' LANGUAGE C;",
    )
    .await
    .expect_err("corrupt 3-byte CFunc name_key must fail explicitly instead of Ok(None)");
    assert!(!err.sqlstate.is_empty());

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l9_06_drop_extension_commit_failure_preserves_kv_and_registry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, metric, instance, engine, (org, db, role), mut sess) =
      setup_probe("r3l9_ext_drop_db").await?;

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_str)?;

    metric
      .fault_q
      .borrow_mut()
      .push_back(ProbeFault::CommitErr(KvErr::Internal(Box::from(
        "simulated drop extension commit failure",
      ))));

    let err = exec(&mut sess, "DROP EXTENSION pg_trgm;")
      .await
      .expect_err("injected commit failure must abort DROP EXTENSION");
    assert!(!err.sqlstate.is_empty());

    let scope = engine.plugin_scope(OrgId::new(org.tenant_id), db.db_id);
    assert!(
      engine
        .probe()
        .plugin_reg
        .borrow()
        .is_installed_in(scope, "pg_trgm")
    );

    let mut fresh = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let rows = exec(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell(&rows, 0, 0), "pg_trgm");

    let sim = exec(&mut fresh, "SELECT similarity('abc', 'abd') > 0;")
      .await
      .map_err(diag_str)?;
    assert_eq!(cell(&sim, 0, 0), "t");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r3l9_06_volatile_index_expression_rejected_explicitly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, _engine, _ids, mut sess) = setup_probe("r3l9_idx_db").await?;

    exec(&mut sess, "CREATE TABLE r3l9_idx_t (id int PRIMARY KEY);")
      .await
      .map_err(diag_str)?;
    let err = exec(
      &mut sess,
      "CREATE INDEX r3l9_bad_idx ON r3l9_idx_t ((random()));",
    )
    .await
    .expect_err("volatile expression index must fail explicitly");
    assert_eq!(err.sqlstate, "0A000");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
