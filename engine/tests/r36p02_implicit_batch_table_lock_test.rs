//! Regression coverage for table locks in implicit pipelines and simple batches.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, hlc_to_tso_u64};
use anydb_catalog::{
  Catalog, SYS_ADVISORY_LOCK, TableLockHolderId, TableLockScope, parse_table_lock_holder_key,
  table_boundary, table_prefix_with,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, SqlSessionSpi};
use anydb_spi_kv::{KvStore, KvTxn};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ok<T>(res: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  res.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn run(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  ok(
    session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await,
  )
  .map(|_| ())
}

async fn lock_rows(
  catalog: &Catalog<ScopedMemKvStore>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn error::Error>> {
  let begin = table_prefix_with(SYS_ADVISORY_LOCK, 0);
  let end = table_boundary(SYS_ADVISORY_LOCK + 1);
  let txn = catalog.backend().begin(None).await?;
  let ts = hlc_to_tso_u64(txn.start_ts())?;
  let _ = txn.rollback().await;
  let (rows, _) = catalog
    .scan_page_at(begin, end, ts, 64, TimeoutBudget::empty())
    .await?;
  Ok(rows)
}

async fn holder_rows(
  catalog: &Catalog<ScopedMemKvStore>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn error::Error>> {
  Ok(
    lock_rows(catalog)
      .await?
      .into_iter()
      .filter(|(key, _)| parse_table_lock_holder_key(key).is_some())
      .collect(),
  )
}

async fn other_can_lock(
  other: &mut EmbedSqlSession<ScopedMemKvStore>,
) -> Result<bool, Box<dyn error::Error>> {
  run(other, "BEGIN").await?;
  let abort = AbortSource::new();
  let token = abort.token();
  let locked = other
    .execute_simple(
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      TimeoutBudget::empty(),
      &token,
    )
    .await
    .is_ok();
  run(other, "ROLLBACK").await?;
  Ok(locked)
}

async fn extended_insert(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  stmt: &str,
  portal: &str,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  ok(
    session
      .parse(stmt, sql, &[], TimeoutBudget::empty(), &token)
      .await,
  )?;
  ok(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await,
  )?;
  ok(
    session
      .execute_portal(portal, 0, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

#[test]
fn r36p02_extended_pipeline_releases_and_guards_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let client = cluster.scoped(keyspace.clone());
    let probe = client.clone();
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      client, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed(
        "r36p02_org",
        "r36p02_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let catalog = Catalog::new(probe)?;
    run(&mut session, "CREATE TABLE t (id int4 PRIMARY KEY)").await?;

    // Extended-query pipeline holds its lock until Sync commits the implicit txn.
    let abort = AbortSource::new();
    ok(
      session
        .begin_simple_batch(TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    extended_insert(&mut session, "ins1", "p1", "INSERT INTO t VALUES (1)").await?;
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other).await?);
    ok(session.sync(true).await)?;
    assert!(
      lock_rows(&catalog).await?.is_empty(),
      "Sync must release all durable table-lock rows"
    );
    assert!(
      other_can_lock(&mut other).await?,
      "the next session must take the exclusive lock immediately"
    );

    // Removing the durable holder before Sync must make the commit assertion fail.
    ok(
      session
        .begin_simple_batch(TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    extended_insert(&mut session, "ins2", "p2", "INSERT INTO t VALUES (2)").await?;
    for (key, _) in holder_rows(&catalog).await? {
      let (org_id, db_id, table_id, owner_id, holder_id, mode, _) =
        parse_table_lock_holder_key(&key).ok_or("holder key")?;
      let _ = catalog
        .release_table_lock(
          TableLockScope {
            org_id,
            db_id,
            table_id,
          },
          TableLockHolderId {
            holder_id,
            owner_id,
          },
          mode,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    assert!(
      session.sync(true).await.is_err(),
      "the commit must abort when its holder row disappeared"
    );
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other).await?);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r36p02_simple_batch_releases_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let client = cluster.scoped(keyspace.clone());
    let probe = client.clone();
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      client, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed(
        "r36p02_s_org",
        "r36p02_s_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let catalog = Catalog::new(probe)?;
    run(&mut session, "CREATE TABLE t (id int4 PRIMARY KEY)").await?;

    let abort = AbortSource::new();
    ok(
      session
        .begin_simple_batch(TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    run(&mut session, "INSERT INTO t VALUES (10)").await?;
    run(&mut session, "INSERT INTO t VALUES (11)").await?;
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other).await?);
    ok(session.end_simple_batch(true).await)?;
    assert!(
      lock_rows(&catalog).await?.is_empty(),
      "ending a simple batch must release durable table-lock rows"
    );
    assert!(other_can_lock(&mut other).await?);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
