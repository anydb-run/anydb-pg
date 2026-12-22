//! Integration tests for `CREATE TRIGGER ... EXECUTE FUNCTION anydb.invoke('/path')`
//! verifying transactional outbox staging on commit and zero leaks on rollback / savepoint abort.

use std::{error, future::Future, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use anydb_store::{SqlTxn, SqlTxnCfg};
use anydb_sys_table::{decode_stored, prefix_upper, tenant_main_prefix};
use anydb_tenant::{OUTBOX_TABLE, OutboxEntry};
use anydb_tenant_spi::TenantId;
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;

use crate::{simple, stack, support};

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

async fn open_session_with_kv(
  tag: &str,
) -> Result<
  (
    EmbedSqlSession<ScopedMemKvStore>,
    ScopedMemKvStore,
    TenantId,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let kv = engine.kv_backend();
  let (org, db, role) = engine
    .seed(
      &format!("t_{tag}"),
      &format!("db_{tag}"),
      &format!("u_{tag}"),
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = auth_lookup(org, db, role).identity.clone();
  let origin = TenantId::new(auth.org_id.get()).expect("org tenant id");
  Ok((EmbedSqlSession::new(engine, auth), kv, origin))
}

async fn scan_outbox(
  kv: &ScopedMemKvStore,
  origin: TenantId,
) -> Result<Vec<(Vec<u8>, OutboxEntry)>, Box<dyn error::Error>> {
  let start = tenant_main_prefix(origin, OUTBOX_TABLE);
  let end = prefix_upper(&start).expect("outbox prefix bound");
  let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
  let row_li = txn.scan(&start, &end, 64).await?;
  txn.rollback().await?;
  let mut out = Vec::with_capacity(row_li.len());
  for (key, val) in row_li {
    let stored = decode_stored(&val)?;
    let entry: OutboxEntry = icode::decode(&stored.payload)?;
    out.push((key, entry));
  }
  Ok(out)
}

#[test]
fn anydb_invoke_commit_triggers_and_rollback_zero_leak() -> TestResult {
  run_on_stack(|| async {
    let (mut sess, kv, origin) = open_session_with_kv("invoke_txn").await?;
    exec(
      &mut sess,
      "CREATE TABLE cert_item (id INT PRIMARY KEY, domain TEXT)",
    )
    .await?;

    // Validation guards: BEFORE timing and invalid paths are rejected.
    assert!(
      try_exec(
        &mut sess,
        "CREATE TRIGGER t_bad_timing BEFORE INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/cert/dispatch')",
      )
      .await
      .is_err()
    );
    assert!(
      try_exec(
        &mut sess,
        "CREATE TRIGGER t_bad_path AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('no_slash')",
      )
      .await
      .is_err()
    );

    exec(
      &mut sess,
      "CREATE TRIGGER t_cert_dispatch AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/cert/dispatch')",
    )
    .await?;

    // Autocommit insert stages one durable outbox entry.
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (1, 'auto.example.com')",
    )
    .await?;
    assert_eq!(scan_outbox(&kv, origin).await?.len(), 1);

    // Rolled-back transaction leaks zero outbox rows.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (2, 'abort.example.com')",
    )
    .await?;
    exec(&mut sess, "ROLLBACK").await?;
    assert_eq!(scan_outbox(&kv, origin).await?.len(), 1);

    // Explicit BEGIN/COMMIT stages one additional outbox row.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (3, 'commit.example.com')",
    )
    .await?;
    exec(&mut sess, "COMMIT").await?;
    assert_eq!(scan_outbox(&kv, origin).await?.len(), 2);

    // Savepoint rollback discards only the rolled-back insert's outbox row.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (4, 'keep.example.com')",
    )
    .await?;
    exec(&mut sess, "SAVEPOINT sp1").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (5, 'undo.example.com')",
    )
    .await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1").await?;
    exec(&mut sess, "COMMIT").await?;

    let entries = scan_outbox(&kv, origin).await?;
    assert_eq!(entries.len(), 3, "entries={entries:?}");
    let outbox_start = tenant_main_prefix(origin, OUTBOX_TABLE);
    for (key, entry) in &entries {
      assert!(key.starts_with(&outbox_start));
      assert_eq!(entry.target_module, "ops/cert/dispatch");
      assert_eq!(entry.event_kind, "insert");
      assert_eq!(entry.source_path, "pg/public/cert_item");
      assert_eq!(entry.hop_depth, 0);
      assert_eq!(entry.max_retry, anydb_trigger::DEFAULT_INVOKE_MAX_RETRY);
    }
    Ok(())
  })
}
