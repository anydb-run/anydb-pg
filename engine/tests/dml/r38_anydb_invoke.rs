//! Integration tests for `CREATE TRIGGER ... EXECUTE FUNCTION anydb.invoke('/path')`
//! verifying transactional outbox staging on commit and zero leaks on rollback / savepoint abort.

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_rel_sys::{OutboxEntry, OutboxEnvelope};
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, decode_spi_row};
use anydb_spi_type::{DatabaseId, Datum, RowRef, SchemaId, TenantId};

use std::{error, future::Future, rc::Rc};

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
    Rc<EngineCtx<ScopedMemKvStore>>,
    TenantId,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed(
      &format!("t_{tag}"),
      &format!("db_{tag}"),
      &format!("u_{tag}"),
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = auth_lookup(org, db, role).identity.clone();
  let origin = TenantId::new(auth.tenant_id.get()).expect("org tenant id");
  Ok((EmbedSqlSession::new(Rc::clone(&engine), auth), engine, origin))
}

async fn scan_outbox(
  engine: &EngineCtx<ScopedMemKvStore>,
  origin: TenantId,
) -> Result<Vec<(Vec<u8>, OutboxEntry, OutboxEnvelope)>, Box<dyn error::Error>> {
  let txn = engine
    .rel_catalog()
    .begin(origin, DatabaseId::new(0), SchemaId::new(0), OutboxEntry::TABLE)
    .await?;
  let range = RowRange::all_in_shard(ShardKey::from_u64(origin.get()), 64);
  let mut cursor = txn.scan(OutboxEntry::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  loop {
    let n = cursor.next_batch(&mut batch, 64).await?;
    if n == 0 {
      break;
    }
    for raw in batch.iter() {
      let pairs = decode_spi_row(raw.val)?;
      let col_ids: Vec<_> = pairs.iter().map(|(c, _)| *c).collect();
      let datums: Vec<Datum<'_>> = pairs.iter().map(|(_, d)| d.as_datum()).collect();
      let row_ref = RowRef::new(&col_ids, &datums);
      let entry = OutboxEntry::decode(&row_ref)?;
      let env: OutboxEnvelope = icode::decode(&entry.payload)?;
      out.push((raw.handle.to_vec(), entry, env));
    }
  }
  drop(cursor);
  Ok(out)
}

#[test]
fn anydb_invoke_commit_triggers_and_rollback_zero_leak() -> TestResult {
  run_on_stack(|| async {
    let (mut sess, engine, origin) = open_session_with_kv("invoke_txn").await?;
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
    assert_eq!(scan_outbox(&engine, origin).await?.len(), 1);

    // Rolled-back transaction leaks zero outbox rows.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (2, 'abort.example.com')",
    )
    .await?;
    exec(&mut sess, "ROLLBACK").await?;
    assert_eq!(scan_outbox(&engine, origin).await?.len(), 1);

    // Explicit BEGIN/COMMIT stages one additional outbox row.
    exec(&mut sess, "BEGIN").await?;
    exec(
      &mut sess,
      "INSERT INTO cert_item VALUES (3, 'commit.example.com')",
    )
    .await?;
    exec(&mut sess, "COMMIT").await?;
    assert_eq!(scan_outbox(&engine, origin).await?.len(), 2);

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

    let entries = scan_outbox(&engine, origin).await?;
    assert_eq!(entries.len(), 3, "entries={entries:?}");
    for (_key, entry, env) in &entries {
      assert_eq!(env.target_module, "ops/cert/dispatch");
      assert_eq!(env.event_kind, "insert");
      assert_eq!(env.source_path, "pg/public/cert_item");
      assert_eq!(entry.hop_depth, 0);
      assert_eq!(env.max_retry, anydb_trigger::DEFAULT_INVOKE_MAX_RETRY);
    }
    Ok(())
  })
}
