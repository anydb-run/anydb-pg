//! Integration tests for `r22p5`: zero-TSO autocommit `LIMIT` point select
//! and single-region multi-key `BatchPointGet` with lock fallback to real TSO.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::ProbeStore;

#[path = "support/probe_store.rs"]
mod probe_store;
mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_rows<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult<Vec<Vec<String>>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  let mut row_li = Vec::new();
  if let ExecOutput::RowSet(batch) = last {
    for row in batch.row_li {
      row_li.push(
        row
          .iter()
          .map(|cell| {
            cell
              .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
              .unwrap_or_else(|| "NULL".to_owned())
          })
          .collect(),
      );
    }
  }
  Ok(row_li)
}

#[test]
fn limit_point_select_and_batch_point_get_zero_tso() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let (backend, probe) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      backend,
      keyspace,
      cfg.as_inner(),
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let identity = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);

    for stmt in [
      "CREATE TABLE items (id BIGINT PRIMARY KEY, note TEXT NOT NULL)",
      "INSERT INTO items VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    ] {
      let _ = run_rows(&mut session, stmt).await?;
    }

    // Publish a live node lease and warm catalog/table-lock/stats caches once.
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let _ = run_rows(&mut session, "SELECT note FROM items WHERE id = 1 LIMIT 1").await?;
    let _ = run_rows(&mut session, "SELECT note FROM items WHERE id IN (1, 2)").await?;

    // 1. `WHERE pk = lit LIMIT 1` opens 0 txns and reads latest committed state (`None`).
    probe.reset();
    let r1 = run_rows(&mut session, "SELECT note FROM items WHERE id = 1 LIMIT 1").await?;
    assert_eq!(r1, vec![vec![String::from("one")]]);
    assert_eq!(
      probe.begin_cnt.get(),
      0,
      "LIMIT 1 point select must open 0 txns"
    );
    assert_eq!(*probe.get_read_ts_li.borrow(), vec![(1, None)]);

    // 2. `WHERE pk = lit LIMIT 1 OFFSET 0` and `LIMIT 0` also stay on zero-TSO path.
    probe.reset();
    let r2 = run_rows(
      &mut session,
      "SELECT note FROM items WHERE id = 2 LIMIT 1 OFFSET 0",
    )
    .await?;
    assert_eq!(r2, vec![vec![String::from("two")]]);
    assert_eq!(probe.begin_cnt.get(), 0);
    probe.reset();
    let r0 = run_rows(&mut session, "SELECT note FROM items WHERE id = 1 LIMIT 0").await?;
    assert!(r0.is_empty());
    assert_eq!(probe.begin_cnt.get(), 0);

    // 3. Multi-key `IN (...)` opens 0 txns and reads latest committed state (`None`).
    probe.reset();
    let mut b_rows = run_rows(&mut session, "SELECT note FROM items WHERE id IN (1, 2)").await?;
    b_rows.sort();
    assert_eq!(
      b_rows,
      vec![vec![String::from("one")], vec![String::from("two")]]
    );
    assert_eq!(
      probe.begin_cnt.get(),
      0,
      "unlocked batch IN must open 0 txns"
    );
    assert_eq!(*probe.get_read_ts_li.borrow(), vec![(2, None)]);

    Ok(())
  }))
}
