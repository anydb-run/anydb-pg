//! Regression test for `r36p09`: steady-state autocommit weak table-lock
//! statements must keep `SchemaValidator` warm with zero `SYS_META_OBJ` gets
//! once the node lease proof is verified, instead of issuing a synchronous
//! `check_schema_fence` RPC and wiping the local proof on every statement.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup, engine::EngineCtx};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::ProbeStore;

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run_sql(
  session: &mut EmbedSqlSession<ProbeStore>,
  text: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|c| c.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

#[test]
fn r36p09_steady_autocommit_weak_lock_issues_zero_meta_obj_gets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (kv, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(kv, codec, &cfg)?);
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let (org, db, role) = engine
      .seed("r36p09_org", "r36p09_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE kv_hot (id INT PRIMARY KEY, v INT)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO kv_hot VALUES (1, 10)").await?;
    // First SELECT warms the local schema proof.
    let rows = run_sql(&mut session, "SELECT v FROM kv_hot WHERE id = 1").await?;
    assert_eq!(rows.len(), 1);

    let before = metric.meta_obj_get_cnt.get();
    for _ in 0..8 {
      let rows = run_sql(&mut session, "SELECT v FROM kv_hot WHERE id = 1").await?;
      assert_eq!(rows.len(), 1);
    }
    let after = metric.meta_obj_get_cnt.get();
    assert_eq!(
      after, before,
      "steady-state autocommit SELECT must perform 0 SYS_META_OBJ gets (before={before}, after={after})"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
