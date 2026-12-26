//! `r31p33`: PostgreSQL database retirement drains sessions, drops tables in
//! bounded batches and removes the catalog database row on completion.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

#[test]
fn database_retire_batches_tables_and_removes_catalog_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    for idx in 0..10_u32 {
      exec_sql(
        &mut session,
        &format!("CREATE TABLE retire_t{idx} (id int)"),
      )
      .await?;
    }
    drop(session);

    engine
      .prepare_database_retire(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let mut cursor = Vec::new();
    let mut rounds = 0_u32;
    loop {
      let (next, done) = engine
        .cleanup_database_retire_batch(org_id, db_id, &cursor, TimeoutBudget::empty())
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      rounds = rounds.saturating_add(1);
      if done {
        assert!(next.is_empty());
        break;
      }
      assert_eq!(next.len(), 8);
      assert_ne!(next, cursor);
      cursor = next;
      assert!(rounds < 5, "retire cleanup did not converge");
    }
    assert_eq!(rounds, 2);
    let meta = engine
      .probe()
      .kv
      .get_database(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(meta.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
