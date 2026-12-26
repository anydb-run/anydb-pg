//! `r31p22`: GIN query failures keep their structured SQLSTATE instead of
//! being flattened into strings or swallowed as a missing-index fallback.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_fts::{
  key::{GinConfig, GinKeySpace},
  store::{GinStore, KvGinStore},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use fts_kernel::TsQuery;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  for out in out_li {
    if let ExecOutput::RowSet(_) = out {
      continue;
    }
  }
  Ok(())
}

#[test]
fn gin_search_expired_budget_returns_structured_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org, database, role).expect("auth lookup requires non-zero tenant and role ids").identity);
    exec_sql(&mut session, "CREATE TABLE p22_docs (id int, body text)").await?;
    exec_sql(
      &mut session,
      "CREATE INDEX p22_docs_gin ON p22_docs USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec_sql(
      &mut session,
      "INSERT INTO p22_docs VALUES (1, 'alpha beta')",
    )
    .await?;
    let (table_id, col_id) = {
      let dir = engine.probe().dir.borrow();
      let table = dir
        .table(org_id, db_id, "p22_docs")
        .ok_or("missing table metadata")?;
      let col = table
        .meta
        .column_li
        .iter()
        .find(|column| column.name.as_str() == "body")
        .ok_or("missing body column")?;
      (table.meta.table_id.get(), col.col_id)
    };
    let query = TsQuery::parse("alpha")?;
    let sql_budget = TimeoutBudget::new(
      Some(Instant::now() - Duration::from_secs(1)),
      None,
      None,
    );
    let abort = AbortSource::new();
    let sql_err = session
      .execute_simple(
        "SELECT id FROM p22_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
        sql_budget,
        &abort.token(),
      )
      .await
      .err()
      .ok_or("expired budget must fail the GIN query")?;
    assert_eq!(sql_err.sqlstate, "57014");
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let ok_budget = txn.budget();
    let mut store = KvGinStore::new(&mut txn);
    let expired = TimeoutBudget::new(
      Some(Instant::now() - Duration::from_secs(1)),
      None,
      None,
    );
    let err = engine
      .tier2
      .gin_search(&mut store, table_id, col_id, &query, expired)
      .await
      .err()
      .ok_or("expired budget must fail GIN search")?;
    assert_eq!(err.sqlstate(), "57014");
    let hit_li = engine
      .tier2
      .gin_search(&mut store, table_id, col_id, &query, ok_budget)
      .await?
      .ok_or("missing GIN index")?;
    assert_eq!(hit_li.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gin_corrupt_row_returns_data_corrupted() -> TestResult {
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
    exec_sql(&mut session, "CREATE TABLE p22_bad (id int, body text)").await?;
    exec_sql(
      &mut session,
      "CREATE INDEX p22_bad_gin ON p22_bad USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec_sql(&mut session, "INSERT INTO p22_bad VALUES (1, 'alpha beta')").await?;
    let space = {
      let dir = engine.probe().dir.borrow();
      let table = dir
        .table(org_id, db_id, "p22_bad")
        .ok_or("missing table metadata")?;
      let index = table
        .meta
        .index_li
        .iter()
        .find(|index| index.name.as_str() == "p22_bad_gin")
        .ok_or("missing GIN index metadata")?;
      GinConfig::new(table.meta.phys_table_id, index.index_id)
    };
    let key_space = GinKeySpace::new(space)?;
    let mut corrupt_key = key_space.delta_lexeme_span("alpha").begin;
    corrupt_key.extend_from_slice(&[0, 0, 0, 0, 1]);
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    {
      let mut store = KvGinStore::new(&mut txn);
      store
        .put(&corrupt_key, &[1], TimeoutBudget::empty())
        .await?;
    }
    txn.commit().await?;

    let abort = AbortSource::new();
    let err = session
      .execute_simple(
        "SELECT id FROM p22_bad WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("corrupt GIN row must abort the query")?;
    assert_eq!(err.sqlstate, "XX001");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gin_query_abort_returns_query_canceled() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org, database, role).expect("auth lookup requires non-zero tenant and role ids").identity);
    exec_sql(&mut session, "CREATE TABLE p22_abort (id int, body text)").await?;
    exec_sql(
      &mut session,
      "CREATE INDEX p22_abort_gin ON p22_abort USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec_sql(
      &mut session,
      "INSERT INTO p22_abort VALUES (1, 'alpha')",
    )
    .await?;
    let abort = AbortSource::new();
    abort.abort();
    let err = session
      .execute_simple(
        "SELECT id FROM p22_abort WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("aborted SQL query must fail")?;
    assert_eq!(err.sqlstate, "57014");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
