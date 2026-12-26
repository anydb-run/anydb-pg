//! Integration verification for Issue 44: unified `sql/exec` + pushdown execution,
//! full DDL/DML/RLS/extended-query support, Tier-2 runtime (PL/pgSQL savepoints,
//! row triggers, partition row-move, FTS/GIN), and non-mock cluster/repl/GC readiness.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Oid, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgRoleRecord, auth::try_auth_lookup,
};
use anydb_pg_proto::{
  AuthLookup, BindReq, CopyOutStep, ExecOutput, FormatCode, SqlSessionSpi, TransactionStatus,
};
use anydb_tenant::TenantMeta;
use encoded::{diag, run_row_li as run_rows};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{encoded, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag_code(error: Box<anydb_base::PgDiag>) -> String {
  error.sqlstate.to_owned()
}

async fn new_seeded_engine() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    AuthLookup,
    TenantMeta,
    anydb_catalog::DatabaseMeta,
    PgRoleRecord,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  Ok((
    engine,
    try_auth_lookup(org.clone(), database.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids"),
    org,
    database,
    role,
  ))
}

async fn new_session() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let (engine, lookup, ..) = new_seeded_engine().await?;
  let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
  Ok((engine, session))
}

async fn exec_ok(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  if matches!(out.last(), Some(ExecOutput::CopyOut(_))) {
    drop(out);
    loop {
      match session
        .next_copy_out(TimeoutBudget::empty(), &abort.token())
        .await
        .map_err(diag)?
      {
        CopyOutStep::Chunk(_) => {}
        CopyOutStep::Done(tag) => return Ok(tag),
      }
    }
  }
  match out.into_iter().last() {
    Some(ExecOutput::Command { cmd_tag }) => Ok(cmd_tag.into_owned()),
    Some(ExecOutput::CopyOut(_)) => Ok(String::new()),
    Some(ExecOutput::CopyIn { .. }) => Ok(String::from("COPY")),
    Some(ExecOutput::RowSet(batch)) => Ok(batch.cmd_tag.into_owned()),
    None => Ok(String::new()),
  }
}

async fn exec_err(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Box<anydb_base::PgDiag> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .expect_err(sql)
}

mod ddl_catalog;
mod dml_portal;
mod query_semantics;
mod regressions;
mod rls;
mod tier2;
