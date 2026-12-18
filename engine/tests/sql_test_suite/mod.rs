//! Real parser/plan/exec pipeline: joins, filters, DML, catalogs and portals.

use std::{
  error,
  rc::Rc,
  str::from_utf8,
  time::{Duration, Instant},
};

use anydb_base::{Oid, RoleScope, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_err::OidMap;
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, SqlSessionSpi, TransactionStatus};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn new_session() -> Result<
  (
    Rc<EngineCtx<MockTiKvClient>>,
    EmbedSqlSession<MockTiKvClient>,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, database, role).identity.clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session))
}

async fn run_sql<'a>(
  session: &'a mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
  budget: TimeoutBudget,
) -> Result<Vec<ExecOutput<'a>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, budget, &abort.token())
    .await
    .map_err(diag)
}

type RawRow = Vec<Option<Vec<u8>>>;

fn row_text_li(raw_li: &[RawRow]) -> Vec<Vec<Option<String>>> {
  raw_li
    .iter()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell
            .as_deref()
            .map(|byte_li| String::from_utf8_lossy(byte_li).into_owned())
        })
        .collect()
    })
    .collect()
}

mod basic_dml;
mod catalog;
mod constraint;
mod fetch_ties;
mod parameterized;
mod portal;
mod query;
mod window_semantics;
