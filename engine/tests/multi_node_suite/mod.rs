//! Two independent `EngineCtx<ScopedMemKvStore>` nodes sharing one `MockKvCluster`.
//!
//! Each node owns its own catalog cache, Tier-2 state and transaction
//! coordinator; the only shared resource is the storage cluster. The tests
//! exercise distributed DDL convergence and rollback across that boundary.

use std::{collections::BTreeSet, error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, auth::auth_lookup};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;

use crate::{simple, stack};

type TestResult = Result<(), Box<dyn error::Error>>;

fn scalar(res: &QueryOutcome) -> String {
  res
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn row_text(res: &QueryOutcome) -> Vec<String> {
  res
    .row_li
    .first()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell
            .as_deref()
            .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
        })
        .collect()
    })
    .unwrap_or_default()
}

mod ddl_convergence;
mod extension;
mod index;
mod schema_objects;
mod sequence;
