//! Integration tests for `anydb.*` control-plane read views, org row isolation and permissions.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_admin_core::{
  AdminIdentity, Bill, BillAdminSpi, BillStatus, Decimal, FrozenAdminSpi, GroupAdminSpi,
  OrgAdminSpi, Payment, UsageAdminSpi, UsageReading, UsageVersion, UserAdminSpi, UserBill,
};
use anydb_admin_core::spi::{BillPublishReq, DbCreateReq, UsageVersionReq, UserBindReq};
use anydb_base::{
  AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DbEngine, DbInstall, DbRequest, InstallFuture, Result as OrgResult};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

struct TestPgEngine;

impl DbEngine for TestPgEngine {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, verifier: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(verifier.to_vec()))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

fn platform_identity(org_id: OrgId) -> AdminIdentity {
  AdminIdentity {
    org_id,
    org_name: String::from("sys"),
    role_id: RoleId::new(1),
    role_name: String::from("root"),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

#[test]
fn anydb_sysview_relations_expose_readable_columns_only() {
  let readable = [
    (
      "org",
      &["org_id", "source", "binding", "name", "status", "suspended"][..],
    ),
    (
      "db",
      &[
        "db_id",
        "org_id",
        "namespace",
        "engine",
        "name",
        "status",
        "default_user",
      ][..],
    ),
    (
      "org_user",
      &[
        "user_id",
        "org_id",
        "name",
        "enabled",
        "effective",
        "dedicated_db",
        "role_id",
      ][..],
    ),
    ("account_frozen", &["login", "frozen", "org_id"][..]),
    ("org_weight", &["org_id", "weight"][..]),
  ];
  for (table, col_li) in readable {
    let spec = anydb_pg_sysview::relation_in("anydb", table)
      .unwrap_or_else(|| panic!("anydb.{table} relation is missing"));
    for col in col_li {
      assert!(
        spec.column(col).is_some(),
        "anydb.{table} is missing column `{col}`"
      );
    }
  }
  let write_only = [
    ("db", &["ticket", "password", "source", "binding"][..]),
    ("org_user", &["engine", "password", "verifier"][..]),
  ];
  for (table, col_li) in write_only {
    let spec = anydb_pg_sysview::relation_in("anydb", table)
      .unwrap_or_else(|| panic!("anydb.{table} relation is missing"));
    for col in col_li {
      assert!(
        spec.column(col).is_none(),
        "write-only column `{col}` leaked into anydb.{table}"
      );
    }
  }
  assert!(
    anydb_pg_sysview::relation_in("anydb", "account_frozen")
      .and_then(|spec| spec.column("org_id"))
      .is_some_and(|col| col.not_null),
    "anydb.account_frozen.org_id must reject NULL"
  );
}

async fn run_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => Ok(
      batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}

async fn exec_ok(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  run_sql(session, sql)
    .await
    .map_err(|(state, msg)| format!("sql `{sql}` failed ({state}): {msg}").into())
}

async fn expect_denied(session: &mut EmbedSqlSession<MockTiKvClient>, sql: &str) -> TestResult {
  let (sqlstate, msg) = run_sql(session, sql)
    .await
    .expect_err("expected insufficient privilege");
  assert_eq!(sqlstate, "42501", "unexpected error for `{sql}`: {msg}");
  Ok(())
}

async fn expect_sqlstate(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
  expected: &str,
) -> TestResult {
  let (sqlstate, msg) = run_sql(session, sql)
    .await
    .expect_err("expected SQL error");
  assert_eq!(sqlstate, expected, "unexpected error for `{sql}`: {msg}");
  Ok(())
}


#[path = "anydb_admin_read_test/org_isolation.rs"]
mod org_isolation;
