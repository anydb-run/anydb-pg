//! Integration tests for R14 native `anydb.*` static tables, hidden columns, and tenant isolation.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgModule, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_rel_sys::{CredentialRow, PrincipalPgRow, TenantRow};
use anydb_spi_proto::ServerModule;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, StaticTable};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_tenant::CAP_TENANT_ADMIN;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn anydb_native_static_tables_mount_without_virtual_views() {
  // All 24 virtual sysview admin views must stay removed under R14.
  for legacy in [
    "org",
    "db",
    "org_user",
    "db_grant",
    "account_frozen",
    "usage",
    "dns_zone",
    "mail_domain",
  ] {
    assert!(
      anydb_pg_sysview::relation_in("anydb", legacy).is_none(),
      "legacy virtual admin view anydb.{legacy} must remain deleted"
    );
  }

  // PgModule exposes PG dialect static table `database_ext` (table ID 22).
  let pg_schemas = PgModule.static_schema_li();
  assert_eq!(pg_schemas.len(), 1);
  assert_eq!(pg_schemas[0].name, "database_ext");
  assert_eq!(pg_schemas[0].table_id.get(), 22);

  // Shared core static table `principal_pg` (table ID 11) comes from `anydb_rel_sys`.
  assert_eq!(PrincipalPgRow::SCHEMA.table_id.get(), 11);
  assert_eq!(PrincipalPgRow::SCHEMA.name, "principal_pg");

  // `credential.verifier` must stay marked hidden.
  let cred_schema = CredentialRow::SCHEMA;
  let verifier_col = cred_schema
    .col_li
    .iter()
    .find(|c| c.name == "verifier")
    .expect("credential.verifier column metadata");
  assert!(cred_schema.is_hidden(verifier_col.col_id));
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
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
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  run_sql(session, sql)
    .await
    .map_err(|(state, msg)| format!("sql `{sql}` failed ({state}): {msg}").into())
}

async fn expect_sqlstate(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
  expected: &str,
) -> TestResult {
  let (sqlstate, msg) = run_sql(session, sql).await.expect_err("expected SQL error");
  assert_eq!(sqlstate, expected, "unexpected error for `{sql}`: {msg}");
  Ok(())
}

#[path = "anydb_admin_read_test/org_isolation.rs"]
mod org_isolation;
