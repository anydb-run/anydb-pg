//! E2E DML, permission enforcement, and cross-DB shared `<prefix>_sys` tests.

use anydb_base::{DatabaseId, UserId};
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc, str::from_utf8};

use anydb_admin_core::{
  AdminIdentity, FrozenAdminSpi, KvAdminPlane, OrgAdminSpi, UsageReading, UserAdminSpi,
  spi::UsageKeyReq,
};
use anydb_base::{EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_org::{DEFAULT_ORG, seed_org_id};
use anydb_pg_engine::{EmbedOrgStore, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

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

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(Vec<Vec<Option<String>>>, String), (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out_li.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => {
      let rows = batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect();
      Ok((rows, batch.cmd_tag.to_string()))
    }
    Some(ExecOutput::Command { cmd_tag }) => Ok((Vec::new(), cmd_tag.to_string())),
    _ => Ok((Vec::new(), String::new())),
  }
}

async fn exec_ok(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  run_sql(session, sql)
    .await
    .map(|(rows, _)| rows)
    .map_err(|(state, msg)| format!("sql `{sql}` failed ({state}): {msg}").into())
}

async fn exec_with_tag(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(Vec<Vec<Option<String>>>, String), Box<dyn error::Error>> {
  run_sql(session, sql)
    .await
    .map_err(|(state, msg)| format!("sql `{sql}` failed ({state}): {msg}").into())
}

async fn expect_denied(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> TestResult {
  let (sqlstate, msg) = run_sql(session, sql)
    .await
    .expect_err("expected insufficient privilege");
  assert_eq!(sqlstate, "42501", "unexpected error for `{sql}`: {msg}");
  Ok(())
}

async fn exec_extended_ok(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
  params: &[&str],
) -> Result<(Vec<Vec<Option<String>>>, String), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let val_li: Vec<Option<&[u8]>> = params.iter().map(|p| Some(p.as_bytes())).collect();
  session
    .parse("s_a11", sql, &[], TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("parse `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  session
    .bind(BindReq {
      portal: "p_a11",
      stmt: "s_a11",
      param_format_li: &[],
      param_val_li: &val_li,
      result_format_li: &[],
    })
    .await
    .map_err(|diag| format!("bind `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  let out = session
    .execute_portal("p_a11", 0, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("execute `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  match out {
    ExecOutput::RowSet(batch) => {
      let rows = batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect();
      Ok((rows, batch.cmd_tag.to_string()))
    }
    ExecOutput::Command { cmd_tag } => Ok((Vec::new(), cmd_tag.to_string())),
    _ => Ok((Vec::new(), String::new())),
  }
}

fn sq(text: &str) -> String {
  text.replace('\'', "''")
}

use anydb_admin_core::UsageAdminSpi as _;
use anydb_catalog::Catalog;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_pg_engine::PgOrgAuth;
use anydb_pg_proto::{
  ClientExchange, SCRAM_DEFAULT_ITERATION, ScramError, ServerExchange, ServerSecret,
};

type ProvisionOut = (
  Rc<EngineCtx<ScopedMemKvStore>>,
  ScopedMemKvStore,
  EmbedOrgStore<ScopedMemKvStore>,
);

fn admin_provision_engine(
  cluster: &MockKvCluster,
) -> Result<ProvisionOut, Box<dyn error::Error>> {
  let sys_cfg = AnyDbConfig {
    keyspace: String::from("anydb_sys_r10a10"),
    ..AnyDbConfig::default()
  };
  let pg_cfg = AnyDbConfig {
    keyspace: String::from("anydb_pg_r10a10"),
    ..AnyDbConfig::default()
  };
  let sys_ks = support::resolve_keyspace(cluster, &sys_cfg)?;
  let pg_ks = support::resolve_keyspace(cluster, &pg_cfg)?;
  assert_ne!(
    pg_ks.id().get(),
    1,
    "provisioning test requires a non-default data keyspace id"
  );
  let pg_client = cluster.scoped(pg_ks.clone());
  let sys_client = cluster.scoped(sys_ks.clone());
  let engine = Rc::new(EngineCtx::from_backends_with_keyspace(
    pg_client.clone(),
    pg_ks,
    sys_client,
    sys_ks,
    &pg_cfg,
  )?);
  let store = engine.org_store()?;
  Ok((engine, pg_client, store))
}

#[path = "anydb_admin_dml_test/org_and_usage.rs"]
mod org_and_usage;
#[path = "anydb_admin_dml_test/pg_mail_dns.rs"]
mod pg_mail_dns;
#[path = "anydb_admin_dml_test/r36p17_billing_views.rs"]
mod r36p17_billing_views;
#[path = "anydb_admin_dml_test/schema_dml.rs"]
mod schema_dml;
#[path = "anydb_admin_dml_test/txn_and_cache.rs"]
mod txn_and_cache;
