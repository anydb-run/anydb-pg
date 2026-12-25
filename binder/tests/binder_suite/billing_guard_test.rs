//! Read-only isolation of system catalogs and the virtual billing views.

use anydb_base::{
  DatabaseId, RoleId, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_pg_sysview::{
  BILLING_CURRENT_OID, BILLING_DATABASE_USAGE_OID, BILLING_ORG_USAGE_OID, BILLING_USAGE_DAILY_OID,
  BILLING_USAGE_HOURLY_OID, is_billing_view, virtual_relation,
};
use anydb_plan::{Error, PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot, SysViewScanNode};
use anydb_spi_tenant::CapMask;

use crate::support::ctx;

fn schema() -> SchemaSnapshot {
  SchemaSnapshot::from_ddl("CREATE TABLE plain (id int8, name text);").expect("schema")
}

fn bind_as(schema: &SchemaSnapshot, role: RoleContext, sql: &str) -> Result<PlanIr, Error> {
  bind_sql(schema, ctx(), role, sql)
}

fn bind_superuser(schema: &SchemaSnapshot, sql: &str) -> Result<PlanIr, Error> {
  bind_as(schema, RoleContext::superuser(RoleId::new(1)), sql)
}

fn assert_privilege<T>(result: Result<T, Error>, sql: &str) {
  match result {
    Err(error) => assert_eq!(
      error.sqlstate(),
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "{sql}: {error}"
    ),
    Ok(_) => panic!("{sql}: expected 42501"),
  }
}

#[test]
fn billing_views_have_fixed_low_oids_and_columns() {
  for (name, oid) in [
    ("pg_stat_org_usage", BILLING_ORG_USAGE_OID),
    ("pg_stat_database_usage", BILLING_DATABASE_USAGE_OID),
    ("pg_billing_usage_hourly", BILLING_USAGE_HOURLY_OID),
    ("pg_billing_usage_daily", BILLING_USAGE_DAILY_OID),
    ("pg_billing_current", BILLING_CURRENT_OID),
  ] {
    let table = virtual_relation("pg_catalog", name).expect("billing view");
    assert_eq!(table.meta.pg_oid, oid);
    assert!(table.meta.pg_oid < 16_384);
    assert!(is_billing_view(table.meta.pg_oid));
    assert!(!table.meta.column_li.is_empty());
  }
  for (name, oid) in [
    ("tables", 9101),
    ("columns", 9102),
    ("schemata", 9103),
    ("views", 9104),
  ] {
    let table = virtual_relation("information_schema", name).expect("information_schema view");
    assert_eq!(table.meta.pg_oid, oid);
    assert!(table.meta.pg_oid < 16_384);
  }
}

#[test]
fn every_write_family_is_rejected_even_for_a_superuser() {
  let schema = schema();
  for sql in [
    "INSERT INTO pg_billing_current (org_id) VALUES (1)",
    "UPDATE pg_billing_current SET cpu_ms = 1",
    "DELETE FROM pg_billing_current",
    "MERGE INTO pg_billing_current t USING plain p ON t.org_id = p.id WHEN MATCHED THEN DELETE",
    "COPY pg_billing_current FROM STDIN",
    "ALTER TABLE pg_billing_current ADD COLUMN x int8",
    "DROP TABLE pg_billing_current",
    "CREATE INDEX pg_billing_idx ON pg_billing_current (org_id)",
    "TRUNCATE pg_billing_current",
    "SELECT * FROM pg_billing_current FOR UPDATE",
    "SELECT * FROM pg_catalog.pg_class FOR SHARE",
  ] {
    assert_privilege(bind_superuser(&schema, sql), sql);
  }
}

#[test]
fn read_only_exports_and_queries_stay_allowed() {
  let schema = schema();
  let current = bind_superuser(&schema, "SELECT * FROM pg_billing_current")
    .expect("pg_billing_current binds for superuser");
  assert!(sys_view_scan(&current, current.root()).is_some());
  assert_eq!(current.as_ref().output_name(0), Some("org_id"));

  let copy_out = bind_superuser(
    &schema,
    "COPY (SELECT org_id FROM pg_billing_current) TO STDOUT",
  )
  .expect("COPY TO STDOUT over billing view binds");
  assert!(matches!(
    copy_out.node(copy_out.root()),
    Some(PlanNode::Copy(_))
  ));

  let gss = bind_superuser(&schema, "SELECT gss_authenticated FROM pg_stat_gssapi")
    .expect("pg_stat_gssapi binds for superuser");
  assert!(sys_view_scan(&gss, gss.root()).is_some());
  assert_eq!(gss.as_ref().output_name(0), Some("gss_authenticated"));
}

#[test]
fn database_scope_cannot_read_org_metering() {
  let schema = schema();
  let database = RoleContext::role(RoleId::new(1)).with_cap_mask(CapMask::EMPTY);
  assert_privilege(
    bind_as(&schema, database, "SELECT * FROM pg_stat_org_usage"),
    "org usage",
  );

  let org_admin = RoleContext::role(RoleId::new(1)).with_cap_mask(CapMask::ALL);
  let org_plan =
    bind_as(&schema, org_admin, "SELECT * FROM pg_stat_org_usage").expect("org admin org usage");
  assert_eq!(
    sys_view_scan(&org_plan, org_plan.root()).map(|v| v.db_filter),
    Some(None)
  );
  assert_eq!(org_plan.as_ref().output_name(0), Some("org_id"));
  // Database-scoped roles keep access to per-database usage.
  let db_plan = bind_as(&schema, database, "SELECT * FROM pg_billing_current")
    .expect("database role billing current");
  assert_eq!(
    sys_view_scan(&db_plan, db_plan.root()).map(|v| v.db_filter),
    Some(Some(DatabaseId::new(1)))
  );
  assert_eq!(db_plan.as_ref().output_name(0), Some("org_id"));
}

#[test]
fn non_virtual_unsupported_ddl_keeps_its_own_sqlstate() {
  let schema = schema();
  let error = bind_superuser(&schema, "TRUNCATE plain").expect_err("error");
  assert_eq!(error.sqlstate(), SQLSTATE_FEATURE_NOT_SUPPORTED);
}

/// Depth-first search for the first synthesized view scan.
fn sys_view_scan(plan: &PlanIr, id: PlanId) -> Option<&SysViewScanNode> {
  match plan.node(id)? {
    PlanNode::SysViewScan(view) => Some(view),
    PlanNode::Project { input, .. }
    | PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. } => sys_view_scan(plan, *input),
    _ => None,
  }
}

#[test]
fn db_filter_follows_role_scope() {
  let schema = schema();
  let org_admin = RoleContext::role(RoleId::new(1)).with_cap_mask(CapMask::ALL);
  let plan =
    bind_as(&schema, org_admin, "SELECT org_id FROM pg_billing_current").expect("org admin plan");
  let view = sys_view_scan(&plan, plan.root()).expect("sys view scan");
  assert_eq!(view.db_filter, None);

  let database = RoleContext::role(RoleId::new(1)).with_cap_mask(CapMask::EMPTY);
  let plan =
    bind_as(&schema, database, "SELECT org_id FROM pg_billing_current").expect("database plan");
  let view = sys_view_scan(&plan, plan.root()).expect("sys view scan");
  assert_eq!(view.db_filter, Some(DatabaseId::new(1)));
}

#[test]
fn cte_with_row_locking_binds() {
  let schema = schema();
  let plan = bind_superuser(
    &schema,
    "WITH cte AS (SELECT id FROM plain) SELECT * FROM cte FOR UPDATE",
  )
  .expect("row locking binds");
  assert_eq!(plan.output_li().len(), 1);
}
