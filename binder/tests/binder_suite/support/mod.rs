//! Test-only helpers shared by the binder integration tests.

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  BindContext, CatalogView, Error, OFFLINE_DB_NAME, PlanIr, RoleContext, SchemaSnapshot,
  TableSnapshot, catalog::PUBLIC_SCHEMA,
};
use anydb_sql_dialect::PgDialect;
use hipstr::LocalHipStr;

/// Binder context used by most tests: org 1, database 1 and user `alice`.
pub fn ctx() -> BindContext<PgDialect> {
  BindContext::<PgDialect>::new(OrgId::new(1), DatabaseId::new(1), OFFLINE_DB_NAME, "alice")
}

/// Fixture role used by most tests.
pub fn role() -> RoleContext {
  RoleContext::role(RoleId::new(1))
}

/// Binds one statement with the shared fixture context and role.
pub fn bind(schema: &SchemaSnapshot, sql: &str) -> Result<PlanIr, Error> {
  bind_sql(schema, ctx(), role(), sql)
}

/// Finds the argument range of one function call node.
pub fn func_call(plan: &PlanIr, id: FuncId) -> Option<(u32, u32)> {
  plan.expr_node_li.iter().find_map(|node| match node {
    ExprNode::FuncCall { id: found, arg_li } if found == &id => Some((arg_li.start, arg_li.end)),
    _ => None,
  })
}

/// Returns the SQL type of one plan output item.
pub fn out_type(plan: &PlanIr, index: usize) -> Option<SqlType> {
  plan.output_li().get(index).map(|item| item.sql_type)
}

/// Snapshot of one DDL script.
pub fn snapshot(sql: &str) -> SchemaSnapshot {
  SchemaSnapshot::from_ddl(sql).expect("schema snapshot")
}

/// Looks up a table inside the `public` schema.
pub fn table_of<'a>(schema: &'a SchemaSnapshot, name: &str) -> &'a TableSnapshot {
  let schema_id = schema
    .schema_li()
    .iter()
    .find(|schema| schema.name.as_str() == PUBLIC_SCHEMA)
    .map(|schema| schema.schema_id)
    .expect("public schema");
  schema
    .table_by_name(schema_id, name)
    .unwrap_or_else(|| panic!("missing table {name}"))
}

/// Description of a Mode A table built by [`shared_table`].
#[derive(Debug, Clone, Copy)]
pub struct SharedTableSpec<'a> {
  /// Owning org.
  pub org_id: OrgId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Table name.
  pub name: &'a str,
  /// Mode A isolation scope.
  pub scope_id: ScopeId,
  /// Shared physical template id.
  pub phys_table_id: i64,
  /// Columns in declaration order.
  pub col_li: &'a [(&'a str, SqlType)],
}

/// Convenience constructor for a Mode A table in tests.
pub fn shared_table(spec: SharedTableSpec<'_>) -> TableSnapshot {
  let SharedTableSpec {
    org_id,
    db_id,
    schema_id,
    table_id,
    name,
    scope_id,
    phys_table_id,
    col_li,
  } = spec;
  let mut column_li = Vec::with_capacity(col_li.len());
  for (index, (col_name, ty)) in col_li.iter().enumerate() {
    let Ok(col_id) = u32::try_from(index + 1) else {
      break;
    };
    column_li.push(ColumnMeta::new(ColId::new(col_id), col_name, *ty));
  }
  let meta = TableMeta {
    org_id,
    db_id,
    schema_id,
    table_id,
    name: LocalHipStr::from(name),
    pg_oid: FIRST_USER_OID + table_id.get() as u32,
    phys_table_id,
    scope_id: Some(scope_id),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}
