//! Catalog fixtures shared by the multi-scope virtual view tests.

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, RoleScope, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ConstraintMeta, DatabaseMeta, ReplicaIdentity, TableMeta};
use anydb_pg_sysview::{
  Lookup, SessionAuth, SnapshotSource, SysContext, VirtualSysTableScan, relation_in,
};
use anydb_plan::{SchemaMeta, TableSnapshot, ViewColumn, ViewMeta};
use hipstr::LocalHipStr;

pub trait DatumExt {
  fn as_text(&self) -> Option<&str>;
}

impl DatumExt for OwnedDatum {
  fn as_text(&self) -> Option<&str> {
    match self {
      OwnedDatum::Text(value) => Some(value.as_str()),
      _ => None,
    }
  }
}

pub fn hip(text: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(text)
}

pub fn db_meta(id: u64, name: &str, owner: u64) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: id as u32,
    db_id: DatabaseId::new(id),
    owner_role_id: RoleId::new(owner),
    name: hip(name),
    datlocale: hip("C"),
    datlocprovider: 'c',
    encoding: 6,
    collate: hip("C"),
    ctype: hip("C"),
    timeout_ceiling: Default::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

pub fn schema_meta(db: u64, id: u64) -> SchemaMeta {
  SchemaMeta {
    schema_id: SchemaId::new(id),
    db_id: DatabaseId::new(db),
    name: hip("public"),
    owner_role_id: RoleId::new(1),
  }
}

pub fn table_meta(
  db: u64,
  table_id: u64,
  name: &str,
  column_li: Vec<ColumnMeta>,
  constraint_li: Vec<ConstraintMeta>,
) -> TableSnapshot {
  TableSnapshot::from_meta(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(db),
    table_id: TableId::new(table_id),
    name: hip(name),
    pg_oid: 16_400 + table_id as u32,
    phys_table_id: 1024 + table_id as i64,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

pub fn view_meta(db: u64, view_id: u32, name: &str) -> ViewMeta {
  ViewMeta {
    view_id,
    schema_id: SchemaId::new(db),
    name: hip(name),
    col_li: vec![ViewColumn {
      name: hip("id"),
      sql_type: SqlType::Int8,
      nullable: true,
    }],
  }
}

pub fn multi_db_source() -> SnapshotSource {
  let org = OrgId::new(1);
  SnapshotSource::new(
    org,
    vec![db_meta(1, "alpha", 7), db_meta(2, "beta", 8)],
    vec![schema_meta(1, 1), schema_meta(2, 2)],
    vec![
      table_meta(
        1,
        1,
        "orders",
        vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
        Vec::new(),
      ),
      table_meta(
        2,
        2,
        "customers",
        vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
        Vec::new(),
      ),
    ],
    vec![view_meta(1, 101, "v_alpha"), view_meta(2, 102, "v_beta")],
    Vec::new(),
  )
}

pub fn org_admin_ctx() -> SysContext {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  )
  .with_scope(RoleScope::OrgAdmin);
  SysContext::new(session, 1_700_000_000, 4242)
}

pub fn row_li_for(
  schema: &str,
  name: &str,
  source: &SnapshotSource,
  ctx: &SysContext,
) -> Vec<Vec<OwnedDatum>> {
  let spec = relation_in(schema, name).expect("relation");
  VirtualSysTableScan::new(spec, source, ctx, Lookup::none()).collect()
}

pub fn column(schema: &str, name: &str, column: &str) -> usize {
  relation_in(schema, name)
    .and_then(|spec| spec.column_index(column))
    .expect("column")
}
