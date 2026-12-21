//! Streaming information_schema cursors, epoch-cached OID maps and ACL checks.

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, DatabaseMeta, ReplicaIdentity, TableMeta};
use anydb_pg_sysview::{
  Lookup, MetaSource, PRIV_SELECT, PRIV_UPDATE, SessionAuth, SnapshotSource, SysContext,
  SysFuncEval, VirtualSysTableScan, relation, relation_in,
};
use anydb_plan::{SchemaMeta, TableSnapshot};

#[path = "common/counting.rs"]
mod counting;
#[path = "common/role_fixture.rs"]
mod role_fixture;
use counting::CountingSource;
use hipstr::LocalHipStr;
use role_fixture::role;

fn hip(text: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(text)
}

fn db_meta(id: u64, name: &str, owner: u64) -> DatabaseMeta {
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

fn schema_meta(db: u64, id: u64) -> SchemaMeta {
  SchemaMeta {
    schema_id: SchemaId::new(id),
    db_id: DatabaseId::new(db),
    name: hip("public"),
    owner_role_id: RoleId::new(1),
  }
}

fn table_meta(db: u64, table_id: u64, name: &str, column_li: Vec<ColumnMeta>) -> TableSnapshot {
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
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

fn session() -> SessionAuth {
  SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  )
}

fn acl_source(table_cnt: u64) -> SnapshotSource {
  let table_li = (1..=table_cnt)
    .map(|id| {
      table_meta(
        1,
        id,
        &format!("t{id}"),
        vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
      )
    })
    .collect();
  SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "anydb", 1)],
    vec![schema_meta(1, 1)],
    table_li,
    Vec::new(),
    Vec::new(),
  )
}

fn eval(source: &SnapshotSource, ctx: &SysContext, function: &str, args: Vec<OwnedDatum>) -> bool {
  let mut eval = SysFuncEval::new(ctx, source);
  match eval.eval(function, &args).expect("privilege evaluation") {
    OwnedDatum::Bool(value) => value,
    other => panic!("unexpected privilege result {other:?}"),
  }
}

#[test]
fn table_privilege_needs_an_explicit_grant() {
  let mut source = acl_source(1);
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  let table_id = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table")
    .meta
    .table_id;
  let oid = 16_401_u32;
  let select = vec![OwnedDatum::Oid(oid), OwnedDatum::Text("SELECT".into())];
  assert!(!eval(&source, &ctx, "has_table_privilege", select.clone()));

  source.push_table_acl(DatabaseId::new(1), table_id, RoleId::new(10), PRIV_SELECT);
  assert!(eval(&source, &ctx, "has_table_privilege", select.clone()));

  source.push_table_acl(DatabaseId::new(1), table_id, RoleId::new(0), PRIV_UPDATE);
  assert!(eval(
    &source,
    &ctx,
    "has_table_privilege",
    vec![OwnedDatum::Oid(oid), OwnedDatum::Text("UPDATE".into())]
  ));
  assert!(!eval(
    &source,
    &ctx,
    "has_table_privilege",
    vec![OwnedDatum::Oid(oid), OwnedDatum::Text("DELETE".into())]
  ));
}

#[test]
fn column_privilege_uses_table_acl() {
  let mut source = acl_source(1);
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  let table_id = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table")
    .meta
    .table_id;
  source.push_table_acl(DatabaseId::new(1), table_id, RoleId::new(10), PRIV_UPDATE);
  let oid = OwnedDatum::Oid(16_401);
  let column = OwnedDatum::Text("id".into());
  assert!(eval(
    &source,
    &ctx,
    "has_column_privilege",
    vec![
      oid.clone(),
      column.clone(),
      OwnedDatum::Text("UPDATE".into())
    ]
  ));
  assert!(!eval(
    &source,
    &ctx,
    "has_column_privilege",
    vec![oid, column, OwnedDatum::Text("SELECT".into())]
  ));
}

#[test]
fn role_membership_inherits_table_grants() {
  let mut source = acl_source(1);
  let table_id = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table")
    .meta
    .table_id;
  source.push_table_acl(DatabaseId::new(1), table_id, RoleId::new(20), PRIV_SELECT);
  let source = source
    .with_role_li(vec![role(10, 16_390, "alice"), role(20, 16_391, "analyst")])
    .with_role_member_li(vec![(String::from("analyst"), String::from("alice"))]);
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  assert!(eval(
    &source,
    &ctx,
    "has_table_privilege",
    vec![OwnedDatum::Oid(16_401), OwnedDatum::Text("SELECT".into())]
  ));
  assert!(!eval(
    &source,
    &ctx,
    "has_table_privilege",
    vec![OwnedDatum::Oid(16_401), OwnedDatum::Text("UPDATE".into())]
  ));
}

#[test]
fn tables_cursor_reads_only_the_requested_rows() {
  let source = CountingSource::new(acl_source(64));
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  let spec = relation_in("information_schema", "tables").expect("tables");
  let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
  let chunk = scan.next_chunk(2).expect("chunk");
  assert_eq!(chunk.len(), 2);
  assert!(
    source.enum_read.get() <= 3,
    "two rows must not enumerate every table, read {}",
    source.enum_read.get()
  );
  assert_eq!(scan.collect().len(), 62);
}

#[test]
fn oid_map_is_reused_within_one_catalog_epoch() {
  let source = CountingSource::new(acl_source(32));
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  let spec = relation("pg_index").expect("pg_index");

  let mut first_scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
  first_scan.collect();
  let first = source.enum_read.get();

  let mut second_scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
  second_scan.collect();
  let second = source.enum_read.get() - first;
  assert!(
    second < first,
    "the second scan rebuilt the OID map: {first} then {second} reads"
  );
}
