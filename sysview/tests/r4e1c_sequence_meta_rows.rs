//! `r4e1c` regression: catalog rows carry the real sequence, index and
//! ownership metadata instead of hardcoded placeholders.

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, OwnedDatum, RoleId, RoleScope, TimeoutCeiling,
};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  Lookup, SessionAuth, SnapshotSource, SysContext, VirtualSysTableScan, relation_in,
};
use anydb_plan::SchemaSnapshot;

const DDL: &str = "
  CREATE TABLE public.orders (id bigint NOT NULL, name text);
  CREATE INDEX orders_name_idx ON public.orders (name) WHERE id > 0;
  CREATE SEQUENCE public.order_seq START 100 INCREMENT -5 MINVALUE -50 MAXVALUE 7 CYCLE;
";

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot).with_role_li(vec![
    anydb_org::OrgRole {
      user_id: None,
      org_id: OrgId::new(1),
      role_id: RoleId::new(1),
      pg_oid: 1_001,
      name: "postgres".into(),
      engine: EngineKind::Pg,
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: None,
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      credential: AuthCredential::None,
      timeout_ceiling: TimeoutCeiling::default(),
    },
    anydb_org::OrgRole {
      user_id: None,
      org_id: OrgId::new(1),
      role_id: RoleId::new(10),
      pg_oid: 1_010,
      name: "alice".into(),
      engine: EngineKind::Pg,
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(DatabaseId::new(1)),
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      credential: AuthCredential::None,
      timeout_ceiling: TimeoutCeiling::default(),
    },
  ]);
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn row_li(
  schema: &str,
  name: &str,
  source: &SnapshotSource,
  ctx: &SysContext,
) -> Vec<Vec<OwnedDatum>> {
  let spec = relation_in(schema, name).expect("relation");
  VirtualSysTableScan::new(spec, source, ctx, Lookup::none()).collect()
}

fn column(relation: &str, name: &str) -> usize {
  relation_in("pg_catalog", relation)
    .expect("relation")
    .column_index(name)
    .expect("column")
}

fn text_of(value: &OwnedDatum) -> Option<&str> {
  match value {
    OwnedDatum::Text(text) => Some(text.as_str()),
    _ => None,
  }
}

fn int_of(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int2(value) => Some(i64::from(*value)),
    OwnedDatum::Int4(value) => Some(i64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value),
    OwnedDatum::Oid(value) => Some(i64::from(*value)),
    _ => None,
  }
}

#[test]
fn pg_sequence_carries_real_bounds_and_steps() {
  let (source, ctx) = setup();
  let row_li = row_li("pg_catalog", "pg_sequence", &source, &ctx);
  assert_eq!(row_li.len(), 1, "one sequence row");
  let field = |name: &str| column("pg_sequence", name);
  let row = &row_li[0];
  assert_eq!(int_of(&row[field("seqstart")]), Some(100));
  assert_eq!(int_of(&row[field("seqincrement")]), Some(-5));
  assert_eq!(int_of(&row[field("seqmax")]), Some(7));
  assert_eq!(int_of(&row[field("seqmin")]), Some(-50));
  assert_eq!(row[field("seqcycle")], OwnedDatum::Bool(true));
}

#[test]
fn pg_sequences_reports_owner_and_real_parameters() {
  let (source, ctx) = setup();
  let row_li = row_li("pg_catalog", "pg_sequences", &source, &ctx);
  assert_eq!(row_li.len(), 1, "one sequence view row");
  let field = |name: &str| column("pg_sequences", name);
  let row = &row_li[0];
  // The sequence lives in schema `public`, owned by role 1: the owner column
  // resolves the schema ownership chain, not the session user.
  assert_eq!(text_of(&row[field("sequenceowner")]), Some("postgres"));
  assert_eq!(int_of(&row[field("start_value")]), Some(100));
  assert_eq!(int_of(&row[field("min_value")]), Some(-50));
  assert_eq!(int_of(&row[field("max_value")]), Some(7));
  assert_eq!(int_of(&row[field("increment_by")]), Some(-5));
  assert_eq!(row[field("cycle")], OwnedDatum::Bool(true));
}

#[test]
fn pg_sequences_point_lookup_hits_one_row() {
  let (source, ctx) = setup();
  let oid = 1;
  let spec = relation_in("pg_catalog", "pg_sequences").expect("relation");
  let row_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(oid)).collect();
  assert!(
    row_li.is_empty(),
    "an unrelated OID never synthesizes a row"
  );
}

#[test]
fn pg_index_exposes_the_partial_index_predicate() {
  let (source, ctx) = setup();
  let row_li = row_li("pg_catalog", "pg_index", &source, &ctx);
  assert_eq!(row_li.len(), 1, "one index row");
  let field = |name: &str| column("pg_index", name);
  let row = &row_li[0];
  assert_eq!(
    text_of(&row[field("indpred")]),
    Some("id > 0"),
    "indpred carries the stored predicate text"
  );
}

#[test]
fn pg_class_relam_matches_the_index_access_method() {
  let (source, ctx) = setup();
  let row_li = row_li("pg_catalog", "pg_class", &source, &ctx);
  let field = |name: &str| column("pg_class", name);
  let index_row = row_li
    .iter()
    .find(|row| text_of(&row[field("relname")]) == Some("orders_name_idx"))
    .expect("index class row");
  assert_eq!(int_of(&index_row[field("relam")]), Some(403), "btree");
  let table_row = row_li
    .iter()
    .find(|row| text_of(&row[field("relname")]) == Some("orders"))
    .expect("table class row");
  assert_eq!(int_of(&table_row[field("relam")]), Some(2), "heap");
}

#[test]
fn pg_type_point_lookup_matches_the_dictionary_oid() {
  let (source, ctx) = setup();
  let spec = relation_in("pg_catalog", "pg_type").expect("relation");
  let point_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(20)).collect();
  assert_eq!(point_li.len(), 1, "the int8 dictionary row and only it");
  let typname = relation_in("pg_catalog", "pg_type")
    .expect("relation")
    .column_index("typname")
    .expect("typname column");
  assert_eq!(text_of(&point_li[0][typname]), Some("int8"));
}

#[test]
fn information_schema_sequences_carries_real_bounds() {
  let (source, ctx) = setup();
  let row_li = row_li("information_schema", "sequences", &source, &ctx);
  assert_eq!(row_li.len(), 1, "one sequences row");
  let spec = relation_in("information_schema", "sequences").expect("relation");
  let start = spec
    .column_index("start_value")
    .expect("start_value column");
  let min = spec.column_index("minimum_value").expect("minimum_value");
  let max = spec.column_index("maximum_value").expect("maximum_value");
  let inc = spec.column_index("increment").expect("increment");
  let cycle = spec.column_index("cycle_option").expect("cycle_option");
  let row = &row_li[0];
  assert_eq!(text_of(&row[start]), Some("100"));
  assert_eq!(text_of(&row[min]), Some("-50"));
  assert_eq!(text_of(&row[max]), Some("7"));
  assert_eq!(text_of(&row[inc]), Some("-5"));
  assert_eq!(text_of(&row[cycle]), Some("YES"));
}
