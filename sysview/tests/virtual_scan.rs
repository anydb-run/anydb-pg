//! Virtual catalog scans: exact PG 19 columns, point lookup and org clamp.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  Error, Lookup, MetaSource, OID_START, SnapshotSource, SysContext, SysPredicate, UsageCounter,
  UsageDbSummary, UsageSnapshot, VirtualSysTableScan, relation, relation_in,
};
use anydb_plan::{SchemaSnapshot, TableSnapshot};
use anydb_spi_tenant::CapMask;
use hipstr::LocalHipStr;

mod common;
#[path = "common/counting.rs"]
mod counting;

use common::*;
use counting::CountingSource;

fn __numeric(value: &str) -> OwnedDatum {
  use anydb_base::SqlDecimal;
  OwnedDatum::Numeric(SqlDecimal::finite(value.parse().expect("numeric")))
}

fn user_class_row_li(source: &SnapshotSource, ctx: &SysContext) -> Vec<Vec<OwnedDatum>> {
  let name_col = relation("pg_class")
    .and_then(|spec| spec.column_index("relname"))
    .expect("relname");
  row_li_for("pg_catalog", "pg_class", source, ctx, Lookup::none())
    .into_iter()
    .filter(|row| {
      row[name_col]
        .as_text()
        .is_none_or(|name| relation(name).is_none())
    })
    .collect()
}

fn column_name_li(schema: &str, name: &str) -> Vec<&'static str> {
  relation_in(schema, name)
    .expect("relation")
    .col_li
    .iter()
    .map(|col| col.name)
    .collect()
}

fn column_type(schema: &str, name: &str, column: &str) -> SqlType {
  relation_in(schema, name)
    .expect("relation")
    .column(column)
    .expect("column")
    .sql_type
}

#[test]
fn pg_class_exposes_pg19_column_li() {
  let col_li = column_name_li("pg_catalog", "pg_class");
  assert!(col_li.contains(&"relallfrozen"));
  assert!(col_li.contains(&"tableoid"));
  assert!(col_li.contains(&"xmin"));
  assert_eq!(col_li[12], "relallfrozen");
  assert_eq!(col_li[34], "tableoid");
}

#[test]
fn pg_attribute_exposes_attgenerated() {
  let col_li = column_name_li("pg_catalog", "pg_attribute");
  assert_eq!(col_li[17], "attgenerated");
  assert_eq!(col_li[0], "attrelid");
}

#[test]
fn pg_stat_gssapi_matches_pg19() {
  assert_eq!(
    column_name_li("pg_catalog", "pg_stat_gssapi"),
    [
      "pid",
      "gss_authenticated",
      "principal",
      "encrypted",
      "credentials_delegated"
    ]
  );
}

#[test]
fn subscription_relations_match_pg19() {
  assert_eq!(
    column_name_li("pg_catalog", "pg_subscription_rel"),
    ["srsubid", "srrelid", "srsubstate", "srsublsn"]
  );
  let slot_li = column_name_li("pg_catalog", "pg_replication_slots");
  assert!(slot_li.contains(&"inactive_since"));
  assert!(slot_li.contains(&"slotsync_skip_reason"));
  let sub_li = column_name_li("pg_catalog", "pg_stat_subscription");
  assert_eq!(sub_li[2], "worker_type");
  assert!(sub_li.contains(&"leader_pid"));
  // PostgreSQL types both discriminator columns as `text`, not `char`.
  assert_eq!(
    column_type("pg_catalog", "pg_replication_slots", "slot_type"),
    SqlType::Text
  );
  assert_eq!(
    column_type("pg_catalog", "pg_stat_subscription", "worker_type"),
    SqlType::Text
  );
}

#[test]
fn pg_user_pg_sequence_and_pg_database_column() {
  let user = column_name_li("pg_catalog", "pg_user");
  assert_eq!(user[0], "usename");
  assert!(user.contains(&"usesysid"));
  let sequence = column_name_li("pg_catalog", "pg_sequence");
  assert_eq!(sequence[0], "seqrelid");
  assert!(sequence.contains(&"seqincrement"));
  let database = column_name_li("pg_catalog", "pg_database");
  assert!(database.contains(&"datlocale"));
  assert!(database.contains(&"datlocprovider"));
}

#[test]
fn pg_constraint_supports_pg17_not_null_row() {
  let mut id = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  id.not_null = true;
  let meta = TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("orders"),
    pg_oid: 16_400,
    phys_table_id: 1024,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![id],
    constraint_li: vec![ConstraintMeta::not_null(
      "orders_id_not_null",
      NonZeroU32::MIN,
      vec![ColId::new(1)],
    )],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  let source = SnapshotSource::new(
    OrgId::new(1),
    Vec::new(),
    Vec::new(),
    vec![TableSnapshot::from_meta(meta)],
    Vec::new(),
    Vec::new(),
  );
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  let constraint_oid = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table")
    .meta
    .constraint_li
    .first()
    .expect("constraint")
    .pg_oid
    .get();
  let row_li = row_li_for(
    "pg_catalog",
    "pg_constraint",
    &source,
    &ctx,
    Lookup::by_oid(constraint_oid),
  );
  let contype = relation_in("pg_catalog", "pg_constraint")
    .and_then(|spec| spec.column_index("contype"))
    .expect("contype index");
  assert_eq!(row_li[0][contype], OwnedDatum::Text("n".into()));
  let enforced = relation_in("pg_catalog", "pg_constraint")
    .and_then(|spec| spec.column_index("conenforced"))
    .expect("conenforced index");
  assert_eq!(row_li[0][enforced], OwnedDatum::Bool(true));
}

#[test]
fn oid_point_lookup_reads_one_object_and_never_enumerates() {
  let (source, ctx) = setup();
  let table = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("first table");
  let counting = CountingSource::new(source);
  let spec = relation("pg_class").expect("pg_class");
  let mut scan = VirtualSysTableScan::new(spec, &counting, &ctx, Lookup::by_oid(table.meta.pg_oid));
  assert!(scan.is_point_lookup());
  let row_li = scan.collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(counting.oid_read.get(), 1);
  assert_eq!(counting.enum_read.get(), 0);
}

#[test]
fn name_lookup_resolves_one_table_without_enumeration() {
  let (source, ctx) = setup();
  let counting = CountingSource::new(source);
  let spec = relation("pg_class").expect("pg_class");
  let lookup = Lookup::by_name("orders", 2_200);
  let row_li = VirtualSysTableScan::new(spec, &counting, &ctx, lookup).collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(counting.name_read.get(), 1);
  assert_eq!(counting.enum_read.get(), 0);
  let relname = relation("pg_class")
    .and_then(|spec| spec.column_index("relname"))
    .expect("relname");
  assert_eq!(row_li[0][relname].as_text(), Some("orders"));
}

#[test]
fn attrelid_point_lookup_streams_only_that_table_column() {
  let (source, ctx) = setup();
  let table = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table");
  let counting = CountingSource::new(source);
  let spec = relation("pg_attribute").expect("pg_attribute");
  let mut scan = VirtualSysTableScan::new(
    spec,
    &counting,
    &ctx,
    Lookup::by_attrelid(table.meta.pg_oid),
  );
  let row_li = scan.collect();
  assert_eq!(row_li.len(), 3);
  assert_eq!(counting.oid_read.get(), 1);
  assert_eq!(counting.enum_read.get(), 0);
  let generated = relation("pg_attribute")
    .and_then(|spec| spec.column_index("attgenerated"))
    .expect("attgenerated");
  assert_eq!(row_li[0][generated], OwnedDatum::Text("".into()));
}

#[test]
fn predicate_extraction_keeps_only_conjunct() {
  let predicate = SysPredicate::And(vec![
    SysPredicate::True,
    SysPredicate::OidEq(16_400),
    SysPredicate::RelnameEq(String::from("orders")),
  ]);
  let lookup = predicate.lookup();
  assert_eq!(lookup.oid, Some(16_400));
  assert_eq!(lookup.relname.as_deref(), Some("orders"));
  assert!(lookup.is_point());
  let key = lookup
    .sys_meta_oid_key(OrgId::new(1), DatabaseId::new(1))
    .expect("oid key");
  assert_eq!(key, anydb_catalog::oid_key(1, 1, 16_400));
}

#[test]
fn catalog_enumerates_table_and_column() {
  let (source, ctx) = setup();
  let class_row_li = user_class_row_li(&source, &ctx);
  assert_eq!(class_row_li.len(), 3);
  let attr_row_li = row_li_for("pg_catalog", "pg_attribute", &source, &ctx, Lookup::none());
  assert_eq!(attr_row_li.len(), 5);
  let tables = row_li_for(
    "information_schema",
    "tables",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(tables.len(), 2);
  let columns = row_li_for(
    "information_schema",
    "columns",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(columns.len(), 5);
  let schemata = row_li_for(
    "information_schema",
    "schemata",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert!(
    schemata
      .iter()
      .any(|row| row[1] == OwnedDatum::Text("public".into()))
  );
}

#[test]
fn chunks_are_bounded_while_streaming() {
  let (source, ctx) = setup();
  let spec = relation("pg_attribute").expect("pg_attribute");
  let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
  let first = scan.next_chunk(2).expect("first chunk");
  assert_eq!(first.len(), 2);
  let second = scan.next_chunk(2).expect("second chunk");
  assert_eq!(second.len(), 2);
}

#[test]
fn billing_view_reports_raw_counters() {
  let (source, mut ctx) = setup();
  ctx.now_ts = 1_700_000_000;
  ctx.usage = UsageSnapshot {
    db_summary_li: vec![UsageDbSummary {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      data_byte: 1_000_000,
      ..UsageDbSummary::default()
    }],
    current_li: vec![UsageCounter {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      node_id: 1,
      storage_byte: 1_000_000,
      read_row_cnt: 7,
      write_row_cnt: 3,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  // No historical bucket exists, so the hourly view reports no fabricated row.
  let row_li = row_li_for(
    "pg_catalog",
    "pg_billing_usage_hourly",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert!(row_li.is_empty());

  let current = row_li_for(
    "pg_catalog",
    "pg_billing_current",
    &source,
    &ctx,
    Lookup::none(),
  );
  let storage = relation("pg_billing_current")
    .and_then(|spec| spec.column_index("storage_byte"))
    .expect("storage_byte");
  let read_cnt = relation("pg_billing_current")
    .and_then(|spec| spec.column_index("read_row_cnt"))
    .expect("read_row_cnt");
  let write_cnt = relation("pg_billing_current")
    .and_then(|spec| spec.column_index("write_row_cnt"))
    .expect("write_row_cnt");
  assert_eq!(current[0][storage], OwnedDatum::Int8(1_000_000));
  assert_eq!(current[0][read_cnt], OwnedDatum::Int8(7));
  assert_eq!(current[0][write_cnt], OwnedDatum::Int8(3));
}

#[test]
fn session_clamp_is_unbypassable() {
  let scoped = session();
  assert!(!scoped.admits(OrgId::new(2), DatabaseId::new(1)));
  assert!(scoped.admits(OrgId::new(1), DatabaseId::new(1)));
  let admin = scoped.clone().with_cap_mask(CapMask::ALL);
  assert!(admin.admits(OrgId::new(1), DatabaseId::new(2)));
  assert!(!admin.admits(OrgId::new(2), DatabaseId::new(2)));
  let superuser = admin.clone().with_superuser(true);
  assert!(superuser.admits(OrgId::new(9), DatabaseId::new(9)));
  let err = scoped
    .reject_write("pg_class")
    .expect_err("virtual system view must reject writes");
  assert!(
    matches!(&err, Error::ReadOnly(rel) if rel == "pg_class"),
    "expected ReadOnly(pg_class), got {err:?}"
  );
}

#[test]
fn schema_oid_is_pg19_compatible() {
  assert_eq!(anydb_pg_sysview::schema_pg_oid(SchemaId::new(0)), 11);
  assert_eq!(anydb_pg_sysview::schema_pg_oid(SchemaId::new(1)), 2_200);
  assert_eq!(
    anydb_pg_sysview::schema_pg_oid(SchemaId::new(u64::MAX)),
    13_207
  );
}

fn snapshot_source_with(ddl: &str) -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(ddl).expect("snapshot");
  (
    SnapshotSource::from_snapshot(&snapshot),
    SysContext::new(session(), 1_700_000_000, 4242),
  )
}

#[test]
fn pg_class_reports_row_level_security() {
  let (source, ctx) = snapshot_source_with(
    "CREATE TABLE public.secured (id int8);\
     CREATE POLICY secured_read ON public.secured USING (id > 0);\
     ALTER TABLE public.secured ENABLE ROW LEVEL SECURITY;",
  );
  let row_li = row_li_for(
    "pg_catalog",
    "pg_class",
    &source,
    &ctx,
    Lookup::by_name("secured", 2_200),
  );
  let index = relation("pg_class")
    .and_then(|spec| spec.column_index("relrowsecurity"))
    .expect("relrowsecurity");
  assert_eq!(row_li[0][index], OwnedDatum::Bool(true));
}

#[test]
fn pg_policies_resolves_the_real_schema_name() {
  let (source, ctx) = snapshot_source_with(
    "CREATE SCHEMA private;\
     CREATE TABLE private.secured (id int8);\
     CREATE POLICY secured_read ON private.secured USING (id > 0);\
     ALTER TABLE private.secured ENABLE ROW LEVEL SECURITY;",
  );
  let row_li = row_li_for("pg_catalog", "pg_policies", &source, &ctx, Lookup::none());
  assert_eq!(row_li.len(), 1);
  let index = relation("pg_policies")
    .and_then(|spec| spec.column_index("schemaname"))
    .expect("schemaname");
  assert_eq!(row_li[0][index].as_text(), Some("private"));
}

#[test]
fn derived_oids_never_collide_across_catalogs() {
  let (source, ctx) = snapshot_source_with(
    "CREATE SCHEMA s1;\
     CREATE TABLE s1.b (id int8 PRIMARY KEY, q text DEFAULT 'y');\
     CREATE TABLE s1.a (id int8 PRIMARY KEY, v text DEFAULT 'x',\
       r int8 REFERENCES s1.b(id), w int8 NOT NULL);\
     CREATE SEQUENCE s1.seq_a;\
     CREATE SEQUENCE s1.seq_b;\
     CREATE POLICY p1 ON s1.a USING (id > 0);\
     CREATE POLICY p2 ON s1.a USING (id > 1);\
     ALTER TABLE s1.a ENABLE ROW LEVEL SECURITY;",
  );
  let mut seen: Vec<i64> = Vec::new();
  for name in ["pg_constraint", "pg_trigger", "pg_policy", "pg_sequence"] {
    let row_li = row_li_for("pg_catalog", name, &source, &ctx, Lookup::none());
    assert!(!row_li.is_empty(), "{name} produced no rows");
    for row in row_li {
      let oid = row[0].as_i64().expect("oid");
      assert!(oid >= i64::from(OID_START));
      assert!(
        !seen.contains(&oid),
        "duplicate derived OID {oid} in {name}"
      );
      seen.push(oid);
    }
  }
}

#[test]
fn force_rls_and_sequence_oid_stay_distinct() {
  let (source, ctx) = snapshot_source_with(
    "CREATE TABLE sec (id int8);\
     ALTER TABLE sec ENABLE ROW LEVEL SECURITY;\
     ALTER TABLE sec FORCE ROW LEVEL SECURITY;\
     CREATE SEQUENCE seq_one;",
  );
  let row_li = user_class_row_li(&source, &ctx);
  assert_eq!(row_li.len(), 2);
  let rls_col = relation("pg_class")
    .and_then(|spec| spec.column_index("relrowsecurity"))
    .expect("relrowsecurity");
  let force_col = relation("pg_class")
    .and_then(|spec| spec.column_index("relforcerowsecurity"))
    .expect("relforcerowsecurity");
  assert_eq!(row_li[0][rls_col], OwnedDatum::Bool(true));
  assert_eq!(row_li[0][force_col], OwnedDatum::Bool(true));

  let seq_row_li = row_li_for("pg_catalog", "pg_sequence", &source, &ctx, Lookup::none());
  assert_eq!(seq_row_li.len(), 1);
  let seq_oid = seq_row_li[0][0].as_i64().expect("seq oid");
  assert!(seq_oid >= i64::from(OID_START));
  assert_eq!(row_li[1][0].as_i64(), Some(seq_oid));
}

#[test]
fn pg_class_and_constraint_expose_views_indexes_sequences_and_fk_links() {
  let (source, ctx) = snapshot_source_with(
    "CREATE TABLE parent (id bigint PRIMARY KEY);\
     CREATE TABLE child (id bigint, email text, CONSTRAINT child_email_idx UNIQUE (email), pid bigint REFERENCES parent (id), CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES parent (id));\
     CREATE UNIQUE INDEX child_email_idx ON child (email);\
     CREATE INDEX child_pid_idx ON child (pid);\
     CREATE VIEW v_parent AS SELECT id FROM parent;\
     CREATE SEQUENCE child_seq;",
  );
  let class_row_li = row_li_for("pg_catalog", "pg_class", &source, &ctx, Lookup::none());
  let relkind = relation("pg_class")
    .and_then(|spec| spec.column_index("relkind"))
    .expect("relkind");
  let kind_li: Vec<&str> = class_row_li
    .iter()
    .filter_map(|row| row[relkind].as_text())
    .collect();
  assert!(kind_li.contains(&"r"));
  assert!(kind_li.contains(&"i"));
  assert!(kind_li.contains(&"v"));
  assert!(kind_li.contains(&"S"));

  let con_li = row_li_for("pg_catalog", "pg_constraint", &source, &ctx, Lookup::none());
  let contype = relation("pg_constraint")
    .and_then(|spec| spec.column_index("contype"))
    .expect("contype");
  let conindid = relation("pg_constraint")
    .and_then(|spec| spec.column_index("conindid"))
    .expect("conindid");
  let confrelid = relation("pg_constraint")
    .and_then(|spec| spec.column_index("confrelid"))
    .expect("confrelid");
  let confkey = relation("pg_constraint")
    .and_then(|spec| spec.column_index("confkey"))
    .expect("confkey");
  let uk = con_li
    .iter()
    .find(|row| row[contype].as_text() == Some("u"))
    .expect("unique constraint");
  assert!(uk[conindid].as_i64().unwrap_or(0) > 0);
  let fk = con_li
    .iter()
    .find(|row| row[contype].as_text() == Some("f"))
    .expect("fk constraint");
  let parent = source
    .table_by_name(
      OrgId::new(1),
      DatabaseId::new(1),
      SchemaId::new(1),
      "parent",
    )
    .expect("parent");
  assert_eq!(fk[confrelid].as_i64(), Some(i64::from(parent.meta.pg_oid)));
  let OwnedDatum::Array(confkey_array) = &fk[confkey] else {
    panic!("confkey must be a real int2[] datum");
  };
  assert_eq!(confkey_array.as_ref().len(), 1);
  assert!(matches!(
    confkey_array.as_ref().get_owned(0),
    Some(OwnedDatum::Int2(1))
  ));
}

#[test]
fn pg_constraint_exposes_tableoid_and_xmin() {
  let col_li = column_name_li("pg_catalog", "pg_constraint");
  assert_eq!(col_li[col_li.len() - 2], "tableoid");
  assert_eq!(col_li[col_li.len() - 1], "xmin");
}
