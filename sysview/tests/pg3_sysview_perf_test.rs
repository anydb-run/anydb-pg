//! Regression tests for PG3_01 (streaming/billing complexity) and PG3_02 (lazy single-DB OID maps).

use core::{
  cell::{Cell, RefCell},
  num::NonZeroU32,
};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutCeiling,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumTypeMeta, FkAction, FkMatch,
  ReplicaIdentity, TableMeta,
};
use anydb_pg_sysview::{
  Lookup, MetaSource, OID_START, SnapshotSource, SysContext, TriggerMeta, UsageBucket,
  UsageSnapshot, VirtualSysTableScan,
  deparse::{PartitionBound, PartitionStrategy, RuleMeta, TriggerMeta as DeparseTriggerMeta},
  relation_in,
};
use anydb_plan::{ForeignKey, PolicyMeta, SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use anydb_sql_ir::PolicyCommand;
use ihash::HashMap;

#[path = "common/role_fixture.rs"]
mod role_fixture;
#[path = "common/scope_base.rs"]
mod scope_base;

use role_fixture::role;
use scope_base::{
  DatumExt, column, db_meta, hip, multi_db_source, org_admin_ctx, row_li_for, schema_meta,
  view_meta,
};

type DayTotalsMap = HashMap<(i64, i64), (i64, i64, i64)>;

#[derive(Default)]
struct ProbeCounters {
  table_at_calls: Cell<usize>,
  table_by_db: RefCell<HashMap<u64, usize>>,
  table_by_oid_calls: Cell<usize>,
  view_at_calls: Cell<usize>,
  sequence_at_calls: Cell<usize>,
  schema_at_calls: Cell<usize>,
  enum_at_calls: Cell<usize>,
  trigger_li_calls: Cell<usize>,
  trigger_li_for_table_calls: Cell<usize>,
  routine_li_calls: Cell<usize>,
  extension_li_calls: Cell<usize>,
  publication_li_calls: Cell<usize>,
  subscription_li_calls: Cell<usize>,
}

struct ProbeSource {
  inner: RefCell<SnapshotSource>,
  epoch_by_db: RefCell<HashMap<u64, u64>>,
  counters: ProbeCounters,
}

impl ProbeSource {
  fn new(inner: SnapshotSource) -> Self {
    Self {
      inner: RefCell::new(inner),
      epoch_by_db: RefCell::new(HashMap::default()),
      counters: ProbeCounters::default(),
    }
  }

  fn reset_counters(&self) {
    self.counters.table_at_calls.set(0);
    self.counters.table_by_db.borrow_mut().clear();
    self.counters.table_by_oid_calls.set(0);
    self.counters.view_at_calls.set(0);
    self.counters.sequence_at_calls.set(0);
    self.counters.schema_at_calls.set(0);
    self.counters.enum_at_calls.set(0);
    self.counters.trigger_li_calls.set(0);
    self.counters.trigger_li_for_table_calls.set(0);
    self.counters.routine_li_calls.set(0);
    self.counters.extension_li_calls.set(0);
    self.counters.publication_li_calls.set(0);
    self.counters.subscription_li_calls.set(0);
  }

  fn table_reads_for(&self, db_id: u64) -> usize {
    self
      .counters
      .table_by_db
      .borrow()
      .get(&db_id)
      .copied()
      .unwrap_or(0)
  }

  fn set_epoch(&self, db: DatabaseId, epoch: u64) {
    self.epoch_by_db.borrow_mut().insert(db.get(), epoch);
  }
}

impl MetaSource for ProbeSource {
  fn org_at(&self, index: usize) -> Option<OrgId> {
    self.inner.borrow().org_at(index)
  }

  fn org_name(&self, org: OrgId) -> Option<String> {
    self.inner.borrow().org_name(org)
  }

  fn database_at(&self, org: OrgId, index: usize) -> Option<anydb_catalog::DatabaseMeta> {
    self.inner.borrow().database_at(org, index)
  }

  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<anydb_catalog::DatabaseMeta> {
    self.inner.borrow().database_by_id(org, db)
  }

  fn schema_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SchemaMeta> {
    self
      .counters
      .schema_at_calls
      .set(self.counters.schema_at_calls.get() + 1);
    self.inner.borrow().schema_at(org, db, index)
  }

  fn schema_by_id(&self, org: OrgId, db: DatabaseId, schema_id: SchemaId) -> Option<SchemaMeta> {
    self.inner.borrow().schema_by_id(org, db, schema_id)
  }

  fn table_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<TableSnapshot> {
    self
      .counters
      .table_at_calls
      .set(self.counters.table_at_calls.get() + 1);
    let mut map = self.counters.table_by_db.borrow_mut();
    *map.entry(db.get()).or_insert(0) += 1;
    self.inner.borrow().table_at(org, db, index)
  }

  fn table_count(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.inner.borrow().table_count(org, db)
  }

  fn table_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<TableSnapshot> {
    self
      .counters
      .table_by_oid_calls
      .set(self.counters.table_by_oid_calls.get() + 1);
    self.inner.borrow().table_by_oid(org, db, oid)
  }

  fn table_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot> {
    self.inner.borrow().table_by_name(org, db, schema_id, name)
  }

  fn table_acl_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[anydb_pg_sysview::TableAclEntry] {
    let _ = (org, db, table_id);
    &[]
  }

  fn table_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    let _ = (org, db, table_id);
    &[]
  }

  fn obj_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    let _ = (org, db, kind, obj_id);
    &[]
  }

  fn has_obj_acl_record(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> bool {
    self
      .inner
      .borrow()
      .has_obj_acl_record(org, db, kind, obj_id)
  }

  fn obj_owner_id(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> Option<RoleId> {
    self.inner.borrow().obj_owner_id(org, db, kind, obj_id)
  }

  fn default_acl_li(&self, org: OrgId, db: DatabaseId) -> &[anydb_pg_sysview::DefaultAclMeta] {
    let _ = (org, db);
    &[]
  }

  fn catalog_epoch(&self, org: OrgId, db: DatabaseId) -> u64 {
    self
      .epoch_by_db
      .borrow()
      .get(&db.get())
      .copied()
      .unwrap_or_else(|| self.inner.borrow().catalog_epoch(org, db))
  }

  fn view_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<ViewMeta> {
    self
      .counters
      .view_at_calls
      .set(self.counters.view_at_calls.get() + 1);
    self.inner.borrow().view_at(org, db, index)
  }

  fn view_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<ViewMeta> {
    self.inner.borrow().view_by_oid(org, db, oid)
  }

  fn sequence_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SequenceMeta> {
    self
      .counters
      .sequence_at_calls
      .set(self.counters.sequence_at_calls.get() + 1);
    self.inner.borrow().sequence_at(org, db, index)
  }

  fn enum_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta> {
    self
      .counters
      .enum_at_calls
      .set(self.counters.enum_at_calls.get() + 1);
    self.inner.borrow().enum_at(org, db, index)
  }

  fn enum_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta> {
    self.inner.borrow().enum_by_oid(org, db, oid)
  }

  fn enum_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    self.inner.borrow().enum_by_name(org, db, schema_id, name)
  }

  fn role_member_li(&self, org: OrgId) -> &[(String, String)] {
    let _ = org;
    &[]
  }

  fn role_li(&self, org: OrgId) -> &[anydb_pg_sysview::PgRoleMeta] {
    let _ = org;
    &[]
  }

  fn role_by_oid(&self, org: OrgId, oid: u32) -> Option<anydb_pg_sysview::PgRoleMeta> {
    self.inner.borrow().role_by_oid(org, oid)
  }

  fn role_by_id(&self, org: OrgId, role_id: RoleId) -> Option<anydb_pg_sysview::PgRoleMeta> {
    self.inner.borrow().role_by_id(org, role_id)
  }

  fn view_definition(&self, org: OrgId, db: DatabaseId, view_id: u32) -> Option<String> {
    self.inner.borrow().view_definition(org, db, view_id)
  }

  fn trigger_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<DeparseTriggerMeta> {
    self.inner.borrow().trigger_by_oid(org, db, oid)
  }

  fn rule_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<RuleMeta> {
    self.inner.borrow().rule_by_oid(org, db, oid)
  }

  fn partition_key(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)> {
    self.inner.borrow().partition_key(org, db, table_oid)
  }

  fn partition_bound(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<PartitionBound> {
    self.inner.borrow().partition_bound(org, db, table_oid)
  }

  fn inherits_li(&self, org: OrgId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    self.inner.borrow().inherits_li(org, db)
  }

  fn trigger_li(&self, org: OrgId, db: DatabaseId) -> Vec<TriggerMeta> {
    self
      .counters
      .trigger_li_calls
      .set(self.counters.trigger_li_calls.get() + 1);
    self.inner.borrow().trigger_li(org, db)
  }

  fn trigger_li_for_table(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Vec<TriggerMeta> {
    self
      .counters
      .trigger_li_for_table_calls
      .set(self.counters.trigger_li_for_table_calls.get() + 1);
    self.inner.borrow().trigger_li_for_table(org, db, table_oid)
  }

  fn publication_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::PublicationMeta> {
    self
      .counters
      .publication_li_calls
      .set(self.counters.publication_li_calls.get() + 1);
    self.inner.borrow().publication_li(org, db)
  }

  fn subscription_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::SubscriptionMeta> {
    self
      .counters
      .subscription_li_calls
      .set(self.counters.subscription_li_calls.get() + 1);
    self.inner.borrow().subscription_li(org, db)
  }

  fn replication_slot_li(
    &self,
    org: OrgId,
    db: DatabaseId,
  ) -> Vec<anydb_pg_sysview::ReplicationSlotMeta> {
    self.inner.borrow().replication_slot_li(org, db)
  }

  fn routine_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::RoutineMeta> {
    self
      .counters
      .routine_li_calls
      .set(self.counters.routine_li_calls.get() + 1);
    self.inner.borrow().routine_li(org, db)
  }

  fn extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::ExtensionMeta> {
    self
      .counters
      .extension_li_calls
      .set(self.counters.extension_li_calls.get() + 1);
    self.inner.borrow().extension_li(org, db)
  }

  fn available_extension_li(
    &self,
    org: OrgId,
    db: DatabaseId,
  ) -> Vec<anydb_pg_sysview::AvailableExtensionMeta> {
    self.inner.borrow().available_extension_li(org, db)
  }

  fn activity_li(&self) -> Vec<anydb_pg_sysview::ActivityMeta> {
    self.inner.borrow().activity_li()
  }

  fn replication_li(&self) -> Vec<anydb_pg_sysview::ReplicationMeta> {
    self.inner.borrow().replication_li()
  }

  fn signal_backend(&self, request: anydb_pg_sysview::BackendSignal) -> bool {
    self.inner.borrow().signal_backend(request)
  }
}

fn rich_table(db: u64, table_id: u64, name: &str, with_derived: bool) -> TableSnapshot {
  let mut id_col = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  id_col.not_null = true;
  if with_derived {
    id_col.default_val = Some(OwnedDatum::Int8(42));
  }
  let mut val_col = ColumnMeta::new(ColId::new(2), "val", SqlType::Text);
  if with_derived {
    val_col.default_val = Some(OwnedDatum::Text(hip("abc")));
  }
  let mut snap = TableSnapshot::from_meta(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(db),
    table_id: TableId::new(table_id),
    name: hip(name),
    pg_oid: 20_000 + (db as u32) * 1_000 + table_id as u32,
    phys_table_id: 2_000 + (db as i64) * 1_000 + table_id as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![id_col, val_col],
    constraint_li: if with_derived {
      vec![ConstraintMeta {
        name: hip(&format!("{name}_pkey")),
        pg_oid: NonZeroU32::new(30_000 + (db as u32) * 1_000 + table_id as u32).expect("nonzero"),
        kind: ConstraintKind::PrimaryKey,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li: vec![ColId::new(1)],
        expr_raw: None,
      }]
    } else {
      Vec::new()
    },
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: with_derived,
    force_rls: false,
    owner: RoleId::new(1),
  });
  if with_derived {
    snap.policy_li.push(PolicyMeta {
      table_id: TableId::new(table_id),
      name: hip(&format!("{name}_pol")),
      using_expr: Some(hip("id > 0")),
      check_expr: None,
      enabled: true,
      permissive: true,
      command: PolicyCommand::All,
      role_li: Vec::new(),
    });
    snap.fk_li.push(ForeignKey {
      name: hip(&format!("{name}_fk")),
      col_li: vec![ColId::new(1)],
      ref_table: hip(name),
      ref_schema: None,
      ref_col_name_li: vec![hip("id")],
      on_update: FkAction::NoAction,
      on_delete: FkAction::NoAction,
      match_type: FkMatch::Simple,
    });
  }
  snap
}

fn datum_i64(d: &OwnedDatum) -> i64 {
  match d {
    OwnedDatum::Int4(v) => i64::from(*v),
    OwnedDatum::Int8(v) => *v,
    OwnedDatum::Oid(v) => i64::from(*v),
    other => panic!("expected integer/oid datum, got {other:?}"),
  }
}

fn scan_rows<S: MetaSource>(name: &str, source: &S, ctx: &SysContext) -> Vec<Vec<OwnedDatum>> {
  let spec = relation_in("pg_catalog", name).expect(name);
  VirtualSysTableScan::new(spec, source, ctx, Lookup::none()).collect()
}

fn bucket(db: u64, ts: i64, storage: i64, read_rows: u64, write_rows: u64) -> UsageBucket {
  UsageBucket {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(db),
    node_id: 1,
    bucket_start: ts,
    storage_byte: storage,
    read_row_cnt: read_rows,
    write_row_cnt: write_rows,
  }
}

#[test]
fn pg3_01_usage_daily_unordered_buckets_do_not_drop_and_match_independent_sums() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  let day1 = 1_700_006_400_i64; // aligned day boundary (86_400 * 19676)
  assert_eq!(day1 % 86_400, 0);
  let day2 = day1 + 86_400;
  let day3 = day2 + 86_400;

  // Deliberately unordered across days `[day2, day1, day3, day2, day1, day3]`.
  let buckets = vec![
    bucket(1, day2 + 3_600, 200, 10, 1),
    bucket(1, day1 + 7_200, 100, 5, 2),
    bucket(1, day3 + 10_800, 300, 15, 3),
    bucket(1, day2 + 14_400, 250, 20, 4),
    bucket(1, day1 + 18_000, 150, 25, 5),
    bucket(1, day3 + 21_600, 350, 30, 6),
    bucket(2, day3 + 3_600, 900, 9, 9),
    bucket(2, day1 + 3_600, 700, 7, 7),
  ];
  ctx.usage = UsageSnapshot {
    bucket_li: buckets.clone(),
    ..UsageSnapshot::default()
  };

  let mut expected: DayTotalsMap = HashMap::default();
  for b in &buckets {
    let day_num = b.bucket_start.div_euclid(86_400);
    let entry = expected.entry((b.db_id.get() as i64, day_num)).or_default();
    entry.0 += b.storage_byte;
    entry.1 += b.read_row_cnt as i64;
    entry.2 += b.write_row_cnt as i64;
  }

  let spec = relation_in("pg_catalog", "pg_billing_usage_daily").expect("pg_billing_usage_daily");
  let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
  let mut streamed = Vec::new();
  while let Some(chunk) = scan.next_chunk(1) {
    streamed.extend(chunk);
  }
  assert_eq!(streamed.len(), expected.len(), "no day may be dropped");

  let db_col = column("pg_catalog", "pg_billing_usage_daily", "db_id");
  let date_col = column("pg_catalog", "pg_billing_usage_daily", "bucket_date");
  let st_col = column("pg_catalog", "pg_billing_usage_daily", "storage_byte");
  let r_col = column("pg_catalog", "pg_billing_usage_daily", "read_row_cnt");
  let w_col = column("pg_catalog", "pg_billing_usage_daily", "write_row_cnt");

  let mut actual: DayTotalsMap = HashMap::default();
  for row in &streamed {
    let db = datum_i64(&row[db_col]);
    let day = match row[date_col] {
      OwnedDatum::Date(d) => i64::from(d),
      ref other => panic!("unexpected date datum {other:?}"),
    };
    let st = datum_i64(&row[st_col]);
    let r = datum_i64(&row[r_col]);
    let w = datum_i64(&row[w_col]);
    let prev = actual.insert((db, day), (st, r, w));
    assert!(
      prev.is_none(),
      "duplicate day row emitted for ({db}, {day})"
    );
  }
  assert_eq!(actual, expected);
}

#[test]
fn pg3_01_usage_daily_10000_buckets_multi_scope_parity() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  let base_day = 19_500_i64 * 86_400;
  let mut buckets = Vec::with_capacity(10_000);
  let mut expected: DayTotalsMap = HashMap::default();

  for idx in 0..10_000_i64 {
    let db = if idx % 2 == 0 { 1 } else { 2 };
    // Scramble days pseudo-randomly so buckets are heavily out of order.
    let scrambled_day = (idx.wrapping_mul(73) + 19) % 200;
    let ts = base_day + scrambled_day * 86_400 + (idx % 24) * 3_600;
    let storage = (idx % 17) + 10;
    let reads = ((idx % 11) + 1) as u64;
    let writes = ((idx % 7) + 2) as u64;
    let b = bucket(db, ts, storage, reads, writes);
    let entry = expected
      .entry((db as i64, ts.div_euclid(86_400)))
      .or_default();
    entry.0 += storage;
    entry.1 += reads as i64;
    entry.2 += writes as i64;
    buckets.push(b);
  }
  ctx.usage = UsageSnapshot {
    bucket_li: buckets,
    ..UsageSnapshot::default()
  };

  let row_li = row_li_for("pg_catalog", "pg_billing_usage_daily", &source, &ctx);
  assert_eq!(row_li.len(), expected.len());
  let db_col = column("pg_catalog", "pg_billing_usage_daily", "db_id");
  let date_col = column("pg_catalog", "pg_billing_usage_daily", "bucket_date");
  let st_col = column("pg_catalog", "pg_billing_usage_daily", "storage_byte");
  let r_col = column("pg_catalog", "pg_billing_usage_daily", "read_row_cnt");
  let w_col = column("pg_catalog", "pg_billing_usage_daily", "write_row_cnt");

  let mut actual: DayTotalsMap = HashMap::default();
  for row in &row_li {
    let db = datum_i64(&row[db_col]);
    let OwnedDatum::Date(day) = row[date_col] else {
      panic!("expected date");
    };
    let st = datum_i64(&row[st_col]);
    let r = datum_i64(&row[r_col]);
    let w = datum_i64(&row[w_col]);
    actual.insert((db, i64::from(day)), (st, r, w));
  }
  assert_eq!(actual, expected);
}

#[test]
fn pg3_01_auth_members_1000_roles_5000_edges_and_point_lookup() {
  let mut roles = Vec::with_capacity(1_000);
  for i in 0..1_000_usize {
    roles.push(role(100 + i as u64, 16_500 + i as u32, &format!("r_{i}")));
  }
  let mut pairs = Vec::with_capacity(5_000);
  let mut expected_oids = Vec::with_capacity(5_000);
  for edge in 0..5_000_usize {
    let g_idx = edge % 1_000;
    let m_idx = (edge * 7 + 13) % 1_000;
    let g_oid = 16_500 + g_idx as u32;
    let m_oid = 16_500 + m_idx as u32;
    let edge_oid = g_oid.wrapping_mul(31).wrapping_add(m_oid);
    pairs.push((format!("r_{g_idx}"), format!("r_{m_idx}")));
    expected_oids.push((edge_oid, g_oid, m_oid));
  }
  let source = multi_db_source()
    .with_role_li(roles)
    .with_role_member_li(pairs);
  let ctx = org_admin_ctx();

  let spec = relation_in("pg_catalog", "pg_auth_members").expect("pg_auth_members");
  let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
  let mut streamed = Vec::new();
  while let Some(chunk) = scan.next_chunk(137) {
    streamed.extend(chunk);
  }
  assert_eq!(streamed.len(), 5_000);
  let oid_col = column("pg_catalog", "pg_auth_members", "oid");
  let role_col = column("pg_catalog", "pg_auth_members", "roleid");
  let member_col = column("pg_catalog", "pg_auth_members", "member");
  for (row, (exp_oid, exp_g, exp_m)) in streamed.iter().zip(expected_oids.iter()) {
    assert_eq!(datum_i64(&row[oid_col]), i64::from(*exp_oid));
    assert_eq!(datum_i64(&row[role_col]), i64::from(*exp_g));
    assert_eq!(datum_i64(&row[member_col]), i64::from(*exp_m));
  }

  // Point lookup on pg_roles returns exact row with single-row chunks.
  let role_spec = relation_in("pg_catalog", "pg_roles").expect("pg_roles");
  let target_oid = 16_500 + 777;
  let mut point_scan =
    VirtualSysTableScan::new(role_spec, &source, &ctx, Lookup::by_oid(target_oid));
  let mut point_rows = Vec::new();
  while let Some(chunk) = point_scan.next_chunk(1) {
    point_rows.extend(chunk);
  }
  assert_eq!(point_rows.len(), 1);
  let rolname = column("pg_catalog", "pg_roles", "rolname");
  assert_eq!(point_rows[0][rolname].as_text(), Some("r_777"));
}

#[test]
fn pg3_01_trigger_view_caches_triggers_once_per_view_and_emits_all_rows() {
  let view = view_meta(1, 55_001, "v_orders");
  let mut trigger_li = Vec::with_capacity(20);
  for idx in 0..20_u32 {
    trigger_li.push(TriggerMeta {
      oid: 60_000 + idx,
      table_oid: view.view_id,
      function_oid: 70_000 + idx,
      name: format!("trg_{idx}"),
      schema: String::from("public"),
      table: String::from("v_orders"),
      timing: 'I',
      for_each_row: true,
      event_li: vec!['I'],
      update_col_li: Vec::new(),
      update_col_name_li: Vec::new(),
      when_expr: None,
      function: String::from("trg_fn"),
      arg_li: Vec::new(),
      enabled: 'O',
      old_table: None,
      new_table: None,
      is_constraint: false,
      constraint_oid: 0,
      constr_rel_oid: 0,
      constr_rel_schema: None,
      constr_rel_table: None,
      deferrable: false,
      initially_deferred: false,
    });
  }
  let raw = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 1)],
    vec![schema_meta(1, 1)],
    Vec::new(),
    vec![view],
    Vec::new(),
  )
  .with_trigger_li(trigger_li);
  let probe = ProbeSource::new(raw);
  let ctx = org_admin_ctx();

  let spec = relation_in("pg_catalog", "pg_trigger").expect("pg_trigger");
  let mut scan = VirtualSysTableScan::new(spec, &probe, &ctx, Lookup::none());
  let mut rows = Vec::new();
  while let Some(chunk) = scan.next_chunk(1) {
    rows.extend(chunk);
  }
  assert_eq!(rows.len(), 20);
  let tgname = column("pg_catalog", "pg_trigger", "tgname");
  for (idx, row) in rows.iter().enumerate() {
    assert_eq!(row[tgname].as_text(), Some(format!("trg_{idx}").as_str()));
  }
  // Must fetch view triggers once for the entire 20-trigger view, not 20 times.
  assert_eq!(probe.counters.trigger_li_for_table_calls.get(), 1);
}

#[test]
fn pg3_01_db_role_setting_point_lookup_matches_streaming_scan() {
  let mut db1 = db_meta(1, "alpha", 1);
  db1.pg_oid = 5_001;
  db1.timeout_ceiling = TimeoutCeiling {
    statement_ms: 2_500,
    ..TimeoutCeiling::default()
  };
  let mut db2 = db_meta(2, "beta", 1);
  db2.pg_oid = 5_002;
  db2.timeout_ceiling = TimeoutCeiling {
    lock_ms: 1_200,
    ..TimeoutCeiling::default()
  };
  let mut r1 = role(10, 8_010, "alice");
  r1.timeout_ceiling = TimeoutCeiling {
    transaction_ms: 9_000,
    ..TimeoutCeiling::default()
  };
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db1, db2],
    vec![schema_meta(1, 1), schema_meta(2, 2)],
    Vec::new(),
    Vec::new(),
    Vec::new(),
  )
  .with_role_li(vec![r1]);
  let ctx = org_admin_ctx();

  let spec = relation_in("pg_catalog", "pg_db_role_setting").expect("pg_db_role_setting");
  let all_rows = row_li_for("pg_catalog", "pg_db_role_setting", &source, &ctx);
  assert_eq!(all_rows.len(), 3);

  let mut point_scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(5_001));
  let mut point_rows = Vec::new();
  while let Some(chunk) = point_scan.next_chunk(1) {
    point_rows.extend(chunk);
  }
  assert_eq!(point_rows, all_rows);
}

#[test]
fn pg3_02_pg_class_limit_10_skips_full_db_and_subsystem_oid_scans() {
  let mut tables = Vec::new();
  for db in [1_u64, 2_u64] {
    for tid in 1..=50_u64 {
      tables.push(rich_table(db, tid, &format!("t_{db}_{tid}"), true));
    }
  }
  let views = vec![view_meta(1, 41_001, "v1"), view_meta(2, 42_001, "v2")];
  let seqs = vec![SequenceMeta {
    pg_oid: NonZeroU32::new(43_001).expect("nz"),
    schema_id: SchemaId::new(1),
    name: hip("s1"),
    start: 1,
    increment: 1,
    min_value: 1,
    max_value: i64::MAX,
    cycle: false,
  }];
  let raw = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 1), db_meta(2, "beta", 1)],
    vec![schema_meta(1, 1), schema_meta(2, 2)],
    tables,
    views,
    seqs,
  )
  .with_enum_li(vec![EnumTypeMeta {
    pg_oid: 44_001,
    array_oid: 44_002,
    schema_id: SchemaId::new(1),
    name: hip("mood"),
    label_li: vec![EnumLabelMeta {
      pg_oid: 44_003,
      name: hip("happy"),
      sort_order: 1.0,
    }],
  }]);
  let probe = ProbeSource::new(raw);
  let ctx = org_admin_ctx();

  // Streaming `pg_class LIMIT 10`: must stop after ~5 tables without touching
  // DB 2 or scanning unrelated views/sequences/enums/triggers/routines.
  let class_spec = relation_in("pg_catalog", "pg_class").expect("pg_class");
  let mut class_scan = VirtualSysTableScan::new(class_spec, &probe, &ctx, Lookup::none());
  let first_10 = class_scan.next_chunk(10).expect("first 10 rows");
  assert_eq!(first_10.len(), 10);
  // First 5 tables emit 1 table + 1 synthetic PK index = 10 rows; DB 1 oid_map
  // only builds once on table 1 when missing_pk_constraint fires, and DB 2 is untouched.
  assert_eq!(probe.table_reads_for(2), 0, "LIMIT 10 must not scan db 2");
  assert!(
    probe.table_reads_for(1) <= 56,
    "db 1 reads should only cover oid_map once + first 5 tables, got {}",
    probe.table_reads_for(1)
  );
  // Test a clean table set where PK indexes are already materialized: zero OID map reads!
  let mut clean_tables = Vec::new();
  for db in [1_u64, 2_u64] {
    for tid in 1..=50_u64 {
      clean_tables.push(rich_table(db, tid, &format!("clean_{db}_{tid}"), false));
    }
  }
  let clean_probe = ProbeSource::new(SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 1), db_meta(2, "beta", 1)],
    vec![schema_meta(1, 1), schema_meta(2, 2)],
    clean_tables,
    vec![view_meta(1, 41_001, "v1")],
    Vec::new(),
  ));
  let mut clean_scan = VirtualSysTableScan::new(class_spec, &clean_probe, &ctx, Lookup::none());
  let clean_10 = clean_scan.next_chunk(10).expect("clean 10");
  assert_eq!(clean_10.len(), 10);
  assert_eq!(clean_probe.table_reads_for(1), 10);
  assert_eq!(clean_probe.table_reads_for(2), 0);
  assert_eq!(clean_probe.counters.view_at_calls.get(), 0);
  assert_eq!(clean_probe.counters.sequence_at_calls.get(), 0);
  assert_eq!(clean_probe.counters.enum_at_calls.get(), 0);
  assert_eq!(clean_probe.counters.schema_at_calls.get(), 0);
  assert_eq!(clean_probe.counters.trigger_li_calls.get(), 0);
  assert_eq!(clean_probe.counters.routine_li_calls.get(), 0);
  assert_eq!(clean_probe.counters.extension_li_calls.get(), 0);
  assert_eq!(clean_probe.counters.publication_li_calls.get(), 0);
  assert_eq!(clean_probe.counters.subscription_li_calls.get(), 0);

  // `pg_rewrite` and `pg_type` (composite) use stateless bijections with zero table OID-map rebuilds.
  probe.reset_counters();
  let rewrite_rows = scan_rows("pg_rewrite", &probe, &ctx);
  assert_eq!(rewrite_rows.len(), 2);
  assert_eq!(probe.counters.table_at_calls.get(), 0);
  assert_eq!(probe.counters.enum_at_calls.get(), 0);
}

#[test]
fn pg3_02_multi_db_isolation_keeps_other_db_cache_and_oids_stable() {
  let raw = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 1), db_meta(2, "beta", 1)],
    vec![schema_meta(1, 1), schema_meta(2, 2)],
    vec![rich_table(1, 1, "t1", true), rich_table(2, 1, "t2", true)],
    Vec::new(),
    Vec::new(),
  );
  let probe = ProbeSource::new(raw);
  probe.set_epoch(DatabaseId::new(1), 1);
  probe.set_epoch(DatabaseId::new(2), 1);
  let ctx = org_admin_ctx();

  let collect_db2_oids = |src: &ProbeSource| -> Vec<i64> {
    let mut oids = Vec::new();
    let adrelid = column("pg_catalog", "pg_attrdef", "adrelid");
    let polrelid = column("pg_catalog", "pg_policy", "polrelid");
    let tgrelid = column("pg_catalog", "pg_trigger", "tgrelid");
    let indrelid = column("pg_catalog", "pg_index", "indrelid");
    let indexrelid = column("pg_catalog", "pg_index", "indexrelid");
    for row in scan_rows("pg_attrdef", src, &ctx) {
      if datum_i64(&row[adrelid]) == 22_001 {
        oids.push(datum_i64(&row[0]));
      }
    }
    for row in scan_rows("pg_policy", src, &ctx) {
      if datum_i64(&row[polrelid]) == 22_001 {
        oids.push(datum_i64(&row[0]));
      }
    }
    for row in scan_rows("pg_trigger", src, &ctx) {
      if datum_i64(&row[tgrelid]) == 22_001 {
        oids.push(datum_i64(&row[0]));
      }
    }
    for row in scan_rows("pg_index", src, &ctx) {
      if datum_i64(&row[indrelid]) == 22_001 {
        oids.push(datum_i64(&row[indexrelid]));
      }
    }
    oids
  };

  let before_db2 = collect_db2_oids(&probe);
  assert!(before_db2.len() >= 5);

  // Mutate DB 1 heavily with tables & stored OIDs and bump only DB 1's epoch.
  {
    let mut inner = probe.inner.borrow_mut();
    for extra_id in 2..=30_u64 {
      inner.push_table(rich_table(1, extra_id, &format!("extra_{extra_id}"), true));
    }
  }
  probe.set_epoch(DatabaseId::new(1), 2);
  probe.reset_counters();

  // Point lookup on DB 2's cached attrdef OID must NOT rebuild DB 2's OID map.
  let attrdef_oid = u32::try_from(before_db2[0]).expect("u32 oid");
  let attr_spec = relation_in("pg_catalog", "pg_attrdef").expect("pg_attrdef");
  let mut attr_scan =
    VirtualSysTableScan::new(attr_spec, &probe, &ctx, Lookup::by_oid(attrdef_oid));
  let attr_rows = attr_scan.collect();
  assert_eq!(attr_rows.len(), 1);
  // Note: scope_li visits DB 1 first (which has new epoch 2 so DB 1 builds once),
  // while DB 2 has 0 table_at reads because its epoch 1 cache entry stayed valid!
  assert_eq!(
    probe.table_reads_for(2),
    0,
    "mutating db 1 must not invalidate db 2's cached OID map"
  );
  assert_eq!(probe.counters.table_by_oid_calls.get(), 1);

  // Even after forcing DB 2 epoch bump, DB 1's extra objects must not shift DB 2's derived OIDs!
  probe.set_epoch(DatabaseId::new(2), 2);
  let after_db2 = collect_db2_oids(&probe);
  assert_eq!(after_db2, before_db2);
}

#[test]
fn pg3_02_oid_state_point_lookups_skip_irrelevant_scans_and_use_db_cache() {
  let user_trg = TriggerMeta {
    oid: 75_001,
    table_oid: 21_001,
    function_oid: 75_002,
    name: String::from("user_trg"),
    schema: String::from("public"),
    table: String::from("t1"),
    timing: 'B',
    for_each_row: true,
    event_li: vec!['I'],
    update_col_li: Vec::new(),
    update_col_name_li: Vec::new(),
    when_expr: None,
    function: String::from("user_trg_fn"),
    arg_li: Vec::new(),
    enabled: 'O',
    old_table: None,
    new_table: None,
    is_constraint: false,
    constraint_oid: 0,
    constr_rel_oid: 0,
    constr_rel_schema: None,
    constr_rel_table: None,
    deferrable: false,
    initially_deferred: false,
  };
  let raw = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 1)],
    vec![schema_meta(1, 1)],
    vec![rich_table(1, 1, "t1", true)],
    Vec::new(),
    Vec::new(),
  )
  .with_trigger_li(vec![user_trg]);
  let probe = ProbeSource::new(raw);
  let ctx = org_admin_ctx();

  // Low OID (`< OID_START`) short-circuits with zero reads.
  let attr_spec = relation_in("pg_catalog", "pg_attrdef").expect("pg_attrdef");
  let mut low_scan =
    VirtualSysTableScan::new(attr_spec, &probe, &ctx, Lookup::by_oid(OID_START - 1));
  assert!(low_scan.collect().is_empty());
  assert_eq!(probe.counters.table_at_calls.get(), 0);
  assert_eq!(probe.counters.table_by_oid_calls.get(), 0);

  // User trigger point lookup finds stored trigger with zero table_at/enum_at scans.
  let trg_spec = relation_in("pg_catalog", "pg_trigger").expect("pg_trigger");
  let mut trg_scan = VirtualSysTableScan::new(trg_spec, &probe, &ctx, Lookup::by_oid(75_001));
  let trg_rows = trg_scan.collect();
  assert_eq!(trg_rows.len(), 1);
  assert_eq!(probe.counters.table_at_calls.get(), 0);
  assert_eq!(probe.counters.enum_at_calls.get(), 0);

  // Clean table point lookup (via attrelid) skips OID map build completely.
  let clean_probe = ProbeSource::new(SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 1)],
    vec![schema_meta(1, 1)],
    vec![rich_table(1, 1, "clean_t", false)],
    Vec::new(),
    Vec::new(),
  ));
  let mut attrel_scan =
    VirtualSysTableScan::new(attr_spec, &clean_probe, &ctx, Lookup::by_attrelid(21_001));
  assert!(attrel_scan.collect().is_empty());
  assert_eq!(clean_probe.counters.table_at_calls.get(), 0);
  assert_eq!(clean_probe.counters.view_at_calls.get(), 0);
}
