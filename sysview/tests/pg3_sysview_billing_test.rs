//! Regression tests for PG3_01 and RL9_03 streaming billing, role and setting scans.

use core::cell::Cell;

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TimeoutCeiling};
use anydb_catalog::DatabaseMeta;
use anydb_pg_sysview::{
  ActivityMeta, AvailableExtensionMeta, BackendSignal, DefaultAclMeta, ExtensionMeta, Lookup,
  MetaSource, PgRoleMeta, PublicationMeta, ReplicationMeta, ReplicationSlotMeta, RoutineMeta,
  SnapshotSource, SubscriptionMeta, TableAclEntry, TriggerMeta, UsageBucket, UsageSnapshot,
  VirtualSysTableScan,
  deparse::{PartitionBound, PartitionStrategy, RuleMeta, TriggerMeta as DeparseTriggerMeta},
  relation_in,
};
use anydb_plan::{SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use ihash::HashMap;

#[path = "common/role_fixture.rs"]
mod role_fixture;
#[path = "common/scope_base.rs"]
mod scope_base;

use role_fixture::role;
use scope_base::{
  DatumExt, column, db_meta, multi_db_source, org_admin_ctx, row_li_for, schema_meta,
};

type DayTotalsMap = HashMap<(i64, i64), (i64, i64, i64)>;

fn datum_i64(d: &OwnedDatum) -> i64 {
  match d {
    OwnedDatum::Int4(v) => i64::from(*v),
    OwnedDatum::Int8(v) => *v,
    OwnedDatum::Oid(v) => i64::from(*v),
    other => panic!("expected integer/oid datum, got {other:?}"),
  }
}

fn scan_rows<S: MetaSource>(
  name: &str,
  source: &S,
  ctx: &anydb_pg_sysview::SysContext,
) -> Vec<Vec<OwnedDatum>> {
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

/// Multi-org synthetic catalog with `org_cnt * dbs_per_org = 5000` scopes and `5000` roles.
struct MultiOrgScaleSource {
  org_cnt: usize,
  db_li: Vec<Vec<DatabaseMeta>>,
  role_li: Vec<Vec<PgRoleMeta>>,
  org_at_calls: Cell<usize>,
}

impl MultiOrgScaleSource {
  fn new(org_cnt: usize, dbs_per_org: usize, total_roles: usize) -> Self {
    let mut db_li = Vec::with_capacity(org_cnt);
    let mut role_li = Vec::with_capacity(org_cnt);
    for o in 0..org_cnt {
      let org_id = (o + 1) as u64;
      let mut dbs = Vec::with_capacity(dbs_per_org);
      for d in 0..dbs_per_org {
        let mut meta = db_meta(org_id * 100 + d as u64 + 1, &format!("d_{o}_{d}"), org_id);
        meta.pg_oid = 40_000 + (o * dbs_per_org + d) as u32;
        if d == 0 {
          meta.timeout_ceiling = TimeoutCeiling {
            statement_ms: 1_000 + o as u64,
            ..TimeoutCeiling::default()
          };
        }
        dbs.push(meta);
      }
      db_li.push(dbs);
      role_li.push(Vec::new());
    }
    for r in 0..total_roles {
      let o = r % org_cnt;
      let mut meta = role(100 + r as u64, 20_000 + r as u32, &format!("role_{r}"));
      meta.timeout_ceiling = TimeoutCeiling {
        lock_ms: 500 + r as u64,
        ..TimeoutCeiling::default()
      };
      role_li[o].push(meta);
    }
    Self {
      org_cnt,
      db_li,
      role_li,
      org_at_calls: Cell::new(0),
    }
  }

  fn reset(&self) {
    self.org_at_calls.set(0);
  }
}

impl MetaSource for MultiOrgScaleSource {
  fn org_at(&self, index: usize) -> Option<OrgId> {
    self.org_at_calls.set(self.org_at_calls.get() + 1);
    (index < self.org_cnt).then(|| OrgId::new((index + 1) as u64))
  }

  fn org_name(&self, org: OrgId) -> Option<String> {
    Some(format!("org_{}", org.get()))
  }

  fn database_at(&self, org: OrgId, index: usize) -> Option<DatabaseMeta> {
    self
      .db_li
      .get(org.get().saturating_sub(1) as usize)?
      .get(index)
      .cloned()
  }

  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<DatabaseMeta> {
    self
      .db_li
      .get(org.get().saturating_sub(1) as usize)?
      .iter()
      .find(|meta| meta.db_id == db)
      .cloned()
  }

  fn schema_at(&self, _org: OrgId, _db: DatabaseId, _index: usize) -> Option<SchemaMeta> {
    None
  }

  fn schema_by_id(&self, _org: OrgId, _db: DatabaseId, _schema_id: SchemaId) -> Option<SchemaMeta> {
    None
  }

  fn table_at(&self, _org: OrgId, _db: DatabaseId, _index: usize) -> Option<TableSnapshot> {
    None
  }

  fn table_count(&self, _org: OrgId, _db: DatabaseId) -> u64 {
    0
  }

  fn table_by_oid(&self, _org: OrgId, _db: DatabaseId, _oid: u32) -> Option<TableSnapshot> {
    None
  }

  fn table_by_name(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _schema_id: SchemaId,
    _name: &str,
  ) -> Option<TableSnapshot> {
    None
  }

  fn table_acl_li(&self, _org: OrgId, _db: DatabaseId, _table_id: TableId) -> &[TableAclEntry] {
    &[]
  }

  fn table_acl_grant_li(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _table_id: TableId,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    &[]
  }

  fn obj_acl_grant_li(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _kind: u8,
    _obj_id: u64,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    &[]
  }

  fn has_obj_acl_record(&self, _org: OrgId, _db: DatabaseId, _kind: u8, _obj_id: u64) -> bool {
    false
  }

  fn obj_owner_id(&self, _org: OrgId, _db: DatabaseId, _kind: u8, _obj_id: u64) -> Option<RoleId> {
    None
  }

  fn default_acl_li(&self, _org: OrgId, _db: DatabaseId) -> &[DefaultAclMeta] {
    &[]
  }

  fn catalog_epoch(&self, _org: OrgId, _db: DatabaseId) -> u64 {
    1
  }

  fn view_at(&self, _org: OrgId, _db: DatabaseId, _index: usize) -> Option<ViewMeta> {
    None
  }

  fn view_by_oid(&self, _org: OrgId, _db: DatabaseId, _oid: u32) -> Option<ViewMeta> {
    None
  }

  fn sequence_at(&self, _org: OrgId, _db: DatabaseId, _index: usize) -> Option<SequenceMeta> {
    None
  }

  fn enum_at(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _index: usize,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    None
  }

  fn enum_by_oid(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _oid: u32,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    None
  }

  fn enum_by_name(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _schema_id: SchemaId,
    _name: &str,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    None
  }

  fn role_member_li(&self, _org: OrgId) -> &[(String, String)] {
    &[]
  }

  fn role_li(&self, org: OrgId) -> &[PgRoleMeta] {
    self
      .role_li
      .get(org.get().saturating_sub(1) as usize)
      .map_or(&[], Vec::as_slice)
  }

  fn role_by_oid(&self, _org: OrgId, _oid: u32) -> Option<PgRoleMeta> {
    None
  }

  fn role_by_id(&self, _org: OrgId, _role_id: RoleId) -> Option<PgRoleMeta> {
    None
  }

  fn view_definition(&self, _org: OrgId, _db: DatabaseId, _view_id: u32) -> Option<String> {
    None
  }

  fn trigger_by_oid(&self, _org: OrgId, _db: DatabaseId, _oid: u32) -> Option<DeparseTriggerMeta> {
    None
  }

  fn rule_by_oid(&self, _org: OrgId, _db: DatabaseId, _oid: u32) -> Option<RuleMeta> {
    None
  }

  fn partition_key(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)> {
    None
  }

  fn partition_bound(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _table_oid: u32,
  ) -> Option<PartitionBound> {
    None
  }

  fn inherits_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    Vec::new()
  }

  fn trigger_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<TriggerMeta> {
    Vec::new()
  }

  fn trigger_li_for_table(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _table_oid: u32,
  ) -> Vec<TriggerMeta> {
    Vec::new()
  }

  fn publication_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<PublicationMeta> {
    Vec::new()
  }

  fn subscription_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<SubscriptionMeta> {
    Vec::new()
  }

  fn replication_slot_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    Vec::new()
  }

  fn routine_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<RoutineMeta> {
    Vec::new()
  }

  fn extension_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<ExtensionMeta> {
    Vec::new()
  }

  fn available_extension_li(&self, _org: OrgId, _db: DatabaseId) -> Vec<AvailableExtensionMeta> {
    Vec::new()
  }

  fn activity_li(&self) -> Vec<ActivityMeta> {
    Vec::new()
  }

  fn replication_li(&self) -> Vec<ReplicationMeta> {
    Vec::new()
  }

  fn signal_backend(&self, _request: BackendSignal) -> bool {
    false
  }
}

#[test]
fn pg3_01_usage_daily_unordered_buckets_do_not_drop_and_match_independent_sums() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  let day1 = 1_700_006_400_i64;
  assert_eq!(day1 % 86_400, 0);
  let day2 = day1 + 86_400;
  let day3 = day2 + 86_400;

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
fn rl9_03_streaming_role_setting_org_usage_and_hourly_avoid_quadratic_work() {
  let source = MultiOrgScaleSource::new(500, 10, 5_000);
  let mut ctx = org_admin_ctx();
  ctx.session.is_superuser = true;

  let mut buckets = Vec::with_capacity(20_000);
  for idx in 0..20_000_usize {
    let o = (idx % 500) + 1;
    let d = (idx % 10) + 1;
    buckets.push(UsageBucket {
      org_id: OrgId::new(o as u64),
      db_id: DatabaseId::new((o * 100 + d) as u64),
      node_id: 1,
      bucket_start: 1_700_000_000 + (idx as i64) * 3_600,
      storage_byte: 100 + idx as i64,
      read_row_cnt: 1,
      write_row_cnt: 2,
    });
  }
  ctx.usage = UsageSnapshot {
    bucket_li: buckets,
    ..UsageSnapshot::default()
  };

  source.reset();
  let role_rows = scan_rows("pg_roles", &source, &ctx);
  assert_eq!(role_rows.len(), 5_000);
  assert_eq!(
    source.org_at_calls.get(),
    (500 + 1) * 2,
    "org_at must only run once in scope_li and once in resolve_state"
  );

  source.reset();
  let setting_rows = scan_rows("pg_db_role_setting", &source, &ctx);
  assert_eq!(setting_rows.len(), 5_500);
  assert_eq!(
    source.org_at_calls.get(),
    (500 + 1) * 2,
    "step_db_role_setting must not recompute role_org_li per row"
  );

  let org_rows = scan_rows("pg_stat_org_usage", &source, &ctx);
  assert_eq!(org_rows.len(), 500);

  let hourly_spec = relation_in("pg_catalog", "pg_billing_usage_hourly").expect("hourly");
  let mut scan = VirtualSysTableScan::new(hourly_spec, &source, &ctx, Lookup::none());
  let mut hourly_cnt = 0usize;
  while let Some(chunk) = scan.next_chunk(256) {
    hourly_cnt += chunk.len();
  }
  assert_eq!(hourly_cnt, 20_000);
}
