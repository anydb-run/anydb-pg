//! Regression tests for PG3_02 lazy single-DB OID maps, trigger view caching and point-lookup isolation.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumLabelMeta, EnumTypeMeta, FkAction,
  FkMatch, ReplicaIdentity, TableMeta,
};
use anydb_pg_sysview::{
  Lookup, MetaSource, OID_START, SessionAuth, SnapshotSource, SysContext, TriggerMeta,
  VirtualSysTableScan, relation_in,
};
use anydb_plan::{
  ForeignKey, PolicyMeta, SchemaMeta, SequenceMeta, TableSnapshot, ViewColumn, ViewMeta,
};
use anydb_spi_tenant::CapMask;
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;

#[path = "common/probe_oid.rs"]
mod probe_oid;

use probe_oid::ProbeSource;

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

fn view_meta(db: u64, view_id: u32, name: &str) -> ViewMeta {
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

fn org_admin_ctx() -> SysContext {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  )
  .with_cap_mask(CapMask::ALL);
  SysContext::new(session, 1_700_000_000, 4242)
}

fn column(schema: &str, name: &str, col_name: &str) -> usize {
  relation_in(schema, name)
    .and_then(|spec| spec.column_index(col_name))
    .expect("column")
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
    let OwnedDatum::Text(text) = &row[tgname] else {
      panic!("expected text datum");
    };
    assert_eq!(text.as_str(), format!("trg_{idx}"));
  }
  assert_eq!(probe.counters.trigger_li_for_table_calls.get(), 1);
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

  let class_spec = relation_in("pg_catalog", "pg_class").expect("pg_class");
  let mut class_scan = VirtualSysTableScan::new(class_spec, &probe, &ctx, Lookup::none());
  let first_10 = class_scan.next_chunk(10).expect("first 10 rows");
  assert_eq!(first_10.len(), 10);
  assert_eq!(probe.table_reads_for(2), 0, "LIMIT 10 must not scan db 2");
  assert!(
    probe.table_reads_for(1) <= 56,
    "db 1 reads should only cover oid_map once + first 5 tables, got {}",
    probe.table_reads_for(1)
  );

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

  {
    let mut inner = probe.inner.borrow_mut();
    for extra_id in 2..=30_u64 {
      inner.push_table(rich_table(1, extra_id, &format!("extra_{extra_id}"), true));
    }
  }
  probe.set_epoch(DatabaseId::new(1), 2);
  probe.reset_counters();

  let attrdef_oid = u32::try_from(before_db2[0]).expect("u32 oid");
  let attr_spec = relation_in("pg_catalog", "pg_attrdef").expect("pg_attrdef");
  let mut attr_scan =
    VirtualSysTableScan::new(attr_spec, &probe, &ctx, Lookup::by_oid(attrdef_oid));
  let attr_rows = attr_scan.collect();
  assert_eq!(attr_rows.len(), 1);
  assert_eq!(
    probe.table_reads_for(2),
    0,
    "mutating db 1 must not invalidate db 2's cached OID map"
  );
  assert_eq!(probe.counters.table_by_oid_calls.get(), 1);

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

  let attr_spec = relation_in("pg_catalog", "pg_attrdef").expect("pg_attrdef");
  let mut low_scan =
    VirtualSysTableScan::new(attr_spec, &probe, &ctx, Lookup::by_oid(OID_START - 1));
  assert!(low_scan.collect().is_empty());
  assert_eq!(probe.counters.table_at_calls.get(), 0);
  assert_eq!(probe.counters.table_by_oid_calls.get(), 0);

  let trg_spec = relation_in("pg_catalog", "pg_trigger").expect("pg_trigger");
  let mut trg_scan = VirtualSysTableScan::new(trg_spec, &probe, &ctx, Lookup::by_oid(75_001));
  let trg_rows = trg_scan.collect();
  assert_eq!(trg_rows.len(), 1);
  assert_eq!(probe.counters.table_at_calls.get(), 0);
  assert_eq!(probe.counters.enum_at_calls.get(), 0);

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
