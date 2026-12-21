//! Raw usage counters, buckets and cross-org naming.

use anydb_base::{DatabaseId, OrgId, OwnedDatum};
use anydb_pg_sysview::{
  MetaSource, UsageBucket, UsageCounter, UsageOrgSummary, UsageSnapshot, UsageUserSummary,
};
use ihash::HashMap;

#[path = "common/scope_base.rs"]
mod scope_base;

use scope_base::{DatumExt, column, multi_db_source, org_admin_ctx, row_li_for};

#[test]
fn org_usage_aggregates_every_database() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    current_li: vec![
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 1_000_000,
        read_row_cnt: 10,
        write_row_cnt: 3,
        ..UsageCounter::default()
      },
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        storage_byte: 2_000_000,
        read_row_cnt: 20,
        write_row_cnt: 4,
        ..UsageCounter::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let row_li = row_li_for("pg_catalog", "pg_stat_org_usage", &source, &ctx);
  assert_eq!(row_li.len(), 1, "one row per org");
  let row = &row_li[0];
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "db_cnt")],
    OwnedDatum::Int8(2)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "table_cnt")],
    OwnedDatum::Int8(2)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "org_name")].as_text(),
    Some("org_a")
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "storage_byte")],
    OwnedDatum::Int8(3_000_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "read_row_cnt")],
    OwnedDatum::Int8(30)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "write_row_cnt")],
    OwnedDatum::Int8(7)
  );
}

#[test]
fn database_usage_and_stat_database_use_own_database_name() {
  let source = multi_db_source();
  let ctx = org_admin_ctx();
  let usage = row_li_for("pg_catalog", "pg_stat_database_usage", &source, &ctx);
  assert_eq!(usage.len(), 2);
  let name = column("pg_catalog", "pg_stat_database_usage", "db_name");
  assert_eq!(usage[0][name].as_text(), Some("alpha"));
  assert_eq!(usage[1][name].as_text(), Some("beta"));

  let stat = row_li_for("pg_catalog", "pg_stat_database", &source, &ctx);
  assert_eq!(stat.len(), 2);
  let datname = column("pg_catalog", "pg_stat_database", "datname");
  assert_eq!(stat[0][datname].as_text(), Some("alpha"));
  assert_eq!(stat[1][datname].as_text(), Some("beta"));
}

#[test]
fn hourly_and_daily_view_stream_every_visible_bucket() {
  let source = multi_db_source();
  let now: i64 = 1_700_000_000;
  let day = now.div_euclid(86_400) * 86_400;
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    bucket_li: vec![
      UsageBucket {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        bucket_start: day,
        storage_byte: 11,
        read_row_cnt: 1,
        write_row_cnt: 5,
        ..UsageBucket::default()
      },
      UsageBucket {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        bucket_start: day + 3_600,
        storage_byte: 12,
        read_row_cnt: 2,
        write_row_cnt: 6,
        ..UsageBucket::default()
      },
      UsageBucket {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        bucket_start: day,
        storage_byte: 21,
        read_row_cnt: 3,
        write_row_cnt: 7,
        ..UsageBucket::default()
      },
      UsageBucket {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        bucket_start: day + 3_600,
        storage_byte: 22,
        read_row_cnt: 4,
        write_row_cnt: 8,
        ..UsageBucket::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let hourly = row_li_for("pg_catalog", "pg_billing_usage_hourly", &source, &ctx);
  assert_eq!(hourly.len(), 4, "all hourly buckets, not just the first");
  let daily = row_li_for("pg_catalog", "pg_billing_usage_daily", &source, &ctx);
  assert_eq!(daily.len(), 2, "one daily aggregate per database");
  let storage = column("pg_catalog", "pg_billing_usage_daily", "storage_byte");
  let read_cnt = column("pg_catalog", "pg_billing_usage_daily", "read_row_cnt");
  let write_cnt = column("pg_catalog", "pg_billing_usage_daily", "write_row_cnt");
  assert_eq!(daily[0][storage], OwnedDatum::Int8(23));
  assert_eq!(daily[0][read_cnt], OwnedDatum::Int8(3));
  assert_eq!(daily[0][write_cnt], OwnedDatum::Int8(11));
  assert_eq!(daily[1][storage], OwnedDatum::Int8(43));
  assert_eq!(daily[1][read_cnt], OwnedDatum::Int8(7));
  assert_eq!(daily[1][write_cnt], OwnedDatum::Int8(15));
}

#[test]
fn current_view_reports_raw_counters_for_scoped_database() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    current_li: vec![
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 1_000_000,
        read_row_cnt: 7,
        write_row_cnt: 3,
        ..UsageCounter::default()
      },
      UsageCounter {
        org_id: OrgId::new(2),
        db_id: DatabaseId::new(1),
        storage_byte: 9_000_000,
        read_row_cnt: 90,
        write_row_cnt: 30,
        ..UsageCounter::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let row_li = row_li_for("pg_catalog", "pg_billing_current", &source, &ctx);
  assert_eq!(row_li.len(), 2);
  let storage = column("pg_catalog", "pg_billing_current", "storage_byte");
  let read_cnt = column("pg_catalog", "pg_billing_current", "read_row_cnt");
  let write_cnt = column("pg_catalog", "pg_billing_current", "write_row_cnt");
  assert_eq!(row_li[0][storage], OwnedDatum::Int8(1_000_000));
  assert_eq!(row_li[0][read_cnt], OwnedDatum::Int8(7));
  assert_eq!(row_li[0][write_cnt], OwnedDatum::Int8(3));
}

#[test]
fn org_name_map_names_another_org() {
  let mut org_name_map = HashMap::default();
  org_name_map.insert(2_u64, String::from("org_b"));
  let source = multi_db_source().with_org_name_map(org_name_map);
  assert_eq!(source.org_name(OrgId::new(2)).as_deref(), Some("org_b"));
  assert_eq!(source.org_name(OrgId::new(1)), None);
  assert_eq!(source.org_name(OrgId::new(3)), None);
}

#[test]
fn org_usage_consumes_materialized_summary() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    org_summary_li: vec![UsageOrgSummary {
      org_id: OrgId::new(1),
      db_cnt: 10_000,
      table_cnt: 20_000,
      obj_cnt: 30_000,
      data_byte: 1_000,
      meta_byte: 2_000,
      org_meta_byte: 3_000,
      read_row_cnt: 11,
      write_row_cnt: 12,
      read_byte: 13,
      write_byte: 14,
      ..UsageOrgSummary::default()
    }],
    ..UsageSnapshot::default()
  };
  let row = &row_li_for("pg_catalog", "pg_stat_org_usage", &source, &ctx)[0];
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "db_cnt")],
    OwnedDatum::Int8(10_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "data_bytes")],
    OwnedDatum::Int8(1_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "meta_bytes")],
    OwnedDatum::Int8(2_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "org_meta_bytes")],
    OwnedDatum::Int8(3_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "total_bytes")],
    OwnedDatum::Int8(6_000)
  );
}

#[test]
fn user_usage_hides_other_users_for_database_scope() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  ctx.session = ctx.session.clone().with_user_id(7);
  ctx.session = ctx.session.clone().with_scope(anydb_base::RoleScope::DatabaseScoped);
  ctx.usage = UsageSnapshot {
    user_summary_li: vec![
      UsageUserSummary {
        org_id: OrgId::new(1),
        user_id: 7,
        user_name: String::from("alice"),
        db_cnt: 1,
        data_byte: 100,
        meta_byte: 50,
        read_byte: 10,
        write_byte: 20,
        ..UsageUserSummary::default()
      },
      UsageUserSummary {
        org_id: OrgId::new(1),
        user_id: 8,
        user_name: String::from("bob"),
        ..UsageUserSummary::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let row_li = row_li_for("pg_catalog", "pg_stat_user_usage", &source, &ctx);
  assert_eq!(row_li.len(), 1);
  let row = &row_li[0];
  assert_eq!(
    row[column("pg_catalog", "pg_stat_user_usage", "user_id")],
    OwnedDatum::Int8(7)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_user_usage", "total_bytes")],
    OwnedDatum::Int8(150)
  );
}
