//! Raw usage counters, buckets and cross-org naming.

use anydb_base::{DatabaseId, OrgId, OwnedDatum};
use anydb_pg_sysview::{
  Lookup, MetaSource, UsageBucket, UsageCounter, UsageDbSummary, UsageOrgSummary, UsageSnapshot,
  UsageUserSummary, VirtualSysTableScan, relation_in,
};
use anydb_spi_tenant::CapMask;
use ihash::HashMap;

#[path = "common/scope_base.rs"]
mod scope_base;

use scope_base::{DatumExt, column, multi_db_source, org_admin_ctx, row_li_for};

#[test]
fn org_usage_consumes_materialized_summary_only() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    current_li: vec![
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 9_999_999,
        read_row_cnt: 999,
        write_row_cnt: 999,
        ..UsageCounter::default()
      },
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        storage_byte: 9_999_999,
        ..UsageCounter::default()
      },
    ],
    org_summary_li: vec![UsageOrgSummary {
      org_id: OrgId::new(1),
      db_cnt: 2,
      table_cnt: 2,
      data_byte: 2_500_000,
      meta_byte: 400_000,
      org_meta_byte: 100_000,
      read_row_cnt: 30,
      write_row_cnt: 7,
      ..UsageOrgSummary::default()
    }],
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
    OwnedDatum::Int8(2_500_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "data_bytes")],
    OwnedDatum::Int8(2_500_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "meta_bytes")],
    OwnedDatum::Int8(400_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "total_bytes")],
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
    db_summary_li: vec![
      UsageDbSummary {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        data_byte: 600_000,
        meta_byte: 400_000,
        ..UsageDbSummary::default()
      },
      UsageDbSummary {
        org_id: OrgId::new(2),
        db_id: DatabaseId::new(1),
        data_byte: 800_000,
        meta_byte: 200_000,
        ..UsageDbSummary::default()
      },
    ],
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
  let total = column("pg_catalog", "pg_billing_current", "total_bytes");
  let read_cnt = column("pg_catalog", "pg_billing_current", "read_row_cnt");
  let write_cnt = column("pg_catalog", "pg_billing_current", "write_row_cnt");
  assert_eq!(row_li[0][storage], OwnedDatum::Int8(600_000));
  assert_eq!(row_li[0][total], OwnedDatum::Int8(1_000_000));
  assert_eq!(row_li[0][read_cnt], OwnedDatum::Int8(7));
  assert_eq!(row_li[0][write_cnt], OwnedDatum::Int8(3));
}

#[test]
fn user_usage_month_hours_follow_calendar_month() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  for (now_ts, month_hours) in [(1_739_577_600_i64, 672_i64), (1_741_996_800_i64, 744_i64)] {
    ctx.now_ts = now_ts;
    ctx.usage = UsageSnapshot {
      user_summary_li: vec![UsageUserSummary {
        org_id: OrgId::new(1),
        user_id: 7,
        user_name: String::from("alice"),
        data_byte: 1_073_741_824,
        byte_hour: u128::from(1_073_741_824_u64) * u128::from(month_hours as u64),
        ..UsageUserSummary::default()
      }],
      ..UsageSnapshot::default()
    };
    let row = &row_li_for("pg_catalog", "pg_stat_user_usage", &source, &ctx)[0];
    let gib = &row[column("pg_catalog", "pg_stat_user_usage", "storage_gib_month")];
    let OwnedDatum::Float8(gib) = gib else {
      panic!("storage_gib_month must be float8");
    };
    assert!((gib - 1.0).abs() < 1e-12, "expected 1 GiB month, got {gib}");
  }
}

#[test]
fn billing_views_stream_one_row_chunks() {
  let source = multi_db_source();
  let now: i64 = 1_700_000_000;
  let day = now.div_euclid(86_400) * 86_400;
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 1_000_000,
      read_row_cnt: 7,
      write_row_cnt: 3,
      ..UsageCounter::default()
    }],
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
    ],
    ..UsageSnapshot::default()
  };
  for name in [
    "pg_stat_org_usage",
    "pg_stat_database_usage",
    "pg_billing_current",
    "pg_billing_usage_hourly",
    "pg_billing_usage_daily",
  ] {
    let spec = relation_in("pg_catalog", name).expect("billing view");
    let materialized = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none()).collect();
    let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
    let mut streamed = Vec::new();
    while let Some(chunk) = scan.next_chunk(1) {
      assert_eq!(chunk.len(), 1, "{name} emits one row per chunk");
      streamed.extend(chunk);
    }
    assert_eq!(streamed, materialized, "{name} preserves row order");
  }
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
  ctx.session = ctx.session.clone().with_cap_mask(CapMask::EMPTY);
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

#[test]
fn ex2_12_billing_calendar_boundaries_use_civil_date() {
  let source = multi_db_source();
  let mut ctx = org_admin_ctx();
  let byte_hour = 1_000_000_000_u128 * 696_u128;
  ctx.usage = UsageSnapshot {
    user_summary_li: vec![UsageUserSummary {
      org_id: OrgId::new(1),
      user_id: 7,
      user_name: String::from("alice"),
      byte_hour,
      ..UsageUserSummary::default()
    }],
    ..UsageSnapshot::default()
  };

  let period_col = column("pg_catalog", "pg_billing_current", "period_start");
  let gb_col = column("pg_catalog", "pg_stat_user_usage", "storage_gb_month");

  // Leap year Feb 29, 2024 (29 days = 696 hours, period_start = 2024-02-01 = Unix day 19_754).
  ctx.now_ts = 1_709_251_199;
  let leap_cur = row_li_for("pg_catalog", "pg_billing_current", &source, &ctx);
  assert_eq!(leap_cur[0][period_col], OwnedDatum::Date(19_754));
  let leap_user = row_li_for("pg_catalog", "pg_stat_user_usage", &source, &ctx);
  assert_eq!(leap_user[0][gb_col], OwnedDatum::Float8(1.0));

  // Non-leap Feb 15, 2023 (28 days = 672 hours, period_start = 2023-02-01 = Unix day 19_389).
  ctx.now_ts = 1_676_462_400;
  let nonleap_cur = row_li_for("pg_catalog", "pg_billing_current", &source, &ctx);
  assert_eq!(nonleap_cur[0][period_col], OwnedDatum::Date(19_389));
  let nonleap_user = row_li_for("pg_catalog", "pg_stat_user_usage", &source, &ctx);
  assert_eq!(nonleap_user[0][gb_col], OwnedDatum::Float8(696.0 / 672.0));

  // Year-end Dec 31, 2023 (31 days = 744 hours, period_start = 2023-12-01 = Unix day 19_692).
  ctx.now_ts = 1_704_067_199;
  let dec_cur = row_li_for("pg_catalog", "pg_billing_current", &source, &ctx);
  assert_eq!(dec_cur[0][period_col], OwnedDatum::Date(19_692));
  let dec_user = row_li_for("pg_catalog", "pg_stat_user_usage", &source, &ctx);
  assert_eq!(dec_user[0][gb_col], OwnedDatum::Float8(696.0 / 744.0));
}
