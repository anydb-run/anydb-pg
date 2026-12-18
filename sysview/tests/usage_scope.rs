//! Org billing counters, rollups and cross-org naming.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, SqlDecimal};
use anydb_pg_sysview::{MetaSource, UsageBucket, UsageCounter, UsageSnapshot};
use ihash::HashMap;

#[path = "common/scope_base.rs"]
mod scope_base;

use scope_base::{DatumExt, column, multi_db_source, org_admin_ctx, row_li_for};

fn numeric(value: &str) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::finite(value.parse().expect("numeric")))
}

#[test]
fn org_usage_aggregates_every_database() {
  let source = multi_db_source();
  let now = 1_700_000_000;
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    current_li: vec![
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 1_000_000,
        index_byte: 2_000,
        storage_byte_sec: 500,
        cpu_ms: 3_600_000.0,
        last_rollup_ts: now - 10,
        query_cnt: 5,
        ..UsageCounter::default()
      },
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        storage_byte: 2_000_000,
        index_byte: 4_000,
        storage_byte_sec: 700,
        cpu_ms: 1_800_000.0,
        last_rollup_ts: now - 10,
        query_cnt: 7,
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
    row[column("pg_catalog", "pg_stat_org_usage", "storage_bytes")],
    OwnedDatum::Int8(3_000_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_org_usage", "query_cnt")],
    OwnedDatum::Int8(12)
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
        storage_byte_sec: 11,
        cpu_ms: 1.0,
        ..UsageBucket::default()
      },
      UsageBucket {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        bucket_start: day + 3_600,
        storage_byte_sec: 12,
        cpu_ms: 2.0,
        ..UsageBucket::default()
      },
      UsageBucket {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        bucket_start: day,
        storage_byte_sec: 21,
        cpu_ms: 3.0,
        ..UsageBucket::default()
      },
      UsageBucket {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        bucket_start: day + 3_600,
        storage_byte_sec: 22,
        cpu_ms: 4.0,
        ..UsageBucket::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let hourly = row_li_for("pg_catalog", "pg_billing_usage_hourly", &source, &ctx);
  assert_eq!(hourly.len(), 4, "all hourly buckets, not just the first");
  let daily = row_li_for("pg_catalog", "pg_billing_usage_daily", &source, &ctx);
  assert_eq!(daily.len(), 2, "one daily aggregate per database");
  let byte_sec = column("pg_catalog", "pg_billing_usage_daily", "storage_byte_sec");
  assert_eq!(daily[0][byte_sec], numeric("23"));
  assert_eq!(daily[1][byte_sec], numeric("43"));
}

#[test]
fn current_view_uses_lazy_carry_forward_byte_second() {
  let source = multi_db_source();
  let now = 1_700_000_000;
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 1_000_000,
      storage_byte_sec: 500,
      last_rollup_ts: now - 10,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let row_li = row_li_for("pg_catalog", "pg_billing_current", &source, &ctx);
  let gb_month = column("pg_catalog", "pg_billing_current", "storage_gb_month");
  let expected = (500_u128 + 1_000_000_u128 * 10) as f64 / 2_592_000_000_000_000.0;
  let OwnedDatum::Float8(actual) = row_li[0][gb_month] else {
    panic!("expected float");
  };
  assert!((actual - expected).abs() < 1e-18, "{actual} vs {expected}");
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
