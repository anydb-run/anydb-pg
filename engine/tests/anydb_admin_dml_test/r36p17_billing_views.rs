use super::*;

#[test]
fn r36p17_billing_views_load_materialized_and_hourly_sources() -> TestResult {
  use anydb_base::RawUsageDelta;
  use anydb_usage::{
    DbSummary, HOUR_MS, MonthSummary, OrgSpaceSummary, RawUsageKey, UsageRow, UsageStore,
    UsageTarget, UserSpaceSummary, db_summary_key, encode_raw_delta, month_end_hour,
    month_of_hour, month_start_hour, org_summary_key, raw_hourly_key, user_summary_key,
  };

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client, _store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(
        DEFAULT_ORG,
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(plat_org.clone(), plat_db.clone(), plat_root).identity,
    );
    let org_raw = plat_org.org_id.get();
    let db_raw = plat_db.db_id.get();
    let user_row = exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.org_user (org_id, name) VALUES ({org_raw}, 'usage_owner') RETURNING user_id"
      ),
    )
    .await?;
    let user_raw: u64 = user_row[0][0].as_ref().expect("user_id").parse()?;

    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let now_ms = anydb_base::now_ms();
    let hour = now_ms / HOUR_MS;
    let month = month_of_hour(hour);
    let month_hour = month_end_hour(month) - month_start_hour(month);
    let gib = 1_073_741_824_u64;

    let space = UserSpaceSummary {
      as_of_hour: hour,
      db_cnt: 1,
      table_cnt: 2,
      data_byte: gib,
      ..UserSpaceSummary::default()
    };
    let month_summary = MonthSummary {
      settled_until_hour: hour,
      read_byte: 123,
      settled_byte_hour: u128::from(gib) * u128::from(month_hour),
      ..MonthSummary::default()
    };
    let org_space = OrgSpaceSummary {
      as_of_hour: hour,
      db_cnt: 1,
      table_cnt: 2,
      data_byte: 2_000,
      meta_byte: 300,
      org_meta_byte: 40,
      ..OrgSpaceSummary::default()
    };
    let org_month = MonthSummary {
      settled_until_hour: hour,
      read_byte: 55,
      ..MonthSummary::default()
    };
    let db_summary = DbSummary {
      owner_user_id: user_raw,
      as_of_hour: hour,
      data_byte: 1_000,
      meta_byte: 200,
      table_cnt: 2,
      ..DbSummary::default()
    };
    let seed_rows = [
      UsageRow::from_parts(target, &user_summary_key(org_raw, user_raw, 0), &space.encode()),
      UsageRow::from_parts(
        target,
        &user_summary_key(org_raw, user_raw, month),
        &month_summary.encode(),
      ),
      UsageRow::from_parts(target, &org_summary_key(org_raw, 0), &org_space.encode()),
      UsageRow::from_parts(target, &org_summary_key(org_raw, month), &org_month.encode()),
      UsageRow::from_parts(target, &db_summary_key(org_raw, db_raw), &db_summary.encode()),
    ];
    store
      .write_target(target, &seed_rows, budget, &abort)
      .await?;
    let raw_key = raw_hourly_key(&RawUsageKey {
      hour,
      org_id: org_raw,
      db_id: db_raw,
      user_id: user_raw,
      node_id: 1,
      boot_epoch: 1,
    });
    let raw_rows = [UsageRow::from_parts(
      target,
      raw_key.as_slice(),
      &encode_raw_delta(RawUsageDelta::new(5, 6, 700).with_io_byte(111, 222)),
    )];
    store
      .write_target(target, &raw_rows, budget, &abort)
      .await?;

    let user_rows = exec_ok(
      &mut sess,
      &format!(
        "SELECT data_bytes, read_bytes, storage_gib_month FROM pg_stat_user_usage \
         WHERE org_id = {org_raw} AND user_id = {user_raw}"
      ),
    )
    .await?;
    assert_eq!(user_rows.len(), 1);
    assert_eq!(user_rows[0][0].as_deref(), Some("1073741824"));
    assert_eq!(user_rows[0][1].as_deref(), Some("123"));
    let gib_month: f64 = user_rows[0][2].as_deref().unwrap_or("0").parse()?;
    assert!((gib_month - 1.0).abs() < 1e-9, "gib_month={gib_month}");

    let org_rows = exec_ok(
      &mut sess,
      &format!(
        "SELECT data_bytes, meta_bytes, org_meta_bytes, total_bytes, read_bytes \
         FROM pg_stat_org_usage WHERE org_id = {org_raw}"
      ),
    )
    .await?;
    assert_eq!(org_rows.len(), 1);
    assert_eq!(org_rows[0][0].as_deref(), Some("2000"));
    assert_eq!(org_rows[0][1].as_deref(), Some("300"));
    assert_eq!(org_rows[0][2].as_deref(), Some("40"));
    assert_eq!(org_rows[0][3].as_deref(), Some("2340"));
    assert_eq!(org_rows[0][4].as_deref(), Some("55"));

    let current_rows = exec_ok(
      &mut sess,
      &format!(
        "SELECT storage_byte, data_bytes, meta_bytes, total_bytes FROM pg_billing_current \
         WHERE org_id = {org_raw} AND db_id = {db_raw}"
      ),
    )
    .await?;
    assert_eq!(current_rows.len(), 1);
    assert_eq!(current_rows[0][0].as_deref(), Some("1000"));
    assert_eq!(current_rows[0][1].as_deref(), Some("1000"));
    assert_eq!(current_rows[0][2].as_deref(), Some("200"));
    assert_eq!(current_rows[0][3].as_deref(), Some("1200"));

    let hourly_rows = exec_ok(
      &mut sess,
      &format!(
        "SELECT storage_byte, read_row_cnt, write_row_cnt FROM pg_billing_usage_hourly \
         WHERE org_id = {org_raw} AND db_id = {db_raw}"
      ),
    )
    .await?;
    assert_eq!(hourly_rows.len(), 1);
    assert_eq!(hourly_rows[0][0].as_deref(), Some("700"));
    assert_eq!(hourly_rows[0][1].as_deref(), Some("5"));
    assert_eq!(hourly_rows[0][2].as_deref(), Some("6"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r36p27_hourly_snapshot_sees_sealed_raw_before_fold_and_summary_after() -> TestResult {
  use anydb_base::RawUsageDelta;
  use anydb_usage::{
    HOUR_MS, RawUsageKey, SETTLE_GRACE_MS, UsageRow, UsageStore, UsageTarget, encode_raw_delta,
    raw_hourly_key, settleable_hour_from_ms,
  };

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client, _store) = admin_provision_engine(&cluster)?;
    let (org, db, root) = engine
      .seed(
        DEFAULT_ORG,
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db.clone(), root).identity,
    );
    let now_ms = anydb_base::now_ms();
    let current_hour = now_ms / HOUR_MS;
    let sealed_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS);
    assert!(sealed_hour > 0, "wall clock must be past hour zero");
    let folded_hour = sealed_hour - 1;
    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let rows = [
      UsageRow::from_parts(
        target,
        &raw_hourly_key(&RawUsageKey {
          hour: folded_hour,
          org_id: org.org_id.get(),
          db_id: db.db_id.get(),
          user_id: 7,
          node_id: 1,
          boot_epoch: 1,
        }),
        &encode_raw_delta(RawUsageDelta::new(3, 4, 100).with_io_byte(50, 60)),
      ),
      UsageRow::from_parts(
        target,
        &raw_hourly_key(&RawUsageKey {
          hour: current_hour,
          org_id: org.org_id.get(),
          db_id: db.db_id.get(),
          user_id: 7,
          node_id: 1,
          boot_epoch: 1,
        }),
        &encode_raw_delta(RawUsageDelta::new(5, 6, 200).with_io_byte(70, 80)),
      ),
    ];
    store
      .write_target(target, &rows, budget, &abort)
      .await?;

    let hourly = exec_ok(
      &mut sess,
      &format!(
        "SELECT storage_byte, read_row_cnt, write_row_cnt FROM pg_billing_usage_hourly \
         WHERE org_id = {} AND db_id = {} ORDER BY bucket_start",
        org.org_id.get(),
        db.db_id.get()
      ),
    )
    .await?;
    assert_eq!(hourly.len(), 2, "sealed and unsealed raw hours must both load");
    assert_eq!(hourly[0][1].as_deref(), Some("3"));
    assert_eq!(hourly[0][2].as_deref(), Some("4"));
    assert_eq!(hourly[1][1].as_deref(), Some("5"));
    assert_eq!(hourly[1][2].as_deref(), Some("6"));

    let summary = exec_ok(
      &mut sess,
      &format!(
        "SELECT read_row_cnt, write_row_cnt, read_bytes, write_bytes \
         FROM pg_stat_org_usage WHERE org_id = {}",
        org.org_id.get()
      ),
    )
    .await?;
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0][0].as_deref(), Some("3"));
    assert_eq!(summary[0][1].as_deref(), Some("4"));
    assert_eq!(summary[0][2].as_deref(), Some("50"));
    assert_eq!(summary[0][3].as_deref(), Some("60"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
