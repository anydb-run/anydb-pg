use anydb_base::RawUsageDelta;
use anydb_rel_sys::{UsageDeltaRow, UsagePubRow, UsageRollupRow};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_usage::{
  GRANULARITY_LIFETIME, GRANULARITY_MONTH, HOUR_MS, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER,
  UsageRow, UsageStore, UsageTarget, delta_to_usage_row, encode_usage_delta_row, month_of_hour,
  usage_delta_key,
};

use super::*;

#[test]
fn r36p17_billing_views_load_materialized_and_hourly_sources() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(
        "billing_org",
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(plat_org.clone(), plat_db.clone(), plat_root)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let org_raw = plat_org.tenant_id;
    let db_raw = plat_db.db_id.get();
    let user_raw = 42_u64;

    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineId::PG);
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let hour = anydb_base::now_ms() / HOUR_MS;
    let month = u64::from(month_of_hour(hour));

    // Seed R03 hourly usage delta via KvUsageStore.
    let delta_row = delta_to_usage_row(
      org_raw,
      SUBJECT_USER,
      user_raw,
      EngineId::PG,
      hour,
      RawUsageDelta::new(3, 5, 4_096).with_io_byte(123, 45),
    );
    store
      .write_target(
        target,
        &[UsageRow::from_parts(
          target,
          &usage_delta_key(org_raw, SUBJECT_USER, user_raw, EngineId::PG.get(), hour),
          &encode_usage_delta_row(&delta_row)?,
        )],
        budget,
        &abort,
      )
      .await?;

    // Seed R03 `usage_rollup` & `usage_pub` rows into control-plane RelCatalog for SQL reads.
    let tid = TenantId::new(org_raw).ok_or("non-zero tenant")?;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        UsageRollupRow::TABLE,
      )
      .await?;
    UsageRollupRow::put(
      &mut txn,
      &UsageRollupRow {
        tenant_id: org_raw,
        subject_kind: SUBJECT_USER,
        subject_id: user_raw,
        engine_id: EngineId::PG.get(),
        granularity: GRANULARITY_MONTH,
        period_ts: month,
        obj_cnt: 5,
        byte_cnt: 1_024,
        req_cnt: 8,
        in_byte: 123,
        out_byte: 45,
      },
    )
    .await?;
    UsageRollupRow::put(
      &mut txn,
      &UsageRollupRow {
        tenant_id: org_raw,
        subject_kind: SUBJECT_DB,
        subject_id: db_raw,
        engine_id: EngineId::PG.get(),
        granularity: GRANULARITY_LIFETIME,
        period_ts: 0,
        obj_cnt: 2,
        byte_cnt: 1_200,
        req_cnt: 0,
        in_byte: 0,
        out_byte: 0,
      },
    )
    .await?;
    UsageRollupRow::put(
      &mut txn,
      &UsageRollupRow {
        tenant_id: org_raw,
        subject_kind: SUBJECT_TENANT,
        subject_id: org_raw,
        engine_id: EngineId::PG.get(),
        granularity: GRANULARITY_LIFETIME,
        period_ts: 0,
        obj_cnt: 2,
        byte_cnt: 2_340,
        req_cnt: 55,
        in_byte: 55,
        out_byte: 0,
      },
    )
    .await?;
    UsageDeltaRow::put(&mut txn, &delta_row).await?;
    UsagePubRow::put(
      &mut txn,
      &UsagePubRow {
        tenant_id: org_raw,
        period_ts: month,
        engine_id: EngineId::PG.get(),
        subject_kind: SUBJECT_USER,
        subject_id: user_raw,
        manifest: b"ok".to_vec(),
        detail: b"[]".to_vec(),
        published_ms: 1_700_000_000_000,
      },
    )
    .await?;
    txn.commit().await?;

    let rollup_rows = exec_ok(
      &mut sess,
      &format!(
        "SELECT subject_kind, subject_id, byte_cnt, req_cnt FROM anydb.usage_rollup \
         WHERE tenant_id = {org_raw} ORDER BY subject_kind, subject_id"
      ),
    )
    .await?;
    assert_eq!(rollup_rows.len(), 3);
    assert_eq!(rollup_rows[0][0].as_deref(), Some("1"));
    assert_eq!(rollup_rows[0][2].as_deref(), Some("1024"));

    let delta_rows = exec_ok(
      &mut sess,
      &format!(
        "SELECT subject_id, in_byte, out_byte FROM anydb.usage_delta WHERE tenant_id = {org_raw}"
      ),
    )
    .await?;
    assert_eq!(delta_rows.len(), 1);
    assert_eq!(delta_rows[0][1].as_deref(), Some("123"));

    let pub_rows = exec_ok(
      &mut sess,
      &format!("SELECT period_ts, subject_id FROM anydb.usage_pub WHERE tenant_id = {org_raw}"),
    )
    .await?;
    assert_eq!(pub_rows.len(), 1);

    // Usage static tables enforce ReadOnly write policy.
    expect_denied(&mut sess, "DELETE FROM anydb.usage_rollup").await?;
    expect_denied(&mut sess, "DELETE FROM anydb.usage_delta").await?;
    Ok(())
  })
}
