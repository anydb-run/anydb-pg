//! Regression tests for RL9_04 single-pass usage_snapshot scans,
//! single tenant-discovery pass, static `join_wave`, and read-only purity.

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{OrgId, RawUsageDelta, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgModule, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_rel_sys::{PrincipalRow, TenantChildRow, UsageRollupRow};
use anydb_spi_kv::KvStore;
use anydb_spi_proto::ServerModule;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, SchemaId as SpiSchemaId, TenantId};
use anydb_usage::{
  GRANULARITY_LIFETIME, GRANULARITY_MONTH, HOUR_MS, SETTLE_GRACE_MS, SUBJECT_DB, SUBJECT_TENANT,
  SUBJECT_USER, UsageRow, UsageStore, UsageTarget, all_colocated_range, delta_to_usage_row,
  encode_usage_delta_row, encode_usage_rollup_row, month_of_hour, settleable_hour_from_ms,
  usage_delta_key, usage_rollup_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_ok(
  session: &mut EmbedSqlSession<ProbeStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("sql `{sql}` failed ({}): {}", diag.sqlstate, diag.message))?;
  match out_li.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => Ok(
      batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}

#[test]
fn rl9_04_joint_billing_query_uses_single_colocated_scan_and_single_tenant_discovery() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let sys_cfg = AnyDbConfig {
      keyspace: String::from("anydb_sys_rl904"),
      ..AnyDbConfig::default()
    };
    let pg_cfg = AnyDbConfig {
      keyspace: String::from("anydb_pg_rl904"),
      ..AnyDbConfig::default()
    };
    let sys_ks = support::resolve_keyspace(&cluster, &sys_cfg)?;
    let pg_ks = support::resolve_keyspace(&cluster, &pg_cfg)?;
    let pg_metric = Rc::new(ProbeMetric::default());
    let sys_metric = Rc::new(ProbeMetric::default());
    let pg_probe = ProbeStore::with_metric(cluster.scoped(pg_ks.clone()), Rc::clone(&pg_metric));
    let sys_probe = ProbeStore::with_metric(cluster.scoped(sys_ks.clone()), Rc::clone(&sys_metric));

    let engine = Rc::new(EngineCtx::from_backends_with_keyspace(
      pg_probe.clone(),
      pg_ks,
      sys_probe.clone(),
      sys_ks,
      &pg_cfg,
    )?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    let (org, db, alice) = engine
      .seed("root", "rl904_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), alice).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineId::PG);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let now_ms = anydb_base::now_ms();
    let now_hour = now_ms / HOUR_MS;
    let month = u64::from(month_of_hour(now_hour));
    let sealed_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS);
    let delta_hour = sealed_hour.saturating_sub(1);
    let org_raw = org.tenant_id;
    let db_raw = db.db_id.get();

    // Seed two child tenants so `tenant_id_li.len() > 1` exercises multi-tenant rollup scan.
    let mut txn = engine
      .rel_catalog()
      .begin(
        TenantId::ROOT,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    for (idx, child_id) in [5_101_u64, 5_102_u64].into_iter().enumerate() {
      TenantChildRow::put(
        &mut txn,
        &TenantChildRow {
          parent_id: TenantId::ROOT.get(),
          name: format!("child_{idx}"),
          child_id,
        },
      )
      .await?;
    }
    PrincipalRow::put(
      &mut txn,
      &PrincipalRow {
        principal_id: 888,
        tenant_id: org_raw,
        name: String::from("bob_rl904"),
        kind: 0,
        disabled: false,
        frozen: false,
        created_ms: 1,
        updated_ms: 1,
      },
    )
    .await?;
    txn.commit().await?;

    let delta_key = usage_delta_key(org_raw, SUBJECT_DB, db_raw, EngineId::PG.get(), delta_hour);
    let delta_row = delta_to_usage_row(
      org_raw,
      SUBJECT_DB,
      db_raw,
      EngineId::PG,
      delta_hour,
      RawUsageDelta::new(3, 2, 512),
    );
    let rollup_rows = vec![
      UsageRow::from_parts(target, &delta_key, &encode_usage_delta_row(&delta_row)?),
      UsageRow::from_parts(
        target,
        &usage_rollup_key(
          org_raw,
          SUBJECT_TENANT,
          org_raw,
          EngineId::PG.get(),
          GRANULARITY_LIFETIME,
          0,
        ),
        &encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org_raw,
          subject_kind: SUBJECT_TENANT,
          subject_id: org_raw,
          engine_id: EngineId::PG.get(),
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 5,
          byte_cnt: 8_192,
          req_cnt: 1,
          in_byte: now_hour,
          out_byte: 0,
        })?,
      ),
      UsageRow::from_parts(
        target,
        &usage_rollup_key(
          org_raw,
          SUBJECT_USER,
          888,
          EngineId::PG.get(),
          GRANULARITY_MONTH,
          month,
        ),
        &encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org_raw,
          subject_kind: SUBJECT_USER,
          subject_id: 888,
          engine_id: EngineId::PG.get(),
          granularity: GRANULARITY_MONTH,
          period_ts: month,
          obj_cnt: 0,
          byte_cnt: 0,
          req_cnt: 77,
          in_byte: 100,
          out_byte: 50,
        })?,
      ),
      UsageRow::from_parts(
        target,
        &usage_rollup_key(
          org_raw,
          SUBJECT_DB,
          db_raw,
          EngineId::PG.get(),
          GRANULARITY_LIFETIME,
          0,
        ),
        &encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org_raw,
          subject_kind: SUBJECT_DB,
          subject_id: db_raw,
          engine_id: EngineId::PG.get(),
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 4,
          byte_cnt: 2_048,
          req_cnt: now_hour,
          in_byte: 1,
          out_byte: u64::MAX,
        })?,
      ),
    ];
    store
      .write_target(target, &rollup_rows, budget, &abort)
      .await?;

    // Warm catalog caches before probing billing scan counts.
    let _ = exec_ok(&mut sess, "SELECT 1").await?;
    pg_metric.scan_range_li.borrow_mut().clear();
    sys_metric.scan_range_li.borrow_mut().clear();

    let rows = exec_ok(
      &mut sess,
      "SELECT \
         (SELECT count(*) FROM pg_stat_org_usage), \
         (SELECT read_row_cnt FROM pg_stat_user_usage WHERE user_name = 'bob_rl904'), \
         (SELECT data_bytes FROM pg_stat_database_usage LIMIT 1), \
         (SELECT count(*) FROM pg_billing_usage_hourly)",
    )
    .await?;
    assert_eq!(rows[0][1].as_deref(), Some("77"));
    assert_eq!(rows[0][2].as_deref(), Some("2048"));
    assert_eq!(rows[0][3].as_deref(), Some("1"));
    assert_eq!(
      rows[0][0].as_deref().and_then(|s| s.parse::<usize>().ok()),
      Some(3)
    );

    let full_range = all_colocated_range();
    let full_scan_cnt = pg_metric
      .scan_range_li
      .borrow()
      .iter()
      .filter(|(start, end)| {
        full_range.begin.as_key() == Some(start.as_slice())
          && full_range.end.as_key() == Some(end.as_slice())
      })
      .count();
    assert_eq!(
      full_scan_cnt, 1,
      "joint billing query must execute exactly 1 all_colocated_range scan, got {full_scan_cnt}"
    );

    // TenantChildRow (3 shards: root + 2 children) must be scanned once, not twice.
    let child_table_be = TenantChildRow::TABLE.get().to_be_bytes();
    let child_scan_cnt = sys_metric
      .scan_range_li
      .borrow()
      .iter()
      .filter(|(start, _)| start.windows(8).any(|w| w == child_table_be))
      .count();
    assert_eq!(
      child_scan_cnt, 3,
      "load_tenant_id_li must run once across org + user views (3 shard scans), got {child_scan_cnt}"
    );

    // Read-only hourly + summary query must not mutate `sealed` via `fold_sealed_hours`.
    let raw_delta = pg_probe
      .get(&delta_key, None, None)
      .await?
      .expect("delta row still present");
    let decoded = anydb_usage::decode_usage_delta_row(&raw_delta)?;
    assert!(!decoded.sealed);

    let _ = OrgId::new(org_raw);
    Ok(())
  })
}
