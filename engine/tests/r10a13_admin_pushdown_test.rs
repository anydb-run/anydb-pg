//! Static-table predicate and LIMIT pushdown guards for R14 `anydb.*` tables.

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_rel_sys::UsageRollupRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn query<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out.into_iter().next() {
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
fn usage_point_query_scans_only_target_key_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let pg_cfg = AnyDbConfig::default();
    let sys_cfg = AnyDbConfig {
      keyspace: String::from("anydb_sys"),
      ..AnyDbConfig::default()
    };
    let pg_ks = support::resolve_keyspace(&cluster, &pg_cfg)?;
    let sys_ks = support::resolve_keyspace(&cluster, &sys_cfg)?;
    let metric = Rc::new(ProbeMetric::default());
    let pg_store = ProbeStore::with_metric(cluster.scoped(pg_ks.clone()), Rc::clone(&metric));
    let sys_store = ProbeStore::with_metric(cluster.scoped(sys_ks.clone()), Rc::clone(&metric));
    let engine = Rc::new(EngineCtx::from_backends_with_keyspace(
      pg_store, pg_ks, sys_store, sys_ks, &pg_cfg,
    )?);
    let (plat_org, plat_db, plat_root) = engine
      .seed(
        "platform_sys",
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;

    // Populate `usage_rollup` across multiple tenants and subjects.
    let target_tenant = TenantId::new(plat_org.tenant_id).ok_or("root tenant")?;
    let mut txn = engine
      .rel_catalog()
      .begin(
        target_tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        UsageRollupRow::TABLE,
      )
      .await?;
    for subject_id in [101_u64, 202, 303] {
      for period_ts in [202_503_u64, 202_504] {
        UsageRollupRow::put(
          &mut txn,
          &UsageRollupRow {
            tenant_id: target_tenant.get(),
            subject_kind: 1,
            subject_id,
            engine_id: EngineId::PG.get(),
            granularity: 2,
            period_ts,
            obj_cnt: 100,
            byte_cnt: 1_024,
            req_cnt: 10,
            in_byte: 512,
            out_byte: 512,
          },
        )
        .await?;
      }
    }
    txn.commit().await?;

    let plat_auth = try_auth_lookup(plat_org, plat_db, plat_root)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), plat_auth);
    let _ = query(&mut sess, "SELECT 1")
      .await
      .map_err(|(state, msg)| format!("warmup query failed ({state}): {msg}"))?;
    let sql = format!(
      "SELECT tenant_id, period_ts, subject_id FROM anydb.usage_rollup \
       WHERE tenant_id = {} AND period_ts = 202503 AND subject_id = 202 LIMIT 1",
      target_tenant.get(),
    );
    let scan_before = metric.user_scan_req_cnt.get();
    let limit_before = metric.scan_limit_li.borrow().len();
    let rows = query(&mut sess, &sql)
      .await
      .map_err(|(state, msg)| format!("query failed ({state}): {msg}"))?;
    assert_eq!(rows.len(), 1);
    assert_eq!(
      rows[0][0].as_deref(),
      Some(target_tenant.get().to_string().as_str())
    );
    assert_eq!(rows[0][1].as_deref(), Some("202503"));
    assert_eq!(rows[0][2].as_deref(), Some("202"));
    let scan_delta = metric.user_scan_req_cnt.get() - scan_before;
    assert!(
      scan_delta <= 4,
      "usage_rollup point query must stay bounded: {scan_delta}"
    );
    let limit_li = metric.scan_limit_li.borrow();
    let new_limit_li = &limit_li[limit_before..];
    assert!(
      !new_limit_li.is_empty(),
      "expected bounded scan limit on anydb.usage_rollup"
    );
    Ok(())
  })
}
