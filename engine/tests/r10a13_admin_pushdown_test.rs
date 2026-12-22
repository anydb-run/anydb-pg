//! Admin virtual-table predicate and LIMIT pushdown guards for r10a13.

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_admin_core::{
  AdminIdentity, OrgAdminSpi, UsageAdminSpi, UsageReading, UserAdminSpi, spi::DbCreateReq,
};
use anydb_base::{
  AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::KvStore;
use anydb_org::{DbEngine, DbInstall, DbRequest, InstallFuture, Result as OrgResult};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;

struct TestPgEngine;

impl DbEngine for TestPgEngine {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, verifier: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(verifier.to_vec()))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

fn platform_identity(org_id: OrgId) -> AdminIdentity {
  AdminIdentity {
    org_id,
    org_name: "sys".to_owned(),
    role_id: RoleId::new(1),
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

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
    let plane = engine.admin_plane();
    let plat = platform_identity(plat_org.org_id);
    let budget = TimeoutBudget::empty();
    let org_a = plane.org_ensure(&plat, 10, 101, budget).await?;
    let org_b = plane.org_ensure(&plat, 10, 202, budget).await?;
    let receipt_a = plane
      .db_create(DbCreateReq {
        identity: &plat,
        req: DbRequest {
          source: 10,
          binding: 101,
          namespace: 1,
          ticket: 9_101,
        },
        engine: &TestPgEngine,
        name: "app_a",
        verifier: b"SCRAM-SHA-256:a",
        budget,
      })
      .await?;
    let receipt_b = plane
      .db_create(DbCreateReq {
        identity: &plat,
        req: DbRequest {
          source: 10,
          binding: 202,
          namespace: 1,
          ticket: 9_202,
        },
        engine: &TestPgEngine,
        name: "app_b",
        verifier: b"SCRAM-SHA-256:b",
        budget,
      })
      .await?;
    let (extra_uid, _) = plane
      .user_create(&plat, Some(org_a), "alice_a", None, budget)
      .await?;
    let month = 202_503_u32;
    let mid_ms = 1_742_000_000_000_u64;
    let next_mid_ms = mid_ms + 31 * 86_400_000;
    let reading = |rows: u64| UsageReading::from_cumulative(mid_ms, rows, 0, 1_024);
    let next_reading =
      |rows: u64| UsageReading::from_cumulative(next_mid_ms, rows, 0, 1_024);
    let mut share_a = vec![
      (receipt_a.resource.user_id.get(), reading(100_000)),
      (extra_uid.get(), reading(200_000)),
    ];
    share_a.sort_by_key(|(uid, _)| *uid);
    plane
      .publish_database_usage(&plat, &receipt_a, month, &share_a, budget)
      .await?;
    plane
      .publish_database_usage(
        &plat,
        &receipt_b,
        month,
        &[(receipt_b.resource.user_id.get(), reading(300_000))],
        budget,
      )
      .await?;
    let mut other_month = vec![
      (receipt_a.resource.user_id.get(), next_reading(400_000)),
      (extra_uid.get(), next_reading(500_000)),
    ];
    other_month.sort_by_key(|(uid, _)| *uid);
    plane
      .publish_database_usage(&plat, &receipt_a, 202_504, &other_month, budget)
      .await?;
    for idx in 0..6_u64 {
      let binding = 300 + idx;
      plane.org_ensure(&plat, 10, binding, budget).await?;
      let receipt = plane
        .db_create(DbCreateReq {
          identity: &plat,
          req: DbRequest {
            source: 10,
            binding,
            namespace: 1,
            ticket: 9_300 + idx,
          },
          engine: &TestPgEngine,
          name: &format!("app_x{idx}"),
          verifier: b"SCRAM-SHA-256:x",
          budget,
        })
        .await?;
      for (target_month, as_of) in [(month, mid_ms), (202_504, next_mid_ms)] {
        let share = [(
          receipt.resource.user_id.get(),
          UsageReading::from_cumulative(as_of, 1_000 + idx, 0, 1_024),
        )];
        plane
          .publish_database_usage(&plat, &receipt, target_month, &share, budget)
          .await?;
      }
    }

    let plat_auth = auth_lookup(plat_org, plat_db, plat_root).identity.clone();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), plat_auth);
    let sql = format!(
      "SELECT org_id, month, user_id FROM anydb.usage WHERE org_id = {} AND month = {} AND user_id = {} LIMIT 1",
      org_a.get(),
      month,
      extra_uid.get()
    );
    let scan_before = metric.user_scan_req_cnt.get();
    let limit_before = metric.scan_limit_li.borrow().len();
    let rows = query(&mut sess, &sql)
      .await
      .map_err(|(state, msg)| format!("query failed ({state}): {msg}"))?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some(org_a.get().to_string().as_str()));
    assert_eq!(rows[0][1].as_deref(), Some(month.to_string().as_str()));
    assert_eq!(rows[0][2].as_deref(), Some(extra_uid.get().to_string().as_str()));
    let scan_delta = metric.user_scan_req_cnt.get() - scan_before;
    assert!(
      scan_delta <= 9,
      "usage point query must not fan out across other organizations or months: {scan_delta}"
    );
    let limit_li = metric.scan_limit_li.borrow();
    let new_limit_li = &limit_li[limit_before..];
    let capped_li: Vec<u32> = new_limit_li
      .iter()
      .copied()
      .filter(|&limit| limit <= 2)
      .collect();
    assert_eq!(
      capped_li,
      vec![2],
      "LIMIT 1 must issue exactly one prefix scan capped at target key + 1: {new_limit_li:?}"
    );
    let _ = (org_b, receipt_b);
    Ok(())
  })
}
