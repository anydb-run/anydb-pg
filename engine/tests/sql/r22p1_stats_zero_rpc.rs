//! End-to-end verification that warm `SYS_STATS` reads emit zero RPCs when the
//! node lease is live, while CDC `InvalidationKey::Stats` invalidations force
//! a reload and still surface corrupt payloads explicitly.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plan::stats::{AnalyzeColumnResp, AnalyzeResp, encode_sample};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::ProbeStore;

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn warm_stats_and_invalidation_zero_rpc_under_live_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, log) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let abort = AbortSource::new();
    session
      .execute_simple(
        "CREATE TABLE t (id int4 PRIMARY KEY, v int4)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    session
      .execute_simple(
        "CREATE INDEX idx_v ON t (v)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    session
      .execute_simple(
        "INSERT INTO t VALUES (1, 10), (2, 20)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;

    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "t")
      .map(|entry| entry.meta.clone())
      .ok_or("missing table t")?;
    let key = stats_key(org_id, db_id, meta.phys_table_id, TABLE_STAT_COL);
    let resp = AnalyzeResp {
      table_id: meta.phys_table_id,
      row_cnt: 2,
      column_li: vec![
        AnalyzeColumnResp {
          column_id: 1,
          row_cnt: 2,
          null_cnt: 0,
          ndv: 2,
          histogram: None,
          sketch: None,
          distribution: Default::default(),
          mcv_li: Vec::new(),
        },
        AnalyzeColumnResp {
          column_id: 2,
          row_cnt: 2,
          null_cnt: 0,
          ndv: 2,
          histogram: None,
          sketch: None,
          distribution: Default::default(),
          mcv_li: Vec::new(),
        },
      ],
    };
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    txn.put(
      &key,
      &encode_sample(resp.table_id, resp.row_cnt, &resp.column_li),
    )?;
    txn.commit().await?;

    engine.publish_node_lease(TimeoutBudget::empty()).await?;

    let sql = "SELECT COUNT(*) FROM t WHERE v > 5";
    log.stats_get_cnt.set(0);
    // Force invalidation between reading the snapshot and publishing its result.
    let reader = Rc::downgrade(&engine);
    log.on_stats_read.set(Some(Box::new(move || {
      reader
        .upgrade()
        .unwrap()
        .apply_runtime_invalidation(RuntimeInvalidation::from_key(
          InvalidationKey::Stats {
            org_id,
            db_id,
            phys_table_id: meta.phys_table_id,
          },
          Tso::new(99),
        ));
    })));
    session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    assert_eq!(log.stats_get_cnt.get(), 1);
    log.stats_get_cnt.set(0);
    // The invalidated cold read must not have repopulated the cache.
    session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    assert_eq!(
      log.stats_get_cnt.get(),
      1,
      "cold query loads SYS_STATS once"
    );

    let cached = engine.metadata_cache_stats();
    assert_eq!(cached.stats_len, 1);
    assert!(cached.stats_bytes > 0);
    // Repeated warm query under live lease emits zero internal_stats reads.
    log.stats_get_cnt.set(0);
    session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    assert_eq!(
      log.stats_get_cnt.get(),
      0,
      "warm query under live lease must not fetch SYS_STATS"
    );

    assert_eq!(
      engine.metadata_cache_stats().stats_bytes,
      cached.stats_bytes
    );

    // Overwriting SYS_STATS with corrupt bytes + CDC invalidation forces reload
    // and surfaces the decode error explicitly instead of serving stale cache.
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    txn.put(&key, b"CORRUPT_STATS_FRAME")?;
    txn.commit().await?;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Stats {
        org_id,
        db_id,
        phys_table_id: meta.phys_table_id,
      },
      Tso::new(100),
    ));
    let cleared = engine.metadata_cache_stats();
    assert_eq!((cleared.stats_len, cleared.stats_bytes), (0, 0));
    let err = session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .expect_err("corrupt SYS_STATS after invalidation must fail");
    assert!(
      err.message.contains("SYS_STATS"),
      "unexpected diagnostic: {} ({})",
      err.message,
      err.sqlstate
    );
    assert_eq!(log.stats_get_cnt.get(), 1, "invalidated table reloads once");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
