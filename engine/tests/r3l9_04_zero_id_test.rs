//! Regression tests for `R3L9_04`: fail-closed rejection of zero tenant/role/org
//! identifiers (eliminating silent `TenantId::ROOT` / `SYSTEM_PRINCIPAL_ID`
//! fallbacks), `TenantChildRow::remove` error propagation on org rename, and
//! bounded-wave concurrent subtree scanning in `collect_subtree_tenant_shards`.

use std::{
  error,
  panic::{AssertUnwindSafe, catch_unwind},
  rc::Rc,
};

use anydb_base::{DatabaseId, OrgId, PgDiag, RoleId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::DatabaseMeta;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx,
  auth::{auth_lookup, session_identity, try_auth_lookup, try_session_identity},
  engine::PgRoleRecord,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_rel_sys::{TenantChildRow, TenantChildRowKey, TenantRow};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::Error as TenantErr;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, SchemaId as SpiSchemaId, TenantId};
use anydb_tenant::TenantMeta;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type Row = Vec<Option<Vec<u8>>>;
type TestResult = Result<(), Box<dyn error::Error>>;

fn diag_str(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Row>, Box<PgDiag>> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell(rows: &[Row], row: usize, col: usize) -> String {
  rows[row][col].as_deref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

async fn setup_probe(
  db_name: &str,
) -> Result<
  (
    ProbeStore,
    Rc<ProbeMetric>,
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    Rc<EngineCtx<ProbeStore>>,
    (TenantMeta, DatabaseMeta, PgRoleRecord),
    EmbedSqlSession<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (probe, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(probe.clone(), keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let handle = instance.engine_handle();
  let (org, db, role) = handle
    .seed("r3l9_04_org", db_name, "alice", TimeoutCeiling::default())
    .await?;
  let sess = EmbedSqlSession::new(
    Rc::clone(&handle),
    auth_lookup(org.clone(), db.clone(), role.clone()).identity,
  );
  Ok((probe, metric, instance, handle, (org, db, role), sess))
}

#[test]
fn r3l9_04_zero_tenant_role_and_org_ids_fail_closed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, handle, (org, db, role), _sess) =
      setup_probe("r3l9_04_auth_db").await?;

    // 1. Auth identity helpers must reject zero tenant_id and zero role_id.
    let mut zero_tenant = org.clone();
    zero_tenant.tenant_id = 0;
    assert!(matches!(
      try_session_identity(&zero_tenant, &db, &role),
      Err(TenantErr::InvalidCredential)
    ));
    assert!(matches!(
      try_auth_lookup(zero_tenant.clone(), db.clone(), role.clone()),
      Err(TenantErr::InvalidCredential)
    ));
    let zero_tenant_panic = catch_unwind(AssertUnwindSafe(|| {
      session_identity(&zero_tenant, &db, &role)
    }));
    assert!(
      zero_tenant_panic.is_err(),
      "session_identity must panic rather than falling back to TenantId::ROOT"
    );

    let mut zero_role = role.clone();
    zero_role.role_id = RoleId::default();
    assert!(matches!(
      try_session_identity(&org, &db, &zero_role),
      Err(TenantErr::InvalidCredential)
    ));
    assert!(matches!(
      try_auth_lookup(org.clone(), db.clone(), zero_role.clone()),
      Err(TenantErr::InvalidCredential)
    ));
    let zero_role_panic =
      catch_unwind(AssertUnwindSafe(|| session_identity(&org, &db, &zero_role)));
    assert!(
      zero_role_panic.is_err(),
      "session_identity must panic rather than falling back to SYSTEM_PRINCIPAL_ID"
    );

    // 2. Lazy eviction plugin scope must fail closed on zero org_id.
    assert!(
      handle
        .try_plugin_scope(OrgId::new(0), DatabaseId::new(db.db_id.get()))
        .is_err()
    );
    let zero_scope_panic = catch_unwind(AssertUnwindSafe(|| {
      handle.plugin_scope(OrgId::new(0), DatabaseId::new(db.db_id.get()))
    }));
    assert!(
      zero_scope_panic.is_err(),
      "plugin_scope must panic rather than falling back to TenantId::ROOT"
    );

    // 3. Drop/retire recovery helpers must reject zero org_id with SQLSTATE 22023.
    let db_id = DatabaseId::new(db.db_id.get());
    let prep_err = handle
      .prepare_database_retire(OrgId::new(0), db_id, TimeoutBudget::empty())
      .await
      .expect_err("prepare_database_retire must reject zero org_id");
    assert_eq!(prep_err.sqlstate, "22023");

    let batch_err = handle
      .cleanup_database_retire_batch(OrgId::new(0), db_id, &[], TimeoutBudget::empty())
      .await
      .expect_err("cleanup_database_retire_batch must reject zero org_id");
    assert_eq!(batch_err.sqlstate, "22023");

    let recover_err = handle
      .recover_org_destroy(OrgId::new(0), TimeoutBudget::empty())
      .await
      .expect_err("recover_org_destroy must reject zero org_id");
    assert_eq!(recover_err.sqlstate, "22023");

    instance.shutdown().await?;
    Ok(())
  }))
}

#[test]
fn r3l9_04_org_rename_rejects_zero_parent_and_propagates_child_remove_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, metric, instance, handle, (org, _db, _role), _sess) =
      setup_probe("r3l9_04_rename_db").await?;

    let mut zero_parent_meta = org.clone();
    zero_parent_meta.name = String::from("r3l9_04_org_zero_parent");
    zero_parent_meta.parent_id = 0;
    assert!(
      handle.update_org(&zero_parent_meta).await.is_err(),
      "renaming an org with zero parent_id must fail explicitly"
    );

    // Inject a delete failure so `TenantChildRow::remove` aborts the rename
    // instead of being swallowed and creating duplicate child-index rows.
    let mut renamed = org.clone();
    renamed.name = String::from("r3l9_04_org_renamed");
    metric.fail_any_delete.set(true);
    let rename_res = handle.update_org(&renamed).await;
    metric.fail_any_delete.set(false);
    assert!(
      rename_res.is_err(),
      "update_org rename must propagate TenantChildRow::remove failure"
    );

    let parent_tid = TenantId::new(org.parent_id)
      .ok_or_else(|| format!("unexpected zero parent_id on seeded org: {}", org.parent_id))?;
    let txn = handle
      .rel_catalog()
      .begin(
        parent_tid,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    let old_edge = TenantChildRow::get(
      &txn,
      &TenantChildRowKey {
        parent_id: org.parent_id,
        name: org.name.clone(),
      },
    )
    .await?;
    let new_edge = TenantChildRow::get(
      &txn,
      &TenantChildRowKey {
        parent_id: org.parent_id,
        name: renamed.name.clone(),
      },
    )
    .await?;
    assert!(
      old_edge.is_some(),
      "original TenantChildRow edge must remain intact when remove fails"
    );
    assert!(
      new_edge.is_none(),
      "new TenantChildRow edge must not be inserted when remove fails"
    );

    instance.shutdown().await?;
    Ok(())
  }))
}

#[test]
fn r3l9_04_subtree_scan_waves_complete_and_reject_zero_child_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, handle, (org, _db, _role), mut sess) =
      setup_probe("r3l9_04_scan_db").await?;

    let mut base_ancestors = org.ancestor_li.clone();
    base_ancestors.push(org.tenant_id);
    let child_depth = u8::try_from(base_ancestors.len()).unwrap_or(2);

    // Seed 36 direct children (> SUBTREE_SCAN_WAVE = 32) and 4 grandchildren
    // to exercise multi-wave bounded concurrent scanning across tree levels.
    let org_tid = TenantId::new(org.tenant_id).ok_or("seeded org must have non-zero tenant_id")?;
    let mut edge_txn = handle
      .rel_catalog()
      .begin(
        org_tid,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    for child_id in 6_001_u64..=6_036_u64 {
      let name = format!("wave_child_{child_id}");
      TenantChildRow::put(
        &mut edge_txn,
        &TenantChildRow {
          parent_id: org.tenant_id,
          name: name.clone(),
          child_id,
        },
      )
      .await?;

      let child_tid = TenantId::new(child_id).ok_or("non-zero child_id")?;
      let mut row_txn = handle
        .rel_catalog()
        .begin(
          child_tid,
          SpiDatabaseId::new(0),
          SpiSchemaId::new(0),
          TenantRow::TABLE,
        )
        .await?;
      TenantRow::put(
        &mut row_txn,
        &TenantRow {
          tenant_id: child_id,
          parent_id: org.tenant_id,
          depth: child_depth,
          ancestor_path: base_ancestors.clone(),
          name,
          engine_mask: 1,
          epoch: 1,
          created_ms: 1,
          updated_ms: 1,
          ..TenantRow::default()
        },
      )
      .await?;
      row_txn.commit().await?;
    }
    edge_txn.commit().await?;

    let parent_child_id = 6_001_u64;
    let parent_child_tid = TenantId::new(parent_child_id).ok_or("non-zero child_id")?;
    let mut grand_ancestors = base_ancestors;
    grand_ancestors.push(parent_child_id);
    let grand_depth = u8::try_from(grand_ancestors.len()).unwrap_or(3);
    let mut grand_edge_txn = handle
      .rel_catalog()
      .begin(
        parent_child_tid,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    for grand_id in 6_101_u64..=6_104_u64 {
      let name = format!("wave_grand_{grand_id}");
      TenantChildRow::put(
        &mut grand_edge_txn,
        &TenantChildRow {
          parent_id: parent_child_id,
          name: name.clone(),
          child_id: grand_id,
        },
      )
      .await?;

      let grand_tid = TenantId::new(grand_id).ok_or("non-zero grand_id")?;
      let mut row_txn = handle
        .rel_catalog()
        .begin(
          grand_tid,
          SpiDatabaseId::new(0),
          SpiSchemaId::new(0),
          TenantRow::TABLE,
        )
        .await?;
      TenantRow::put(
        &mut row_txn,
        &TenantRow {
          tenant_id: grand_id,
          parent_id: parent_child_id,
          depth: grand_depth,
          ancestor_path: grand_ancestors.clone(),
          name,
          engine_mask: 1,
          epoch: 1,
          created_ms: 1,
          updated_ms: 1,
          ..TenantRow::default()
        },
      )
      .await?;
      row_txn.commit().await?;
    }
    grand_edge_txn.commit().await?;

    let rows = exec(
      &mut sess,
      "SELECT tenant_id FROM anydb.tenant ORDER BY tenant_id;",
    )
    .await
    .map_err(diag_str)?;
    let mut seen_li: Vec<u64> = Vec::with_capacity(rows.len());
    for row_idx in 0..rows.len() {
      let id: u64 = cell(&rows, row_idx, 0).parse()?;
      seen_li.push(id);
    }
    seen_li.sort_unstable();
    assert_eq!(
      seen_li.len(),
      41,
      "expected root org + 36 children + 4 grandchildren"
    );
    assert!(seen_li.contains(&org.tenant_id));
    for child_id in 6_001_u64..=6_036_u64 {
      assert!(seen_li.contains(&child_id));
    }
    for grand_id in 6_101_u64..=6_104_u64 {
      assert!(seen_li.contains(&grand_id));
    }

    // Inject a corrupt `TenantChildRow` with `child_id == 0` and verify the
    // subtree scan fails closed instead of falling back to `TenantId::ROOT`.
    let mut corrupt_txn = handle
      .rel_catalog()
      .begin(
        org_tid,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    TenantChildRow::put(
      &mut corrupt_txn,
      &TenantChildRow {
        parent_id: org.tenant_id,
        name: String::from("corrupt_zero_child"),
        child_id: 0,
      },
    )
    .await?;
    corrupt_txn.commit().await?;

    let corrupt_err = exec(
      &mut sess,
      "SELECT tenant_id FROM anydb.tenant ORDER BY tenant_id;",
    )
    .await
    .expect_err("corrupt zero child_id must fail subtree tenant scan");
    assert_eq!(corrupt_err.sqlstate, "22023");

    instance.shutdown().await?;
    Ok(())
  }))
}
