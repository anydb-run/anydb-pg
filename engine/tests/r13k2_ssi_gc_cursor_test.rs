//! Streaming cursor, shared page budget, corrupt descriptor and lease-epoch
//! reset tests for Infra-core SSI epoch GC (`r13k2` / `r13k3`).

mod support;

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, DatabaseId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId, TimeoutBudget,
  TimeoutCeiling, next_key,
};
use anydb_catalog::{
  Catalog, GcLease, NodeLease, SYS_META_OBJ, TableMeta, gc_lease_key, node_lease_key, obj_key,
  table_boundary, table_prefix_with,
};
use anydb_ddl::GcQueue;
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GcLeaseStamp, GetReq, KeyspaceCodec, KvClient, KvIdentity,
  KvResult, ReadMode, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx,
  auth::auth_lookup,
  instance::infra::{
    SSI_GC_TICK_PAGE_MAX, SsiGcCursor, gc_ssi_epoch_tick, gc_ssi_epoch_tick_with_page_max,
  },
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use anydb_store::{row_prefix, ssi_write_key};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type TraceEngineParts = (EngineCtx<TraceKvClient>, TraceKvClient, MockCluster);
type RawPair = (Vec<u8>, Vec<u8>);

/// Thin `KvClient` wrapper that records every `scan` request range.
#[derive(Clone)]
struct TraceKvClient {
  inner: MockTiKvClient,
  scan_log: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl TraceKvClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      scan_log: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn take_scan_begin_li(&self) -> Vec<Vec<u8>> {
    self.scan_log.borrow_mut().drain(..).collect()
  }
}

impl KvIdentity for TraceKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for TraceKvClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for TraceKvClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_log.borrow_mut().push(req.begin.clone());
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn setup_trace_engine() -> Result<TraceEngineParts, Box<dyn error::Error>> {
  let cfg = AnyDbConfig {
    node_id: Some(11),
    worker_core_cnt: 1,
    ..AnyDbConfig::default()
  };
  let cluster = MockCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let client = TraceKvClient::new(MockTiKvClient::new(cluster.clone(), codec));
  let engine = EngineCtx::from_backend(client.clone(), &cfg)?;
  Ok((engine, client, cluster))
}

async fn acquire_stamp(
  engine: &EngineCtx<TraceKvClient>,
  owner: LeaseOwnerId,
  prev_epoch: u64,
) -> Result<GcLeaseStamp, Box<dyn error::Error>> {
  let keyspace_id = engine.probe().keyspace.id().get();
  let lease = GcQueue::acquire_lease(
    engine.probe().kv,
    keyspace_id,
    owner,
    prev_epoch,
    60_000,
    TimeoutBudget::empty(),
  )
  .await?
  .ok_or("failed to acquire GC lease")?;
  Ok(GcLeaseStamp {
    keyspace_id,
    owner_id: lease.owner_id.get(),
    lease_epoch: lease.lease_epoch,
  })
}

async fn raw_get(
  client: &TraceKvClient,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let ts = client.tso().await?;
  let value_li = client
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?;
  Ok(value_li.into_iter().next().flatten())
}

async fn write_epoch_key(
  catalog: &Catalog<TraceKvClient>,
  phys_table_id: i64,
  handle_id: i64,
  epoch: u64,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut row = row_prefix(phys_table_id);
  row.extend_from_slice(&Handle::Int(handle_id).encode_handle());
  let key = ssi_write_key(phys_table_id, &row);
  catalog
    .put_raw(&key, &epoch.to_be_bytes(), TimeoutBudget::empty())
    .await?;
  Ok(key)
}

async fn template_table_meta(cfg: &AnyDbConfig) -> Result<TableMeta, Box<dyn error::Error>> {
  let (engine, _) = support::engine_parts(cfg)?;
  let engine = Rc::new(engine);
  let (org, db, role) = engine
    .seed("tmpl", "tmpl_db", "admin", TimeoutCeiling::default())
    .await?;
  let mut session = EmbedSqlSession::new(
    Rc::clone(&engine),
    auth_lookup(org.clone(), db.clone(), role).identity,
  );
  let abort = AbortSource::new();
  session
    .execute_simple(
      "CREATE TABLE tmpl_t (id int8 PRIMARY KEY)",
      TimeoutBudget::empty(),
      &abort.token(),
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let meta = {
    let dir = engine.probe().dir.borrow();
    dir
      .table(org.org_id, db.db_id, "tmpl_t")
      .ok_or("template table missing")?
      .meta
      .clone()
  };
  Ok(meta)
}

fn synthetic_meta(
  template: &TableMeta,
  table_id: u64,
  phys_table_id: i64,
  table_version: u64,
) -> Result<RawPair, Box<dyn error::Error>> {
  let mut meta = template.clone();
  meta.org_id = OrgId::new(1);
  meta.db_id = DatabaseId::new(1);
  meta.schema_id = SchemaId::new(1);
  meta.table_id = TableId::new(table_id);
  meta.phys_table_id = phys_table_id;
  meta.table_version = table_version;
  meta.pg_oid = u32::try_from(20_000 + table_id)?;
  meta.name = format!("t_{table_id}").into();
  let key = obj_key(1, 1, 1, table_id);
  let raw = meta.encode(table_version)?;
  Ok((key, raw))
}

#[test]
fn more_than_256_empty_tables_reclaims_tail_without_rescanning_head() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let template = template_table_meta(&AnyDbConfig::default()).await?;
    let (engine, client, _) = setup_trace_engine()?;
    let catalog = Catalog::new(client.clone())?;
    let empty_cnt = 260_u64;
    let tail_id = empty_cnt + 1;
    let tail_phys = 900_000_i64;
    for table_id in 1..=empty_cnt {
      let (key, raw) = synthetic_meta(&template, table_id, i64::try_from(100_000 + table_id)?, 1)?;
      catalog.put_raw(&key, &raw, TimeoutBudget::empty()).await?;
    }
    let (tail_key, tail_raw) = synthetic_meta(&template, tail_id, tail_phys, 1)?;
    catalog
      .put_raw(&tail_key, &tail_raw, TimeoutBudget::empty())
      .await?;
    let tail_ep_1 = write_epoch_key(&catalog, tail_phys, 1, 10).await?;
    let tail_ep_2 = write_epoch_key(&catalog, tail_phys, 2, 20).await?;

    let owner = LeaseOwnerId::new([1; 16]);
    let stamp = acquire_stamp(&engine, owner, 0).await?;
    let mut cursor = SsiGcCursor::default();
    let head = table_boundary(SYS_META_OBJ);

    client.take_scan_begin_li();
    let del_1 = gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut cursor).await?;
    let scans_1 = client.take_scan_begin_li();
    let catalog_scans_1: Vec<&Vec<u8>> = scans_1
      .iter()
      .filter(|key| key.starts_with(&head))
      .collect();
    assert_eq!(catalog_scans_1.len(), 1);
    assert_eq!(catalog_scans_1[0], &head);
    assert_eq!(del_1, 0);
    assert!(!cursor.catalog_cursor.is_empty());
    assert!(cursor.active.is_none());
    assert_eq!(
      cursor.catalog_cursor,
      next_key(&obj_key(1, 1, 1, u64::try_from(SSI_GC_TICK_PAGE_MAX - 1)?))
    );
    assert!(raw_get(&client, &tail_ep_1).await?.is_some());

    let del_2 = gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut cursor).await?;
    let scans_2 = client.take_scan_begin_li();
    let catalog_scans_2: Vec<&Vec<u8>> = scans_2
      .iter()
      .filter(|key| key.starts_with(&head))
      .collect();
    assert_eq!(catalog_scans_2.len(), 1);
    assert!(
      catalog_scans_2[0].as_slice() > head.as_slice(),
      "second tick must resume past the catalog head instead of rescanning"
    );
    assert_eq!(del_2, 2);
    assert!(cursor.catalog_cursor.is_empty());
    assert!(cursor.active.is_none());
    assert!(raw_get(&client, &tail_ep_1).await?.is_none());
    assert!(raw_get(&client, &tail_ep_2).await?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn single_large_table_spans_ticks_without_rescanning() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let template = template_table_meta(&AnyDbConfig::default()).await?;
    let (engine, client, _) = setup_trace_engine()?;
    let catalog = Catalog::new(client.clone())?;
    let phys_id = 777_001_i64;
    let (t_key, t_raw) = synthetic_meta(&template, 1, phys_id, 1)?;
    catalog
      .put_raw(&t_key, &t_raw, TimeoutBudget::empty())
      .await?;

    let total_keys = 550_i64;
    let mut epoch_key_li = Vec::with_capacity(usize::try_from(total_keys)?);
    for id in 1..=total_keys {
      let key = write_epoch_key(&catalog, phys_id, id, u64::try_from(id)?).await?;
      epoch_key_li.push(key);
    }

    let owner = LeaseOwnerId::new([2; 16]);
    let stamp = acquire_stamp(&engine, owner, 0).await?;
    let mut cursor = SsiGcCursor::default();
    let head = table_boundary(SYS_META_OBJ);

    // Tick 1: 1 catalog page + 1 epoch page (256 keys).
    client.take_scan_begin_li();
    let del_1 =
      gc_ssi_epoch_tick_with_page_max(&engine, stamp, TimeoutBudget::empty(), 2, &mut cursor)
        .await?;
    let scans_1 = client.take_scan_begin_li();
    assert_eq!(del_1, 256);
    assert!(cursor.active.is_some());
    let paused_epoch = cursor
      .active
      .as_ref()
      .ok_or("active cursor must persist")?
      .epoch_cursor
      .clone();
    assert!(!paused_epoch.is_empty());
    assert_eq!(
      scans_1.iter().filter(|key| key.starts_with(&head)).count(),
      1
    );

    // Tick 2: resumes active table directly with 0 catalog scans and deletes the rest (256 + 38).
    let del_2 =
      gc_ssi_epoch_tick_with_page_max(&engine, stamp, TimeoutBudget::empty(), 2, &mut cursor)
        .await?;
    let scans_2 = client.take_scan_begin_li();
    assert_eq!(del_2, 294);
    assert!(cursor.active.is_none());
    assert_eq!(
      scans_2.iter().filter(|key| key.starts_with(&head)).count(),
      0
    );
    let phys_prefix = table_boundary(phys_id);
    let epoch_scans_2: Vec<&Vec<u8>> = scans_2
      .iter()
      .filter(|key| key.starts_with(&phys_prefix))
      .collect();
    assert_eq!(epoch_scans_2[0], &paused_epoch);

    for key in &epoch_key_li {
      assert!(raw_get(&client, key).await?.is_none());
    }

    // Tick 3: checks catalog EOF starting at next_key(t_key), then wraps to head.
    let del_3 =
      gc_ssi_epoch_tick_with_page_max(&engine, stamp, TimeoutBudget::empty(), 2, &mut cursor)
        .await?;
    let scans_3 = client.take_scan_begin_li();
    assert_eq!(del_3, 0);
    assert!(cursor.catalog_cursor.is_empty());
    assert!(cursor.active.is_none());
    let catalog_scans_3: Vec<&Vec<u8>> = scans_3
      .iter()
      .filter(|key| key.starts_with(&head))
      .collect();
    assert_eq!(catalog_scans_3.len(), 1);
    assert_eq!(catalog_scans_3[0], &next_key(&t_key));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn corrupt_descriptor_invalid_key_and_empty_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let template = template_table_meta(&AnyDbConfig::default()).await?;
    let (engine, client, _) = setup_trace_engine()?;
    let catalog = Catalog::new(client.clone())?;
    let owner = LeaseOwnerId::new([3; 16]);
    let stamp = acquire_stamp(&engine, owner, 0).await?;

    // Legal empty catalog returns Ok(0) without advancing cursor.
    let mut empty_cursor = SsiGcCursor::default();
    let del_empty =
      gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut empty_cursor).await?;
    assert_eq!(del_empty, 0);
    assert!(empty_cursor.catalog_cursor.is_empty());
    assert!(empty_cursor.active.is_none());

    // Truncated TableMeta between table 1 (empty) and table 3 (dirty).
    let (k1, raw1) = synthetic_meta(&template, 1, 10_001, 1)?;
    let (k2, valid_raw2) = synthetic_meta(&template, 2, 10_002, 1)?;
    let (k3, raw3) = synthetic_meta(&template, 3, 10_003, 1)?;
    catalog.put_raw(&k1, &raw1, TimeoutBudget::empty()).await?;
    catalog
      .put_raw(&k2, &valid_raw2[..8], TimeoutBudget::empty())
      .await?;
    catalog.put_raw(&k3, &raw3, TimeoutBudget::empty()).await?;
    let ep2 = write_epoch_key(&catalog, 10_002, 1, 11).await?;
    let ep3 = write_epoch_key(&catalog, 10_003, 1, 12).await?;

    let mut cursor = SsiGcCursor::default();
    let err_1 = gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut cursor)
      .await
      .expect_err("truncated TableMeta must abort SSI GC");
    assert!(err_1.to_string().contains("obj=(1,1,1,2)"));
    assert_eq!(cursor.catalog_cursor, next_key(&k1));
    assert!(cursor.active.is_none());
    let frozen_cursor = cursor.clone();
    let err_2 = gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut cursor)
      .await
      .expect_err("repeated tick on corrupt TableMeta must still fail");
    assert!(err_2.to_string().contains("obj=(1,1,1,2)"));
    assert_eq!(cursor, frozen_cursor);
    assert!(raw_get(&client, &ep2).await?.is_some());
    assert!(raw_get(&client, &ep3).await?.is_some());

    // Repair table 2 descriptor and verify resume from the exact same position.
    catalog
      .put_raw(&k2, &valid_raw2, TimeoutBudget::empty())
      .await?;
    client.take_scan_begin_li();
    let del_repaired =
      gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut cursor).await?;
    let scans = client.take_scan_begin_li();
    let head = table_boundary(SYS_META_OBJ);
    let catalog_scans: Vec<&Vec<u8>> = scans.iter().filter(|key| key.starts_with(&head)).collect();
    assert_eq!(catalog_scans[0], &next_key(&k1));
    assert_eq!(del_repaired, 2);
    assert!(cursor.catalog_cursor.is_empty());
    assert!(raw_get(&client, &ep2).await?.is_none());
    assert!(raw_get(&client, &ep3).await?.is_none());

    // Invalid SYS_META_OBJ key format sorting before valid tables must abort
    // without advancing cursor or deleting later epoch keys.
    let mut bad_key = table_prefix_with(SYS_META_OBJ, 7);
    bad_key.extend_from_slice(&[0x00; 7]);
    catalog
      .put_raw(&bad_key, &raw1, TimeoutBudget::empty())
      .await?;
    let ep3_again = write_epoch_key(&catalog, 10_003, 2, 13).await?;
    let mut bad_cursor = SsiGcCursor::default();
    let err_bad = gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut bad_cursor)
      .await
      .expect_err("malformed SYS_META_OBJ key must abort SSI GC");
    assert!(err_bad.to_string().contains("malformed SYS_META_OBJ key"));
    assert!(bad_cursor.catalog_cursor.is_empty());
    assert!(bad_cursor.active.is_none());
    assert!(raw_get(&client, &ep3_again).await?.is_some());

    // Delete malformed key and confirm recovery cleans remaining epoch key.
    catalog
      .delete_raw_li(&[bad_key], TimeoutBudget::empty())
      .await?;
    let del_after_fix =
      gc_ssi_epoch_tick(&engine, stamp, TimeoutBudget::empty(), &mut bad_cursor).await?;
    assert_eq!(del_after_fix, 1);
    assert!(raw_get(&client, &ep3_again).await?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lease_epoch_change_resets_cursor_and_spares_rebuilt_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let template = template_table_meta(&AnyDbConfig::default()).await?;
    let (engine, client, _) = setup_trace_engine()?;
    let catalog = Catalog::new(client.clone())?;
    let old_phys = 500_001_i64;
    let new_phys = 500_002_i64;
    let (k1, raw_old) = synthetic_meta(&template, 1, old_phys, 1)?;
    catalog
      .put_raw(&k1, &raw_old, TimeoutBudget::empty())
      .await?;
    let _old_ep = write_epoch_key(&catalog, old_phys, 1, 1).await?;

    let owner_a = LeaseOwnerId::new([4; 16]);
    let stamp_a = acquire_stamp(&engine, owner_a, 0).await?;
    let mut cursor = SsiGcCursor::default();
    // Pause after scanning the catalog page with page_max = 1 so cursor holds active = k1/old_phys.
    let del_1 =
      gc_ssi_epoch_tick_with_page_max(&engine, stamp_a, TimeoutBudget::empty(), 1, &mut cursor)
        .await?;
    assert_eq!(del_1, 0);
    assert_eq!(cursor.lease_epoch, stamp_a.lease_epoch);
    assert!(cursor.active.is_some());
    assert_eq!(
      cursor
        .active
        .as_ref()
        .ok_or("active cursor expected")?
        .phys_table_id,
      old_phys
    );

    // Replace table descriptor at the same key with a new physical table id and
    // pin an active snapshot before writing the new table's epoch key.
    let (_, raw_new) = synthetic_meta(&template, 1, new_phys, 2)?;
    catalog
      .put_raw(&k1, &raw_new, TimeoutBudget::empty())
      .await?;
    let pin_ts = client.tso().await?;
    let lease = NodeLease {
      node_id: NodeId::new(88).ok_or("invalid node id")?,
      owner_id: LeaseOwnerId::new([9; 16]),
      expire_ts_ms: u64::MAX,
      applied_control_ts: 0,
      oldest_active_start_ts: pin_ts,
    };
    catalog
      .put_raw(&node_lease_key(88), &lease.encode(), TimeoutBudget::empty())
      .await?;
    let new_ep = write_epoch_key(&catalog, new_phys, 1, 2).await?;

    // Simulate failover with a strictly higher GC lease epoch owned by owner_b.
    let owner_b = LeaseOwnerId::new([5; 16]);
    let next_epoch = stamp_a.lease_epoch + 1;
    let lease_b = GcLease {
      owner_id: owner_b,
      lease_epoch: next_epoch,
      expire_ts_ms: u64::MAX,
    };
    catalog
      .put_raw(
        &gc_lease_key(stamp_a.keyspace_id),
        &lease_b.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let stamp_b = GcLeaseStamp {
      keyspace_id: stamp_a.keyspace_id,
      owner_id: owner_b.get(),
      lease_epoch: next_epoch,
    };
    client.take_scan_begin_li();
    let del_b = gc_ssi_epoch_tick(&engine, stamp_b, TimeoutBudget::empty(), &mut cursor).await?;
    let scans = client.take_scan_begin_li();
    assert_eq!(del_b, 0);
    assert_eq!(cursor.lease_epoch, stamp_b.lease_epoch);
    assert!(cursor.catalog_cursor.is_empty());
    assert!(cursor.active.is_none());
    let head = table_boundary(SYS_META_OBJ);
    let catalog_scans: Vec<&Vec<u8>> = scans.iter().filter(|key| key.starts_with(&head)).collect();
    assert_eq!(catalog_scans.len(), 1);
    assert_eq!(catalog_scans[0], &head);
    assert!(
      raw_get(&client, &new_ep).await?.is_some(),
      "epoch key of rebuilt table must not be deleted across lease epoch change"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
