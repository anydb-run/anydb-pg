//! Command handler, slot failover and lease lifetime.

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, Tso};
use anydb_catalog::TableMeta;
use anydb_pg_proto::{PgOutputVersion, ReplHandlerSpi, ReplMsg, ReplOutcome, ReplStreamSpi};
use anydb_pg_repl::{
  ChangeBatch, Error, LsnTsoCodec, Origin, PgReplService, PgReplSink, PgReplStream, ReplBackend,
  ReplConfig, ReplWrite, Result, SlotState, SnapshotRecord, StreamSetup, StreamingMode, service_id,
  slot_id, slot_key, snapshot_key, system_id,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashMap;

type SafePointRecord = (Vec<u8>, u64, i64);

#[derive(Default)]
struct MockState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  safe_li: Vec<SafePointRecord>,
  del_safe_li: Vec<String>,
  barrier_map: HashMap<Vec<u8>, u64>,
  pending_delete_li: Vec<String>,
  hold_delete: bool,
  atomic_fail: bool,
  tso: u64,
}

#[derive(Clone, Default)]
struct MockBackend {
  inner: Rc<RefCell<MockState>>,
}

impl MockBackend {
  fn new() -> Self {
    Self::default()
  }

  fn set_tso(&self, ts: u64) {
    self.inner.borrow_mut().tso = ts;
  }

  fn stored(&self, key: &[u8]) -> Option<Vec<u8>> {
    self.inner.borrow().row_map.get(key).cloned()
  }

  fn safe_li(&self) -> Vec<SafePointRecord> {
    self.inner.borrow().safe_li.clone()
  }

  fn del_safe_li(&self) -> Vec<String> {
    self.inner.borrow().del_safe_li.clone()
  }

  fn barrier(&self, service_id: &str) -> Option<u64> {
    self
      .inner
      .borrow()
      .barrier_map
      .get(service_id.as_bytes())
      .copied()
  }

  fn hold_delete(&self) {
    self.inner.borrow_mut().hold_delete = true;
  }

  fn release_delete(&self) {
    let mut state = self.inner.borrow_mut();
    state.hold_delete = false;
    let pending_li = take(&mut state.pending_delete_li);
    for service_id in pending_li {
      state.barrier_map.remove(service_id.as_bytes());
    }
  }

  fn fail_next_atomic(&self) {
    self.inner.borrow_mut().atomic_fail = true;
  }
}

impl ReplBackend for MockBackend {
  fn keyspace_id(&self) -> u32 {
    3
  }

  fn cluster_id(&self) -> u64 {
    9
  }

  async fn current_tso(&self) -> Result<u64> {
    Ok(self.inner.borrow().tso)
  }

  async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    Ok(self.inner.borrow().row_map.get(key).cloned())
  }

  async fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
    self
      .inner
      .borrow_mut()
      .row_map
      .insert(key.to_vec(), value.to_vec());
    Ok(())
  }

  async fn compare_and_put(&self, key: &[u8], expected: Option<&[u8]>, new: &[u8]) -> Result<bool> {
    let mut state = self.inner.borrow_mut();
    if state.row_map.get(key).map(Vec::as_slice) != expected {
      return Ok(false);
    }
    state.row_map.insert(key.to_vec(), new.to_vec());
    Ok(true)
  }

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self.inner.borrow_mut().row_map.remove(key);
    Ok(())
  }

  async fn write_atomic(
    &self,
    guard_li: &[(Vec<u8>, Option<Vec<u8>>)],
    write_li: &[ReplWrite],
  ) -> Result<bool> {
    let mut state = self.inner.borrow_mut();
    if state.atomic_fail {
      state.atomic_fail = false;
      return Ok(false);
    }
    for (key, expected) in guard_li {
      if state.row_map.get(key) != expected.as_ref() {
        return Ok(false);
      }
    }
    for write in write_li {
      match write {
        ReplWrite::Put { key, value } => {
          state.row_map.insert(key.clone(), value.clone());
        }
        ReplWrite::Delete { key } => {
          state.row_map.remove(key);
        }
      }
    }
    Ok(true)
  }

  async fn poll(&mut self, _checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    Ok(None)
  }

  async fn table(&self, _phys_table_id: i64) -> Result<Option<TableMeta>> {
    Ok(None)
  }

  async fn schema_name(&self, _schema_id: u64) -> Result<String> {
    Ok("public".into())
  }

  async fn update_service_safe_point(
    &self,
    service_id: &str,
    safe_point: u64,
    ttl: i64,
  ) -> Result<()> {
    let mut state = self.inner.borrow_mut();
    state
      .safe_li
      .push((service_id.as_bytes().to_vec(), safe_point, ttl));
    state
      .barrier_map
      .insert(service_id.as_bytes().to_vec(), safe_point);
    Ok(())
  }

  async fn delete_service_safe_point(&self, service_id: &str) -> Result<()> {
    let mut state = self.inner.borrow_mut();
    state.del_safe_li.push(service_id.to_owned());
    if state.hold_delete {
      state.pending_delete_li.push(service_id.to_owned());
    } else {
      state.barrier_map.remove(service_id.as_bytes());
    }
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(None)
  }
}

fn config() -> ReplConfig {
  ReplConfig::new(OrgId::new(1), DatabaseId::new(1), "app")
}

fn session(can_replicate: bool) -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    tenant_name: "org".into(),
    db_id: SpiDatabaseId::new(1),
    db_name: "app".into(),
    principal_id: PrincipalId::new(1).expect("principal"),
    principal_name: "repl".into(),
    is_superuser: can_replicate,
    is_system: false,
    can_replicate,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

fn stream_setup() -> StreamSetup {
  StreamSetup {
    version: PgOutputVersion::V4,
    origin: Origin::None,
    publication_oid_li: None,
    binary: false,
    streaming: StreamingMode::Off,
    two_phase: false,
    logical_message: false,
    start_lsn: 0,
  }
}

#[test]
fn standby_status_persists_the_slot_and_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::try_new("slot_a", "pgoutput", 0).expect("valid slot state");
  slot
    .acknowledge(LsnTsoCodec::commit_lsn(200))
    .expect("confirmed");
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  let creation_gen = slot.creation_gen;
  let key = slot_key(1, 1, "slot_a");
  backend
    .inner
    .borrow_mut()
    .row_map
    .insert(key.clone(), slot.encode().expect("encode slot"));

  let mut stream = PgReplStream::new(backend.clone(), cfg, slot, stream_setup());
  let mut body = Vec::new();
  ReplMsg::StandbyStatusUpdate {
    write_lsn: 400,
    flush_lsn: 400,
    apply_lsn: 400,
    reply_time: 0,
    reply_requested: false,
  }
  .encode(&mut body)
  .expect("encode");
  runtime
    .block_on(async {
      let abort = AbortSource::new().token();
      stream.on_standby_status(&body, &abort).await
    })
    .expect("status");

  let stored = backend.stored(&key).expect("persisted slot");
  let decoded = SlotState::decode(&stored).expect("decode");
  assert_eq!(decoded.confirmed_commit_ts, 200);
  assert_eq!(decoded.confirmed_flush_lsn, 400);
  let safe_li = backend.safe_li();
  assert_eq!(safe_li.len(), 1);
  assert_eq!(
    safe_li[0].0,
    service_id(3, 1, 1, slot_id("slot_a"), creation_gen).into_bytes()
  );
  assert_eq!(safe_li[0].1, 199);
}

#[test]
fn handler_serves_identify_create_read_start_and_drop() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let session = session(true);
  let abort = AbortSource::new().token();

  runtime.block_on(async {
    service.assert_startup().await.expect("startup assert");
    let outcome = service
      .handle_command(&session, "IDENTIFY_SYSTEM", TimeoutBudget::empty(), &abort)
      .await
      .expect("identify");
    let ReplOutcome::RowSet { row_li, tag, .. } = outcome else {
      panic!("expected rows");
    };
    assert_eq!(tag, "IDENTIFY_SYSTEM");
    let system_raw = row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|value| *value)
      .expect("systemid");
    assert_eq!(
      String::from_utf8_lossy(system_raw),
      system_id(9, 3).to_string()
    );
    drop(row_li);

    let outcome = service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput \
         (SNAPSHOT 'export', TWO_PHASE)",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    let ReplOutcome::RowSet { row_li, .. } = outcome else {
      panic!("expected rows");
    };
    assert_eq!(row_li.len(), 1);
    drop(row_li);
    let key = slot_key(1, 1, "slot_a");
    let raw = backend.stored(&key).expect("slot stored");
    let slot = SlotState::decode(&raw).expect("decode slot");
    assert!(slot.two_phase);
    assert_eq!(slot.snapshot_ts, 1_000);
    let Err(err) = service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
    else {
      panic!("duplicate slot must fail");
    };
    assert_eq!(err.sqlstate, anydb_base::SQLSTATE_DUPLICATE_OBJECT);

    let outcome = service
      .handle_command(
        &session,
        "READ_REPLICATION_SLOT slot_a",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("read");
    assert!(matches!(&outcome, ReplOutcome::RowSet { .. }));
    drop(outcome);

    let outcome = service
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_a LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    stream.finish(&abort).await.expect("finish");
    drop(stream);

    let outcome = service
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_a",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop");
    assert!(matches!(outcome, ReplOutcome::Done { .. }));
    drop(outcome);
    assert!(backend.stored(&key).is_none());
  });
}

#[test]
fn restarted_stream_new_epoch_rejects_late_feedback() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut old_cfg = config();
  old_cfg.owner_id = 11;
  old_cfg.lease_ttl_ms = 1_000;
  let mut old_slot = SlotState::try_new("slot_a", "pgoutput", 0).expect("valid slot state");
  old_slot
    .acquire(old_cfg.owner_id, 100, old_cfg.lease_ttl_ms)
    .expect("acquire");
  let old_epoch = old_slot.lease_epoch;
  let key = slot_key(1, 1, "slot_a");
  backend
    .inner
    .borrow_mut()
    .row_map
    .insert(key.clone(), old_slot.encode().expect("encode slot"));
  let mut old_sink =
    PgReplSink::new(backend.clone(), old_cfg, old_slot, stream_setup()).expect("sink");
  old_sink.begin_txn(300, 299, false).expect("begin");
  old_sink.commit_txn(300).expect("commit");

  backend.set_tso(Tso::compose(1_100, 0).expect("tso").get());
  let mut new_cfg = config();
  new_cfg.owner_id = 22;
  new_cfg.lease_ttl_ms = 1_000;
  let mut service = PgReplService::new(backend.clone(), new_cfg);
  let session = session(true);
  let abort = AbortSource::new().token();
  let mut body = Vec::new();
  let flush_lsn = LsnTsoCodec::commit_lsn(300);
  ReplMsg::StandbyStatusUpdate {
    write_lsn: flush_lsn,
    flush_lsn,
    apply_lsn: flush_lsn,
    reply_time: 0,
    reply_requested: false,
  }
  .encode(&mut body)
  .expect("encode status");

  runtime.block_on(async {
    let outcome = service
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_a LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("restart");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    let restarted_raw = backend.stored(&key).expect("restarted slot");
    let restarted = SlotState::decode(&restarted_raw).expect("decode");
    assert_eq!(restarted.lease_epoch, old_epoch + 1);
    assert_eq!(restarted.lease_owner, 22);
    assert_eq!(restarted.confirmed_flush_lsn, 0);
    let safe_before = backend.safe_li();
    let result = old_sink.on_standby_status(&body).await;
    assert!(matches!(result, Err(Error::LeaseFenced(..))));
    assert_eq!(backend.stored(&key), Some(restarted_raw));
    assert_eq!(backend.safe_li(), safe_before);
    stream.finish(&abort).await.expect("finish");
  });
}

#[test]
fn handler_rejects_session_without_replication() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut service = PgReplService::new(backend, config());
  let abort = AbortSource::new().token();
  let denied = session(false);
  runtime.block_on(async {
    let Err(err) = service
      .handle_command(&denied, "IDENTIFY_SYSTEM", TimeoutBudget::empty(), &abort)
      .await
    else {
      panic!("missing REPLICATION attribute must fail");
    };
    assert_eq!(err.sqlstate, anydb_base::SQLSTATE_INSUFFICIENT_PRIVILEGE);
  });
}

#[test]
fn slot_created_on_one_core_starts_on_another() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut first_cfg = config();
  first_cfg.owner_id = 11;
  let mut second_cfg = config();
  second_cfg.owner_id = 22;
  let mut first = PgReplService::new(backend.clone(), first_cfg);
  let mut second = PgReplService::new(backend.clone(), second_cfg);
  let session = session(true);
  let abort = AbortSource::new().token();
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    let key = slot_key(1, 1, "slot_a");
    let raw = backend.stored(&key).expect("slot stored");
    let slot = SlotState::decode(&raw).expect("decode slot");
    // Creation owns epoch 1 but leaves the lease free for another core.
    assert_eq!(slot.lease_epoch, 1);
    assert_eq!(slot.lease_owner, 0);
    let snapshot_raw = backend
      .stored(&snapshot_key(1, 1, "slot_a"))
      .expect("snapshot stored");
    let snapshot = SnapshotRecord::decode(&snapshot_raw).expect("decode snapshot");
    assert_eq!(snapshot.owner_lease, 1);

    let outcome = second
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_a LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start on another core");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    stream.finish(&abort).await.expect("finish");
  });
}

#[test]
fn dropped_stream_releases_the_slot_lease() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let session = session(true);
  let abort = AbortSource::new().token();
  runtime.block_on(async {
    service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    let key = slot_key(1, 1, "slot_a");
    let outcome = service
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_a LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start");
    let ReplOutcome::Stream(stream) = outcome else {
      panic!("expected stream");
    };
    let acquired = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");
    assert_ne!(acquired.lease_owner, 0);
    drop(stream);
    for _ in 0..8 {
      hio::yield_now().await;
    }
    let released = SlotState::decode(&backend.stored(&key).expect("slot")).expect("decode");
    assert_eq!(released.lease_owner, 0);
  });
}

#[path = "service_test_suite/cleanup_and_name.rs"]
mod cleanup_and_name;
