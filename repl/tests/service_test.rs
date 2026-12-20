//! Command handler, slot failover and lease lifetime.

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_catalog::TableMeta;
use anydb_engine_spi::SessionIdentity;
use anydb_pg_proto::{PgOutputVersion, ReplHandlerSpi, ReplMsg, ReplOutcome, ReplStreamSpi};
use anydb_pg_repl::{
  ChangeBatch, Error, LsnTsoCodec, Origin, PgReplService, PgReplSink, PgReplStream, ReplBackend,
  ReplConfig, ReplWrite, Result, SlotState, SnapshotRecord, StreamSetup, StreamingMode, service_id,
  slot_id, slot_key, snapshot_key, system_id,
};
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

  async fn table(&self, _phys_table_id: i64, _scope_id: Option<u64>) -> Result<Option<TableMeta>> {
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
    user_id: None,
    engine: EngineKind::Pg,
    org_id: OrgId::new(1),
    org_name: "org".into(),
    db_id: DatabaseId::new(1),
    db_name: "app".into(),
    role_id: RoleId::new(1),
    role_name: "repl".into(),
    scope: RoleScope::ClusterSuperuser,
    is_superuser: can_replicate,
    can_replicate,
    require_tls: false,
    org_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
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
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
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
    assert!(
      service
        .handle_command(
          &session,
          "CREATE_REPLICATION_SLOT \"slot_a\" LOGICAL pgoutput (SNAPSHOT 'export')",
          TimeoutBudget::empty(),
          &abort,
        )
        .await
        .is_err()
    );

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
  let mut old_slot = SlotState::new("slot_a", "pgoutput", 0);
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
  let mut old_sink = PgReplSink::new(backend.clone(), old_cfg, old_slot, stream_setup());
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
    assert!(
      service
        .handle_command(&denied, "IDENTIFY_SYSTEM", TimeoutBudget::empty(), &abort,)
        .await
        .is_err()
    );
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

#[test]
fn temp_slot_delete_keeps_safe_point_when_cas_loses() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let session = session(true);
  runtime.block_on(async {
    service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_t\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    assert!(service.has_temporary_slot());
    let key = slot_key(1, 1, "slot_t");
    // The guarded delete loses against a concurrent takeover: the slot row and
    // the new owner's PD safe point must both survive.
    backend.fail_next_atomic();
    service.cleanup().await;
    assert!(
      backend.stored(&key).is_some(),
      "slot must survive a lost CAS"
    );
    assert!(
      backend.del_safe_li().is_empty(),
      "a lost CAS must not drop the safe point"
    );
    // The failed delete is dropped from the connection list (the slot belongs
    // to the new owner now), so a later successful delete must still remove the
    // row and its safe point exactly once.
    service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_u\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create second");
    service.cleanup().await;
    assert!(backend.stored(&slot_key(1, 1, "slot_u")).is_none());
    assert!(backend.stored(&key).is_some());
    assert_eq!(backend.del_safe_li().len(), 1);
  });
}

#[test]
fn stale_cleanup_preserves_recreated_persistent_slot() {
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
  let key = slot_key(1, 1, "slot_x");
  let snapshot = snapshot_key(1, 1, "slot_x");
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_x\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create temporary");
    let old = SlotState::decode(&backend.stored(&key).expect("old slot")).expect("decode old");
    assert!(old.temporary);
    assert_eq!(old.session_id, 11);

    backend.set_tso(2_000);
    let outcome = second
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_x",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop temporary");
    drop(outcome);
    assert!(backend.stored(&key).is_none());

    backend.set_tso(3_000);
    let outcome = second
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_x\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("recreate persistent");
    drop(outcome);
    let recreated =
      SlotState::decode(&backend.stored(&key).expect("recreated slot")).expect("decode new");
    assert!(!recreated.temporary);
    assert_eq!(recreated.session_id, 0);
    assert_ne!(recreated.creation_gen, old.creation_gen);
    let recreated_snapshot = backend.stored(&snapshot).expect("recreated snapshot");

    let outcome = second
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_x LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start recreated");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    let leased_raw = backend.stored(&key).expect("leased slot");
    let leased = SlotState::decode(&leased_raw).expect("decode leased");
    assert_eq!(leased.lease_owner, 22);
    assert_ne!(leased.lease_epoch, 0);

    let safe_before = backend.safe_li();
    let del_before = backend.del_safe_li();
    first.cleanup().await;
    assert_eq!(backend.stored(&key), Some(leased_raw));
    assert_eq!(backend.stored(&snapshot), Some(recreated_snapshot));
    let after = SlotState::decode(&backend.stored(&key).expect("slot survived")).expect("decode");
    assert_eq!(after.lease_owner, 22);
    assert_eq!(after.creation_gen, recreated.creation_gen);
    assert_eq!(backend.safe_li(), safe_before);
    assert_eq!(backend.del_safe_li(), del_before);
    stream.finish(&abort).await.expect("finish");
  });
}

#[test]
fn stale_cleanup_preserves_recreated_temporary_slot() {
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
  let key = slot_key(1, 1, "slot_y");
  let snapshot = snapshot_key(1, 1, "slot_y");
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_y\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create old temporary");
    let old = SlotState::decode(&backend.stored(&key).expect("old slot")).expect("decode old");

    backend.set_tso(2_000);
    let outcome = second
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_y",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop old temporary");
    drop(outcome);
    backend.set_tso(3_000);
    let outcome = second
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_y\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create new temporary");
    drop(outcome);
    let recreated =
      SlotState::decode(&backend.stored(&key).expect("recreated slot")).expect("decode new");
    assert!(recreated.temporary);
    assert_eq!(recreated.session_id, 22);
    assert_ne!(recreated.creation_gen, old.creation_gen);
    let recreated_snapshot = backend.stored(&snapshot).expect("recreated snapshot");

    let outcome = second
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_y LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start new temporary");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    let leased_raw = backend.stored(&key).expect("leased slot");
    let leased = SlotState::decode(&leased_raw).expect("decode leased");
    assert_eq!(leased.lease_owner, 22);

    let safe_before = backend.safe_li();
    let del_before = backend.del_safe_li();
    first.cleanup().await;
    assert_eq!(backend.stored(&key), Some(leased_raw));
    assert_eq!(backend.stored(&snapshot), Some(recreated_snapshot));
    let after = SlotState::decode(&backend.stored(&key).expect("slot survived")).expect("decode");
    assert_eq!(after.lease_owner, 22);
    assert_eq!(after.session_id, 22);
    assert_eq!(backend.safe_li(), safe_before);
    assert_eq!(backend.del_safe_li(), del_before);

    stream.finish(&abort).await.expect("finish new temporary");
    assert!(backend.stored(&key).is_none());
    assert!(backend.stored(&snapshot).is_none());
  });
}

#[test]
fn disconnect_drops_only_own_temporary_slot() {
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
        "CREATE_REPLICATION_SLOT \"slot_mine\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create mine");
    second
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_other\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create other");
    first.cleanup().await;
    assert!(backend.stored(&slot_key(1, 1, "slot_mine")).is_none());
    assert!(backend.stored(&snapshot_key(1, 1, "slot_mine")).is_none());
    assert!(backend.stored(&slot_key(1, 1, "slot_other")).is_some());
    assert!(backend.stored(&snapshot_key(1, 1, "slot_other")).is_some());
    second.cleanup().await;
    assert!(backend.stored(&slot_key(1, 1, "slot_other")).is_none());
    assert!(backend.stored(&snapshot_key(1, 1, "slot_other")).is_none());
  });
}

#[test]
fn stale_barrier_delete_preserves_recreated_slot_barrier() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let session = session(true);
  let abort = AbortSource::new().token();
  let key = slot_key(1, 1, "slot_r");
  runtime.block_on(async {
    service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_r\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create old");
    let old = SlotState::decode(&backend.stored(&key).expect("old slot")).expect("decode old");
    let old_service = service_id(3, 1, 1, old.slot_id, old.creation_gen);
    assert_eq!(backend.barrier(&old_service), Some(999));

    // The old slot row disappears while its barrier deletion is still blocked.
    backend.hold_delete();
    let outcome = service
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_r",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop old");
    drop(outcome);
    assert_eq!(backend.barrier(&old_service), Some(999));

    backend.set_tso(3_000);
    let outcome = service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_r\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("recreate");
    drop(outcome);
    let new = SlotState::decode(&backend.stored(&key).expect("new slot")).expect("decode new");
    assert_ne!(new.creation_gen, old.creation_gen);
    let new_service = service_id(3, 1, 1, new.slot_id, new.creation_gen);
    assert_ne!(new_service, old_service);
    assert_eq!(backend.barrier(&new_service), Some(2_999));

    // Releasing the blocked deletion clears only the old generation's barrier.
    backend.release_delete();
    assert_eq!(backend.barrier(&old_service), None);
    assert_eq!(backend.barrier(&new_service), Some(2_999));

    // A restarted handler redelivering the old deletion still keeps the new
    // barrier, and dropping the new slot cleans its own generation.
    let mut restarted = PgReplService::new(backend.clone(), config());
    backend
      .delete_service_safe_point(&old_service)
      .await
      .expect("replay stale delete");
    assert_eq!(backend.barrier(&new_service), Some(2_999));
    backend.set_tso(4_000);
    let outcome = restarted
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_r",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop new");
    drop(outcome);
    assert_eq!(backend.barrier(&new_service), None);
    assert_eq!(backend.barrier(&old_service), None);
    assert!(backend.stored(&key).is_none());
    backend
      .delete_service_safe_point(&old_service)
      .await
      .expect("replay stale delete after drop");
    assert_eq!(backend.barrier(&new_service), None);
  });
}

fn config_for(org_id: u64, db_id: u64) -> ReplConfig {
  ReplConfig::new(OrgId::new(org_id), DatabaseId::new(db_id), "app")
}

fn session_for(org_id: u64, db_id: u64) -> SessionIdentity {
  let mut identity = session(true);
  identity.org_id = OrgId::new(org_id);
  identity.db_id = DatabaseId::new(db_id);
  identity
}

#[test]
fn distinct_slot_names_keep_distinct_rows_across_lifecycle() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let abort = AbortSource::new().token();
  let max_name = "a".repeat(63);
  let entry_li = [
    (1_u64, 1_u64, String::from("slot_pref")),
    (1, 1, String::from("slot_pref_x")),
    (1, 1, max_name),
    (2, 1, String::from("slot_pref")),
    (1, 2, String::from("slot_pref")),
  ];
  runtime.block_on(async {
    let mut key_li = Vec::new();
    for &(org_id, db_id, ref name) in &entry_li {
      let mut service = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let create = format!(
        "CREATE_REPLICATION_SLOT \"{name}\" LOGICAL pgoutput (SNAPSHOT 'export')"
      );
      service
        .handle_command(&sess, &create, TimeoutBudget::empty(), &abort)
        .await
        .expect("create");
      let key = slot_key(org_id, db_id, name);
      assert_eq!(
        anydb_catalog::parse_repl_slot_key(&key),
        Some((org_id, db_id, name.as_str()))
      );
      assert!(backend.stored(&key).is_some());
      assert!(backend.stored(&snapshot_key(org_id, db_id, name)).is_some());
      assert!(
        key_li.iter().all(|seen| seen != &key),
        "distinct names must never share a slot key"
      );
      key_li.push(key);
    }

    // Every row stays readable and streamable while the others coexist.
    for &(org_id, db_id, ref name) in &entry_li {
      let mut service = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let read = format!("READ_REPLICATION_SLOT {name}");
      let outcome = service
        .handle_command(&sess, &read, TimeoutBudget::empty(), &abort)
        .await
        .expect("read");
      assert!(matches!(outcome, ReplOutcome::RowSet { .. }));
      drop(outcome);

      let start = format!(
        "START_REPLICATION SLOT {name} LOGICAL 0/0 (proto_version '4', origin 'none')"
      );
      let outcome = service
        .handle_command(&sess, &start, TimeoutBudget::empty(), &abort)
        .await
        .expect("start");
      let ReplOutcome::Stream(mut stream) = outcome else {
        panic!("expected stream");
      };
      assert_eq!(stream.slot().name, *name);
      stream.finish(&abort).await.expect("finish");
      drop(stream);
    }

    // A fresh handler over the same store sees every slot after a restart.
    for &(org_id, db_id, ref name) in &entry_li {
      let mut restarted = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let read = format!("READ_REPLICATION_SLOT {name}");
      let outcome = restarted
        .handle_command(&sess, &read, TimeoutBudget::empty(), &abort)
        .await
        .expect("read after restart");
      assert!(matches!(outcome, ReplOutcome::RowSet { .. }));
    }

    // Dropping one row removes only that name's slot and snapshot rows.
    for (idx, &(org_id, db_id, ref name)) in entry_li.iter().enumerate() {
      let mut service = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let drop_cmd = format!("DROP_REPLICATION_SLOT {name}");
      service
        .handle_command(&sess, &drop_cmd, TimeoutBudget::empty(), &abort)
        .await
        .expect("drop");
      assert!(backend.stored(&slot_key(org_id, db_id, name)).is_none());
      assert!(backend
        .stored(&snapshot_key(org_id, db_id, name))
        .is_none());
      for &(other_org, other_db, ref other_name) in &entry_li[idx + 1..] {
        assert!(backend
          .stored(&slot_key(other_org, other_db, other_name))
          .is_some());
        assert!(backend
          .stored(&snapshot_key(other_org, other_db, other_name))
          .is_some());
      }
    }
  });
}

#[test]
fn concurrent_same_name_creation_succeeds_once() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let abort = AbortSource::new().token();
  let sess = session(true);
  let mut first = PgReplService::new(backend.clone(), config());
  let mut second = PgReplService::new(backend.clone(), config());
  runtime.block_on(async {
    let create = "CREATE_REPLICATION_SLOT \"slot_same\" LOGICAL pgoutput (SNAPSHOT 'export')";
    first
      .handle_command(&sess, create, TimeoutBudget::empty(), &abort)
      .await
      .expect("first create");
    let key = slot_key(1, 1, "slot_same");
    let original = backend.stored(&key).expect("first slot");
    assert!(
      second
        .handle_command(&sess, create, TimeoutBudget::empty(), &abort)
        .await
        .is_err(),
      "the second creation of the same name must fail"
    );
    assert_eq!(backend.stored(&key).as_deref(), Some(original.as_slice()));
    assert_eq!(backend.safe_li().len(), 1);

    // A distinct name with the same prefix still creates its own row.
    let other = "CREATE_REPLICATION_SLOT \"slot_same_x\" LOGICAL pgoutput (SNAPSHOT 'export')";
    second
      .handle_command(&sess, other, TimeoutBudget::empty(), &abort)
      .await
      .expect("distinct create");
    assert!(backend.stored(&slot_key(1, 1, "slot_same_x")).is_some());
    assert_eq!(backend.stored(&key).as_deref(), Some(original.as_slice()));
  });
}

#[test]
fn another_session_cannot_take_over_temporary_slot() {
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
        "CREATE_REPLICATION_SLOT \"slot_own\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create own temporary");
    assert!(
      second
        .handle_command(
          &session,
          "START_REPLICATION SLOT slot_own LOGICAL 0/0 (proto_version '4', origin 'none')",
          TimeoutBudget::empty(),
          &abort,
        )
        .await
        .is_err()
    );
    let outcome = first
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_own LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("own session starts temporary");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    assert_eq!(stream.slot().session_id, 11);
    stream.finish(&abort).await.expect("finish");
  });
}
