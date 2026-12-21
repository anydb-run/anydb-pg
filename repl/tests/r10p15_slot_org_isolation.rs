//! PD GC safe-point isolation between organisations and databases.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::TableMeta;
use anydb_engine_spi::SessionIdentity;
use anydb_pg_proto::{ReplHandlerSpi, ReplMsg, ReplOutcome, ReplStreamSpi};
use anydb_pg_repl::{
  ChangeBatch, PgReplService, ReplBackend, ReplConfig, ReplWrite, Result, SlotState, service_id,
  slot_id, slot_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashMap;

const KEYSPACE_ID: u32 = 3;

#[derive(Default)]
struct MockState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  barrier_map: HashMap<Vec<u8>, u64>,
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

  fn barrier(&self, service_id: &str) -> Option<u64> {
    self
      .inner
      .borrow()
      .barrier_map
      .get(service_id.as_bytes())
      .copied()
  }
}

impl ReplBackend for MockBackend {
  fn keyspace_id(&self) -> u32 {
    KEYSPACE_ID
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
    _ttl: i64,
  ) -> Result<()> {
    self
      .inner
      .borrow_mut()
      .barrier_map
      .insert(service_id.as_bytes().to_vec(), safe_point);
    Ok(())
  }

  async fn delete_service_safe_point(&self, service_id: &str) -> Result<()> {
    self
      .inner
      .borrow_mut()
      .barrier_map
      .remove(service_id.as_bytes());
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(None)
  }
}

fn config(org_id: u64, db_id: u64) -> ReplConfig {
  ReplConfig::new(OrgId::new(org_id), DatabaseId::new(db_id), "app")
}

fn session(org_id: u64, db_id: u64) -> SessionIdentity {
  SessionIdentity {
    user_id: None,
    engine: EngineKind::Pg,
    org_id: OrgId::new(org_id),
    org_name: "org".into(),
    db_id: DatabaseId::new(db_id),
    db_name: "app".into(),
    role_id: RoleId::new(1),
    role_name: "repl".into(),
    scope: RoleScope::ClusterSuperuser,
    is_superuser: true,
    can_replicate: true,
    require_tls: false,
    org_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  }
}

fn standby_status(flush_lsn: u64) -> Vec<u8> {
  let mut body = Vec::new();
  ReplMsg::StandbyStatusUpdate {
    write_lsn: flush_lsn,
    flush_lsn,
    apply_lsn: flush_lsn,
    reply_time: 0,
    reply_requested: false,
  }
  .encode(&mut body)
  .expect("encode");
  body
}

async fn create_slot(service: &mut PgReplService<MockBackend>, sess: &SessionIdentity, name: &str) {
  let abort = AbortSource::new().token();
  let outcome = service
    .handle_command(
      sess,
      &format!("CREATE_REPLICATION_SLOT \"{name}\" LOGICAL pgoutput (SNAPSHOT 'export')"),
      TimeoutBudget::empty(),
      &abort,
    )
    .await
    .expect("create");
  drop(outcome);
}

#[test]
fn same_slot_name_keeps_org_and_db_safe_points_isolated() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let abort = AbortSource::new().token();
  runtime.block_on(async {
    backend.set_tso(100);
    let mut org1 = PgReplService::new(backend.clone(), config(1, 1));
    let sess1 = session(1, 1);
    create_slot(&mut org1, &sess1, "sub_main").await;
    let slot1 = SlotState::decode(&backend.stored(&slot_key(1, 1, "sub_main")).expect("slot"))
      .expect("decode");
    let service1 = service_id(KEYSPACE_ID, 1, 1, slot_id("sub_main"), slot1.creation_gen);
    assert_eq!(backend.barrier(&service1), Some(99));

    for (org_id, db_id) in [(2, 1), (1, 2)] {
      backend.set_tso(5_000);
      let mut other = PgReplService::new(backend.clone(), config(org_id, db_id));
      let sess = session(org_id, db_id);
      create_slot(&mut other, &sess, "sub_main").await;
      let slot = SlotState::decode(
        &backend
          .stored(&slot_key(org_id, db_id, "sub_main"))
          .expect("slot"),
      )
      .expect("decode");
      let service = service_id(
        KEYSPACE_ID,
        org_id,
        db_id,
        slot_id("sub_main"),
        slot.creation_gen,
      );
      assert_ne!(service, service1);
      assert_eq!(backend.barrier(&service), Some(4_999));

      // Advance the second slot and verify the original barrier is untouched.
      let outcome = other
        .handle_command(
          &sess,
          "START_REPLICATION SLOT sub_main LOGICAL 0/0 (proto_version '4', origin 'none')",
          TimeoutBudget::empty(),
          &abort,
        )
        .await
        .expect("start");
      let ReplOutcome::Stream(mut stream) = outcome else {
        panic!("expected stream");
      };
      stream
        .on_standby_status(&standby_status(5_000 << 1), &abort)
        .await
        .expect("status");
      assert_eq!(backend.barrier(&service1), Some(99));
      stream.finish(&abort).await.expect("finish");
      drop(stream);

      // Dropping the second slot must not delete the original barrier.
      backend.set_tso(6_000);
      let outcome = other
        .handle_command(
          &sess,
          "DROP_REPLICATION_SLOT sub_main",
          TimeoutBudget::empty(),
          &abort,
        )
        .await
        .expect("drop");
      drop(outcome);
      assert_eq!(backend.barrier(&service), None);
      assert_eq!(backend.barrier(&service1), Some(99));
      assert!(
        backend
          .stored(&slot_key(org_id, db_id, "sub_main"))
          .is_none()
      );
      assert!(backend.stored(&slot_key(1, 1, "sub_main")).is_some());
    }
  });
}
