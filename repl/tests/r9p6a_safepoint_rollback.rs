//! Slot creation PD safe-point registration, guarded rollback and batch cleanup.

use core::{cell::RefCell, num::NonZeroU32, slice};
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_cdc::{
  CdcOrigin, Error as CdcError, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi,
};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion, ReplHandlerSpi, ReplMsg, ReplOutcome};
use anydb_pg_repl::{
  ChangeBatch, Error, LsnTsoCodec, Origin, PgReplService, PgReplSink, ReplBackend, ReplConfig,
  ReplWrite, Result, SlotState, StreamSetup, StreamingMode, safe_point, service_id, slot_id,
  slot_key, snapshot_key,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{
  CommitTs, DatabaseId as SpiDatabaseId, EngineId, KeyspaceId, PrincipalId, TableId as SpiTableId,
  TenantId,
};
use anydb_store::encode_row_xmin;
use anydb_tuple::{RowKeyAad, record_prefix_arr};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashMap;

type SafePointRecord = (Vec<u8>, u64, i64);
type ConcurrentWrite = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct MockState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  safe_li: Vec<SafePointRecord>,
  tso: u64,
  safe_point_fail: bool,
  concurrent_write: Option<ConcurrentWrite>,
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

  fn fail_safe_point(&self, concurrent: Option<ConcurrentWrite>) {
    let mut state = self.inner.borrow_mut();
    state.safe_point_fail = true;
    state.concurrent_write = concurrent;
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

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self.inner.borrow_mut().row_map.remove(key);
    Ok(())
  }

  async fn poll(&mut self, _checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    Ok(None)
  }

  async fn table(&self, _phys_table_id: i64) -> Result<Option<TableMeta>> {
    Ok(Some(table_meta()))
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
    if state.safe_point_fail {
      state.safe_point_fail = false;
      if let Some((key, value)) = state.concurrent_write.take() {
        state.row_map.insert(key, value);
      }
      return Err(Error::Backend("injected safe point failure".into()));
    }
    state
      .safe_li
      .push((service_id.as_bytes().to_vec(), safe_point, ttl));
    Ok(())
  }

  async fn delete_service_safe_point(&self, _service_id: &str) -> Result<()> {
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(None)
  }
}

fn table_meta() -> TableMeta {
  let id = ColId::new(1);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "orders".into(),
    pg_oid: 20_000,
    phys_table_id: 4_096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(id, "id", SqlType::Int8)],
    constraint_li: vec![ConstraintMeta {
      name: "orders_pkey".into(),
      pg_oid: NonZeroU32::MIN,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![id],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn config() -> ReplConfig {
  ReplConfig::new(OrgId::new(1), DatabaseId::new(1), "app")
}

fn session() -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    tenant_name: "org".into(),
    db_id: SpiDatabaseId::new(1),
    db_name: "app".into(),
    principal_id: PrincipalId::new(1).expect("principal"),
    principal_name: "repl".into(),
    is_superuser: true,
    is_system: false,
    can_replicate: true,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

fn setup() -> StreamSetup {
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

fn row_key() -> Vec<u8> {
  let mut key = record_prefix_arr(4_096).to_vec();
  key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  key
}

#[test]
fn snapshot_nothing_registers_the_pd_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  runtime.block_on(async {
    let outcome = service
      .handle_command(
        &session(),
        "CREATE_REPLICATION_SLOT \"slot_n\" LOGICAL pgoutput (SNAPSHOT 'nothing')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    assert!(matches!(outcome, ReplOutcome::RowSet { .. }));
  });
  let key = slot_key(1, 1, "slot_n");
  let slot = SlotState::decode(&backend.stored(&key).expect("slot stored")).expect("decode");
  assert_eq!(slot.snapshot_ts, 0);
  assert!(backend.stored(&snapshot_key(1, 1, "slot_n")).is_none());
  let safe_li = backend.safe_li();
  assert_eq!(safe_li.len(), 1);
  assert_eq!(
    safe_li[0].0,
    service_id(3, 1, 1, slot_id("slot_n"), slot.creation_gen).into_bytes()
  );
  assert_eq!(safe_li[0].1, safe_point(1_000));
  assert_eq!(safe_li[0].2, 3_600);
}

#[test]
fn failed_safe_point_rolls_back_both_rows() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  backend.fail_safe_point(None);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let result = runtime.block_on(async {
    service
      .handle_command(
        &session(),
        "CREATE_REPLICATION_SLOT \"slot_f\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
  });
  let Err(err) = result else {
    panic!("safe point failure must fail slot creation");
  };
  assert_eq!(err.sqlstate, anydb_base::SQLSTATE_INTERNAL_ERROR);
  assert!(err.message.contains("injected safe point failure"));
  assert!(backend.stored(&slot_key(1, 1, "slot_f")).is_none());
  assert!(backend.stored(&snapshot_key(1, 1, "slot_f")).is_none());
  assert!(backend.safe_li().is_empty());
  assert!(!service.has_temporary_slot());
}

#[test]
fn failed_safe_point_rollback_preserves_a_concurrent_owner() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let key = slot_key(1, 1, "slot_c");
  let mut new_owner = SlotState::try_new("slot_c", "pgoutput", LsnTsoCodec::end_lsn(1_000))
    .expect("valid slot state");
  new_owner.lease_epoch = 2;
  new_owner.lease_owner = 77;
  new_owner.lease_until_ms = 9_999_999;
  new_owner.snapshot_ts = 1_000;
  let new_owner_raw = new_owner.encode().expect("encode slot");
  backend.fail_safe_point(Some((key.clone(), new_owner_raw.clone())));
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let result = runtime.block_on(async {
    service
      .handle_command(
        &session(),
        "CREATE_REPLICATION_SLOT \"slot_c\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
  });
  let Err(err) = result else {
    panic!("safe point failure must fail slot creation");
  };
  assert_eq!(err.sqlstate, anydb_base::SQLSTATE_INTERNAL_ERROR);
  assert!(err.message.contains("injected safe point failure"));
  assert_eq!(backend.stored(&key), Some(new_owner_raw));
  assert!(backend.stored(&snapshot_key(1, 1, "slot_c")).is_some());
}

#[test]
fn apply_row_failure_discards_the_half_open_transaction() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let slot = SlotState::try_new("slot_e", "pgoutput", 0).expect("valid slot state");
  backend.inner.borrow_mut().row_map.insert(
    slot_key(1, 1, "slot_e"),
    slot.encode().expect("encode slot"),
  );
  let mut sink = PgReplSink::new(backend, config(), slot, setup()).expect("sink");
  let key = row_key();
  let aad = RowKeyAad::new(KeyspaceId::new(3).expect("ks"), &key);
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0, aad).expect("encode row");
  let insert = LogicalMutation {
    table_id: SpiTableId::new(4_096),
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: CommitTs::from_part(0, 10),
    commit_ts: CommitTs::from_part(0, 100),
    origin: CdcOrigin::Local,
  };
  let broken_delete = LogicalMutation {
    table_id: SpiTableId::new(4_096),
    key: &key,
    change: MutationChange::Delete,
    old_value: None,
    start_ts: CommitTs::from_part(0, 10),
    commit_ts: CommitTs::from_part(0, 100),
    origin: CdcOrigin::Local,
  };
  let failed_batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    db_id: SpiDatabaseId::new(1),
    resolved_ts: CommitTs::from_part(0, 50),
    mutation_li: &[insert, broken_delete],
  };
  let err = runtime
    .block_on(async { sink.encode_batch(&failed_batch).await })
    .expect_err("delete without old_value must return Protocol error");
  assert!(
    matches!(err, CdcError::ReplFail(ref msg) if msg.contains("logical replication protocol failure")),
    "expected ReplFail protocol error, got {err:?}"
  );
  assert_eq!(sink.queued_cnt(), 0);

  let next = LogicalMutation {
    table_id: SpiTableId::new(4_096),
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: CommitTs::from_part(0, 190),
    commit_ts: CommitTs::from_part(0, 200),
    origin: CdcOrigin::Local,
  };
  let next_batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    db_id: SpiDatabaseId::new(1),
    resolved_ts: CommitTs::from_part(0, 200),
    mutation_li: slice::from_ref(&next),
  };
  let body_li = runtime
    .block_on(sink.encode_batch(&next_batch))
    .expect("next batch")
    .expect("frames");
  let message_li: Vec<PgOutputMsg<'_>> = body_li
    .iter()
    .map(|body| match ReplMsg::parse(body).expect("repl frame") {
      ReplMsg::XLogData { data, .. } => {
        PgOutputMsg::parse(PgOutputVersion::V4, data).expect("pgoutput")
      }
      _ => panic!("expected XLogData"),
    })
    .collect();
  assert!(matches!(
    message_li.first(),
    Some(PgOutputMsg::Begin { .. })
  ));
  assert_eq!(
    message_li
      .iter()
      .filter(|message| matches!(message, PgOutputMsg::Begin { .. }))
      .count(),
    1
  );
  assert_eq!(
    message_li
      .iter()
      .filter(|message| matches!(message, PgOutputMsg::Insert { .. }))
      .count(),
    1
  );
  assert!(matches!(
    message_li.last(),
    Some(PgOutputMsg::Commit { .. })
  ));
}
