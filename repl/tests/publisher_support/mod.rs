//! Publisher stream: CDC batch ordering, filtering and frame boundaries.

use core::{cell::RefCell, num::NonZeroU32};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_kv::{CdcEvent, CdcOp};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion, ReplFrame, ReplMsg, ReplStreamSpi};
use anydb_pg_repl::{
  ChangeBatch, Origin, PgReplStream, ReplBackend, ReplConfig, ReplWrite, Result, SlotState,
  StreamSetup, StreamingMode, slot_key,
};
use anydb_store::{RowKeyAad, encode_row_xmin};
use anydb_tuple::{TABLE_PREFIX, encode_i64, encode_scope_datum};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashMap;

pub type SafePointRecord = (Vec<u8>, u64, i64);

#[derive(Default)]
pub struct MockState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  table_map: HashMap<(i64, u64), TableMeta>,
  batch_li: VecDeque<ChangeBatch>,
  checkpoint_li: Vec<u64>,
  safe_li: Vec<SafePointRecord>,
  tso: u64,
  publication: Option<Vec<u32>>,
}

#[derive(Clone, Default)]
pub struct MockBackend {
  inner: Rc<RefCell<MockState>>,
}

impl MockBackend {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn insert_table(&self, meta: TableMeta) {
    let key = (meta.phys_table_id, meta.scope_id.map_or(0, ScopeId::get));
    self.inner.borrow_mut().table_map.insert(key, meta);
  }

  pub fn push_batch(&self, batch: ChangeBatch) {
    self.inner.borrow_mut().batch_li.push_back(batch);
  }

  pub fn set_publication(&self, oid_li: Option<Vec<u32>>) {
    self.inner.borrow_mut().publication = oid_li;
  }

  pub fn seed_slot(&self, slot: &SlotState) {
    let key = slot_key(1, 1, &slot.name);
    self
      .inner
      .borrow_mut()
      .row_map
      .insert(key, slot.encode().expect("encode slot"));
  }

  pub fn checkpoint_li(&self) -> Vec<u64> {
    self.inner.borrow().checkpoint_li.clone()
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
    let current = state.row_map.get(key).map(Vec::as_slice);
    match expected {
      Some(expected) if current != Some(expected) => return Ok(false),
      None if current.is_some() => return Ok(false),
      _ => {}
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

  async fn poll(&mut self, checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    let mut state = self.inner.borrow_mut();
    state.checkpoint_li.push(checkpoint_ts);
    Ok(state.batch_li.pop_front())
  }

  async fn table(&self, phys_table_id: i64, scope_id: Option<u64>) -> Result<Option<TableMeta>> {
    let key = (phys_table_id, scope_id.unwrap_or(0));
    Ok(self.inner.borrow().table_map.get(&key).cloned())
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
    self
      .inner
      .borrow_mut()
      .safe_li
      .push((service_id.as_bytes().to_vec(), safe_point, ttl));
    Ok(())
  }

  async fn delete_service_safe_point(&self, _service_id: &str) -> Result<()> {
    Ok(())
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    Ok(self.inner.borrow().publication.clone())
  }
}

pub fn table_meta(scope_id: Option<u64>) -> TableMeta {
  let id = ColId::new(1);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "orders".into(),
    pg_oid: 20_000,
    phys_table_id: 2_048,
    scope_id: scope_id.map(ScopeId::new),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(id, "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "payload", SqlType::Uint128),
    ],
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

pub fn row_key(phys_table_id: i64, scope_id: Option<u64>) -> Vec<u8> {
  let mut key = vec![TABLE_PREFIX];
  key.extend_from_slice(&encode_i64(phys_table_id));
  key.extend_from_slice(b"_r");
  if let Some(scope_id) = scope_id {
    key.extend_from_slice(&encode_scope_datum(scope_id));
  }
  key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  key
}

pub fn row_value(key: &[u8], value_li: &[(ColId, OwnedDatum)]) -> Vec<u8> {
  let aad = RowKeyAad::new(anydb_base::KeyspaceId::new(3).expect("ks"), key);
  encode_row_xmin(value_li, 0, aad).expect("encode row")
}

pub fn config() -> ReplConfig {
  ReplConfig::new(OrgId::new(1), DatabaseId::new(1), "app")
}

pub fn cdc_event(
  commit_ts: u64,
  start_ts: u64,
  op: CdcOp,
  key: Vec<u8>,
  value: Vec<u8>,
  old_value: Option<Vec<u8>>,
) -> CdcEvent {
  CdcEvent {
    start_ts,
    commit_ts,
    op,
    key,
    value,
    old_value,
    txn_source: 0,
  }
}

pub fn owned_slot(name: &str) -> SlotState {
  let cfg = config();
  let mut slot = SlotState::new(name, "pgoutput", 0);
  slot
    .acquire(cfg.owner_id, 1, cfg.lease_ttl_ms)
    .expect("acquire");
  slot
}

pub fn stream_setup() -> StreamSetup {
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

pub fn collect_message<B: ReplBackend + 'static>(
  runtime: &MockRuntime,
  stream: &mut PgReplStream<B>,
) -> Vec<Vec<u8>> {
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut out = Vec::new();
    while let Some(frame) = stream.next_frame(&abort).await.expect("frame") {
      if let ReplFrame::CopyData(raw) = frame {
        let message = ReplMsg::parse(raw).expect("repl msg");
        if let ReplMsg::XLogData { data, .. } = message {
          out.push(data.to_vec());
        }
      }
    }
    out
  })
}

pub fn message_li(raw_li: &[Vec<u8>]) -> Vec<PgOutputMsg<'_>> {
  raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse(PgOutputVersion::V4, raw).expect("pgoutput"))
    .collect()
}
