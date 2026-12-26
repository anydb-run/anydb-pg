//! `ReplSinkSpi` and `ReplSourceSpi` contract over the shared `engine/cdc` types.

use core::{cell::RefCell, num::NonZeroU32, slice};
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy, Tso,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion, ReplMsg};
use anydb_pg_repl::{
  ChangeBatch, Error, InboundRelation, InboundRow, InboundSink, InboundState, LsnTsoCodec, Origin,
  PgOwnedReplSource, PgReplBatch, PgReplSink, PgReplSource, REPL_SOURCE_TAG, ReplBackend,
  ReplConfig, ReplWrite, Result, SlotState, StreamSetup, StreamingMode, slot_key,
};
use anydb_spi_sql::{
  CdcOrigin, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi, ReplSourceSpi, ReplicaTag,
  SqlErr,
};
use anydb_spi_type::{
  CommitTs, DatabaseId as SpiDatabaseId, EngineId, KeyspaceId, TableId as SpiTableId, TenantId,
};
use anydb_store::encode_row_xmin;
use anydb_tuple::{RowKeyAad, record_prefix_arr};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashMap;

/// One recorded PD service safe-point update.
type SafePointRecord = (Vec<u8>, u64, i64);

#[derive(Default)]
struct MockState {
  row_map: HashMap<Vec<u8>, Vec<u8>>,
  safe_li: Vec<SafePointRecord>,
  delete_li: Vec<String>,
  tso: u64,
  get_cnt: usize,
  cas_fail: bool,
  atomic_fail: bool,
  delete_safe_point_fail: bool,
}

#[derive(Clone, Default)]
struct MockBackend {
  inner: Rc<RefCell<MockState>>,
}

impl MockBackend {
  fn new() -> Self {
    Self::default()
  }

  fn seed_slot(&self, slot: &SlotState) {
    let key = slot_key(1, 1, &slot.name);
    self
      .inner
      .borrow_mut()
      .row_map
      .insert(key, slot.encode().expect("encode slot"));
  }

  fn safe_cnt(&self) -> usize {
    self.inner.borrow().safe_li.len()
  }

  fn safe_li(&self) -> Vec<SafePointRecord> {
    self.inner.borrow().safe_li.clone()
  }

  fn set_tso(&self, ts: u64) {
    self.inner.borrow_mut().tso = ts;
  }

  fn fail_next_cas(&self) {
    self.inner.borrow_mut().cas_fail = true;
  }

  fn fail_next_atomic(&self) {
    self.inner.borrow_mut().atomic_fail = true;
  }

  fn fail_next_delete_safe_point(&self) {
    self.inner.borrow_mut().delete_safe_point_fail = true;
  }

  fn get_cnt(&self) -> usize {
    self.inner.borrow().get_cnt
  }

  fn delete_li(&self) -> Vec<String> {
    self.inner.borrow().delete_li.clone()
  }

  fn slot(&self, name: &str) -> SlotState {
    let key = slot_key(1, 1, name);
    let raw = self
      .inner
      .borrow()
      .row_map
      .get(&key)
      .cloned()
      .expect("slot row");
    SlotState::decode(&raw).expect("decode slot")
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
    let mut state = self.inner.borrow_mut();
    state.get_cnt += 1;
    Ok(state.row_map.get(key).cloned())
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
    if state.cas_fail {
      state.cas_fail = false;
      return Ok(false);
    }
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
    self
      .inner
      .borrow_mut()
      .safe_li
      .push((service_id.as_bytes().to_vec(), safe_point, ttl));
    Ok(())
  }

  async fn delete_service_safe_point(&self, service_id: &str) -> Result<()> {
    let mut state = self.inner.borrow_mut();
    if state.delete_safe_point_fail {
      state.delete_safe_point_fail = false;
      return Err(Error::Protocol(
        "injected PD safe point delete error".into(),
      ));
    }
    state.delete_li.push(service_id.to_owned());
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

fn row_key() -> Vec<u8> {
  let mut key = record_prefix_arr(4_096).to_vec();
  key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  key
}

fn config() -> ReplConfig {
  ReplConfig::new(OrgId::new(1), DatabaseId::new(1), "app")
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

#[test]
fn sink_encodes_a_logical_batch_and_arms_the_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::try_new("slot_a", "pgoutput", 0).expect("valid slot state");
  slot
    .acquire(cfg.owner_id, 1, cfg.lease_ttl_ms)
    .expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  let key = row_key();
  let aad = RowKeyAad::new(KeyspaceId::new(3).expect("ks"), &key);
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0, aad).expect("encode row");
  let mutation = LogicalMutation {
    table_id: SpiTableId::new(4_096),
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: CommitTs::from_part(0, 10),
    commit_ts: CommitTs::from_part(0, 100),
    origin: CdcOrigin::Local,
  };
  let batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    db_id: SpiDatabaseId::new(1),
    resolved_ts: CommitTs::from_part(0, 100),
    mutation_li: &[mutation],
  };
  let mut body_li = Vec::new();
  runtime.block_on(async {
    let frame_li = sink
      .encode_batch(&batch)
      .await
      .expect("encode batch")
      .expect("encoded frames");
    body_li.extend(frame_li);
    sink
      .ack_watermark(CommitTs::from_part(0, 100))
      .await
      .expect("ack");
  });

  let message_li: Vec<PgOutputMsg<'_>> = body_li
    .iter()
    .map(|body| match ReplMsg::parse(body).expect("repl frame") {
      ReplMsg::XLogData { data, .. } => {
        PgOutputMsg::parse(PgOutputVersion::V4, data).expect("pgoutput")
      }
      _ => panic!("expected XLogData"),
    })
    .collect();
  assert!(matches!(message_li[0], PgOutputMsg::Begin { .. }));
  assert!(
    message_li
      .iter()
      .any(|message| matches!(message, PgOutputMsg::Insert { .. }))
  );
  assert!(matches!(
    message_li.last(),
    Some(PgOutputMsg::Commit { .. })
  ));

  assert_eq!(backend.safe_cnt(), 1);
  let persisted = backend.slot("slot_a");
  assert_eq!(persisted.confirmed_commit_ts, 100);
  assert_eq!(persisted.confirmed_flush_lsn, LsnTsoCodec::commit_lsn(100));
}

#[derive(Default)]
struct RecordSink {
  begin_li: Vec<u64>,
  commit_cnt: usize,
  /// Commit ordinal that returns an injected storage failure; zero disables it.
  fail_commit_at: usize,
  /// Commit ordinal after which the shared abort source triggers.
  abort_after_commit_at: usize,
  abort: Option<Rc<AbortSource>>,
}

impl InboundSink for RecordSink {
  async fn begin(&mut self, txn_source: u64) -> Result<()> {
    self.begin_li.push(txn_source);
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    self.commit_cnt += 1;
    if self.commit_cnt == self.fail_commit_at {
      return Err(Error::Protocol("injected commit failure".into()));
    }
    if self.commit_cnt == self.abort_after_commit_at
      && let Some(abort) = &self.abort
    {
      abort.abort();
    }
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn update(
    &mut self,
    _relation: &InboundRelation,
    _old: Option<&InboundRow>,
    _row: &InboundRow,
  ) -> Result<()> {
    Ok(())
  }

  async fn delete(&mut self, _relation: &InboundRelation, _key: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn truncate(&mut self, _rel_id_li: &[u32], _option: u8) -> Result<()> {
    Ok(())
  }

  async fn read_row(
    &mut self,
    _relation: &InboundRelation,
    _key: &InboundRow,
  ) -> Result<Option<InboundRow>> {
    Ok(None)
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }
}

#[test]
fn source_applies_a_tagged_batch_and_rejects_local_origins() {
  let runtime = MockRuntime::new().expect("runtime");
  let mut state = InboundState::new(PgOutputVersion::V4);
  let mut sink = RecordSink::default();
  let mut frame = Vec::new();
  PgOutputMsg::Begin {
    final_lsn: 100,
    commit_time: 1,
    xid: 10,
  }
  .encode(PgOutputVersion::V4, &mut frame)
  .expect("encode begin");
  let mut commit = Vec::new();
  PgOutputMsg::Commit {
    flag: 0,
    commit_lsn: 100,
    end_lsn: 101,
    commit_time: 1,
  }
  .encode(PgOutputVersion::V4, &mut commit)
  .expect("encode commit");
  let record_li = [frame.as_slice(), commit.as_slice()];
  let batch = PgReplBatch {
    source_tag: ReplicaTag::new(REPL_SOURCE_TAG).expect("valid tag"),
    record_li: &record_li,
    checkpoint_lsn: 100,
  };
  let checkpoint = runtime.block_on(async {
    let mut source = PgReplSource::new(&mut state, &mut sink);
    source.apply_batch(&batch).await
  });
  // Only the durable commit advances the checkpoint; the publisher WAL hint is
  // not trusted on its own.
  assert_eq!(checkpoint.expect("apply"), 101);
  assert_eq!(sink.begin_li, vec![u64::from(REPL_SOURCE_TAG)]);
  assert_eq!(sink.commit_cnt, 1);

  let local_batch = PgReplBatch {
    source_tag: ReplicaTag::new(2).expect("valid tag"),
    record_li: &record_li,
    checkpoint_lsn: 100,
  };
  let mut source = PgReplSource::new(&mut state, &mut sink);
  let err = runtime
    .block_on(source.apply_batch(&local_batch))
    .expect_err("non-replica source tag must fail");
  assert!(
    matches!(&err, SqlErr::ReplFail(msg) if msg.contains("replica write")),
    "expected ReplFail for local origin, got {err:?}"
  );
}

/// Encodes one `Begin` frame carrying `final_lsn`.
fn begin_frame(final_lsn: u64) -> Vec<u8> {
  let mut frame = Vec::new();
  PgOutputMsg::Begin {
    final_lsn,
    commit_time: 1,
    xid: 1,
  }
  .encode(PgOutputVersion::V4, &mut frame)
  .expect("encode begin");
  frame
}

/// Encodes one `Commit` frame spanning `commit_lsn..end_lsn`.
fn commit_frame(commit_lsn: u64, end_lsn: u64) -> Vec<u8> {
  let mut frame = Vec::new();
  PgOutputMsg::Commit {
    flag: 0,
    commit_lsn,
    end_lsn,
    commit_time: 1,
  }
  .encode(PgOutputVersion::V4, &mut frame)
  .expect("encode commit");
  frame
}

/// Wraps encoded records in a replica-tagged batch.
fn tagged_batch<'a>(record_li: &'a [&'a [u8]]) -> PgReplBatch<'a> {
  PgReplBatch {
    source_tag: ReplicaTag::new(REPL_SOURCE_TAG).expect("valid tag"),
    record_li,
    checkpoint_lsn: 0,
  }
}

#[test]
fn owned_source_advances_the_checkpoint_on_commit() {
  let runtime = MockRuntime::new().expect("runtime");
  let mut source = PgOwnedReplSource::new(RecordSink::default(), 0);
  let begin = begin_frame(100);
  let commit = commit_frame(100, 101);
  let record_li = [begin.as_slice(), commit.as_slice()];
  let checkpoint = runtime
    .block_on(source.apply_batch(&tagged_batch(&record_li)))
    .expect("apply batch");
  assert_eq!(checkpoint, 101);
  assert_eq!(source.checkpoint(), 101);
  assert_eq!(source.checkpoint(), source.applied_lsn());
}

#[test]
fn owned_source_keeps_the_checkpoint_on_an_open_transaction() {
  let runtime = MockRuntime::new().expect("runtime");
  let mut source = PgOwnedReplSource::new(RecordSink::default(), 7);
  let begin = begin_frame(100);
  let record_li = [begin.as_slice()];
  let checkpoint = runtime
    .block_on(source.apply_batch(&tagged_batch(&record_li)))
    .expect("apply batch");
  assert_eq!(checkpoint, 7);
  assert_eq!(source.checkpoint(), 7);
  assert_eq!(source.checkpoint(), source.applied_lsn());
}

#[test]
fn owned_source_tracks_the_applied_lsn_after_a_partial_batch() {
  let runtime = MockRuntime::new().expect("runtime");
  let sink = RecordSink {
    fail_commit_at: 2,
    ..Default::default()
  };
  let mut source = PgOwnedReplSource::new(sink, 0);
  let begin_1 = begin_frame(100);
  let commit_1 = commit_frame(100, 101);
  let begin_2 = begin_frame(200);
  let commit_2 = commit_frame(200, 201);
  let record_li = [
    begin_1.as_slice(),
    commit_1.as_slice(),
    begin_2.as_slice(),
    commit_2.as_slice(),
  ];
  let err = runtime
    .block_on(source.apply_batch(&tagged_batch(&record_li)))
    .expect_err("injected commit failure must fail batch");
  assert!(
    matches!(&err, SqlErr::ReplFail(msg) if msg.contains("injected commit failure")),
    "expected ReplFail on injected commit failure, got {err:?}"
  );
  // The first transaction committed before the injected failure, so the
  // checkpoint must report its LSN instead of the pre-batch position.
  assert_eq!(source.checkpoint(), 101);
  assert_eq!(source.checkpoint(), source.applied_lsn());
}

#[test]
fn owned_source_tracks_the_applied_lsn_after_a_mid_batch_abort() {
  let runtime = MockRuntime::new().expect("runtime");
  let abort = Rc::new(AbortSource::new());
  let sink = RecordSink {
    abort_after_commit_at: 1,
    abort: Some(Rc::clone(&abort)),
    ..Default::default()
  };
  let mut source = PgOwnedReplSource::new(sink, 0);
  let token = abort.token();
  let begin_1 = begin_frame(100);
  let commit_1 = commit_frame(100, 101);
  let begin_2 = begin_frame(200);
  let commit_2 = commit_frame(200, 201);
  let record_li = [
    begin_1.as_slice(),
    commit_1.as_slice(),
    begin_2.as_slice(),
    commit_2.as_slice(),
  ];
  let err = runtime
    .block_on(source.apply_batch_abortable(&tagged_batch(&record_li), Some(&token)))
    .expect_err("aborted batch must fail");
  assert!(
    matches!(err, Error::Protocol(_)),
    "expected Protocol error on mid-batch abort, got {err:?}"
  );
  assert!(abort.is_aborted());
  assert_eq!(source.checkpoint(), 101);
  assert_eq!(source.checkpoint(), source.applied_lsn());
}

fn frame_message_li(body_li: &[Vec<u8>]) -> Vec<PgOutputMsg<'_>> {
  body_li
    .iter()
    .map(|body| match ReplMsg::parse(body).expect("repl frame") {
      ReplMsg::XLogData { data, .. } => {
        PgOutputMsg::parse(PgOutputVersion::V4, data).expect("pgoutput")
      }
      _ => panic!("expected XLogData"),
    })
    .collect()
}

#[path = "spi_test_suite/lease_and_fence.rs"]
mod lease_and_fence;
