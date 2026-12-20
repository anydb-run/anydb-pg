//! `ReplSinkSpi` and `ReplSourceSpi` contract over the shared `engine/cdc` types.

use core::{cell::RefCell, num::NonZeroU32, slice};
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, EngineKind, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, Tso,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_engine_spi::{
  CdcOrigin, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi, ReplSourceSpi, ReplicaTag,
};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion, ReplMsg};
use anydb_pg_repl::{
  ChangeBatch, Error, InboundRelation, InboundRow, InboundSink, InboundState, LsnTsoCodec, Origin,
  PgOwnedReplSource, PgReplBatch, PgReplSink, PgReplSource, REPL_SOURCE_TAG, ReplBackend,
  ReplConfig, ReplWrite, Result, SlotState, StreamSetup, StreamingMode, slot_key,
};
use anydb_store::encode_row_xmin;
use anydb_tuple::{TABLE_PREFIX, encode_i64};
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
  cas_fail: bool,
  atomic_fail: bool,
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

  async fn table(&self, _phys_table_id: i64, _scope_id: Option<u64>) -> Result<Option<TableMeta>> {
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
    self
      .inner
      .borrow_mut()
      .delete_li
      .push(service_id.to_owned());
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
    phys_table_id: 2_048,
    scope_id: None,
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
  let mut key = vec![TABLE_PREFIX];
  key.extend_from_slice(&encode_i64(2_048));
  key.extend_from_slice(b"_r");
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
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot
    .acquire(cfg.owner_id, 1, cfg.lease_ttl_ms)
    .expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
  let key = row_key();
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0).expect("encode row");
  let mutation = LogicalMutation {
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: Tso::new(10),
    commit_ts: Tso::new(100),
    origin: CdcOrigin::Local,
  };
  let batch = LogicalBatch {
    engine: EngineKind::Pg,
    resolved_ts: Tso::new(100),
    mutation_li: &[mutation],
  };
  let abort = AbortSource::new().token();
  let mut body_li = Vec::new();
  runtime.block_on(async {
    let frame_li = sink
      .encode_batch(&batch, TimeoutBudget::empty(), &abort)
      .await
      .expect("encode batch")
      .expect("encoded frames");
    body_li.extend(frame_li);
    sink
      .ack_watermark(Tso::new(100), TimeoutBudget::empty(), &abort)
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
  let abort = AbortSource::new().token();
  let checkpoint = runtime.block_on(async {
    let mut source = PgReplSource::new(&mut state, &mut sink);
    source.apply_batch(&batch, &abort).await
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
  assert!(
    runtime
      .block_on(source.apply_batch(&local_batch, &abort))
      .is_err()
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
  let abort = AbortSource::new().token();
  let begin = begin_frame(100);
  let commit = commit_frame(100, 101);
  let record_li = [begin.as_slice(), commit.as_slice()];
  let checkpoint = runtime
    .block_on(source.apply_batch(&tagged_batch(&record_li), &abort))
    .expect("apply batch");
  assert_eq!(checkpoint, 101);
  assert_eq!(source.checkpoint(), 101);
  assert_eq!(source.checkpoint(), source.applied_lsn());
}

#[test]
fn owned_source_keeps_the_checkpoint_on_an_open_transaction() {
  let runtime = MockRuntime::new().expect("runtime");
  let mut source = PgOwnedReplSource::new(RecordSink::default(), 7);
  let abort = AbortSource::new().token();
  let begin = begin_frame(100);
  let record_li = [begin.as_slice()];
  let checkpoint = runtime
    .block_on(source.apply_batch(&tagged_batch(&record_li), &abort))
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
  let abort = AbortSource::new().token();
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
  assert!(
    runtime
      .block_on(source.apply_batch(&tagged_batch(&record_li), &abort))
      .is_err()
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
  assert!(
    runtime
      .block_on(source.apply_batch(&tagged_batch(&record_li), &token))
      .is_err()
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

#[test]
fn maintain_installs_the_pd_safe_point_after_the_slot_cas() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot
    .acknowledge(LsnTsoCodec::commit_lsn(200))
    .expect("confirmed");
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(2_000);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
  runtime.block_on(sink.maintain()).expect("maintain");
  let safe_li = backend.safe_li();
  assert_eq!(safe_li.len(), 1);
  assert_eq!(safe_li[0].1, 199);
}

fn tso_at(physical_ms: u64) -> u64 {
  Tso::compose(physical_ms, 0).expect("tso").get()
}

#[test]
fn maintain_renews_a_lease_before_expiry() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 1_000;
  let owner = cfg.owner_id;
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.acquire(owner, 100, cfg.lease_ttl_ms).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(tso_at(1_099));
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
  runtime.block_on(sink.maintain()).expect("renew before expiry");
  let persisted = backend.slot("slot_a");
  assert_eq!(persisted.lease_until_ms, 2_099);
  assert_eq!(persisted.lease_epoch, 1);
  assert_eq!(persisted.lease_owner, owner);
  assert_eq!(backend.safe_cnt(), 1);
}

#[test]
fn maintain_rejects_an_expired_lease_without_moving_progress() {
  let runtime = MockRuntime::new().expect("runtime");
  for expired_ms in [1_100_u64, 1_101] {
    let backend = MockBackend::new();
    let mut cfg = config();
    cfg.lease_ttl_ms = 1_000;
    let mut slot = SlotState::new("slot_a", "pgoutput", 0);
    slot
      .acknowledge(LsnTsoCodec::commit_lsn(200))
      .expect("confirmed");
    slot.acquire(cfg.owner_id, 100, cfg.lease_ttl_ms).expect("acquire");
    let original = slot.encode().expect("encode slot");
    backend.seed_slot(&slot);
    backend.set_tso(tso_at(expired_ms));
    let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
    let result = runtime.block_on(sink.maintain());
    assert!(
      matches!(result, Err(Error::LeaseFenced(..))),
      "maintain at {expired_ms}"
    );
    assert_eq!(backend.slot("slot_a").encode().expect("encode slot"), original);
    assert_eq!(backend.safe_cnt(), 0);
  }
}

#[test]
fn feedback_rejects_an_expired_lease_without_moving_progress() {
  let runtime = MockRuntime::new().expect("runtime");
  for expired_ms in [1_100_u64, 1_101] {
    let backend = MockBackend::new();
    let mut cfg = config();
    cfg.lease_ttl_ms = 1_000;
    let mut slot = SlotState::new("slot_a", "pgoutput", 0);
    slot.acquire(cfg.owner_id, 100, cfg.lease_ttl_ms).expect("acquire");
    let original = slot.encode().expect("encode slot");
    backend.seed_slot(&slot);
    backend.set_tso(tso_at(expired_ms));
    let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
    sink.begin_txn(300, 299, false).expect("begin");
    sink.commit_txn(300).expect("commit");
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
    let result = runtime.block_on(sink.on_standby_status(&body));
    assert!(
      matches!(result, Err(Error::LeaseFenced(..))),
      "feedback at {expired_ms}"
    );
    assert_eq!(backend.slot("slot_a").encode().expect("encode slot"), original);
    assert_eq!(backend.safe_cnt(), 0);
  }
}

#[test]
fn fenced_maintain_never_touches_the_pd_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(2_000);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
  backend.fail_next_cas();
  let result = runtime.block_on(sink.maintain());
  assert!(matches!(result, Err(Error::LeaseFenced(..))));
  assert_eq!(backend.safe_cnt(), 0);
}

#[test]
fn fenced_finish_keeps_the_new_owner_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.temporary = true;
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
  // The guarded delete loses the race with a new owner.
  backend.fail_next_atomic();
  let result = runtime.block_on(sink.persist_finish());
  assert!(matches!(result, Err(Error::LeaseFenced(..))));
  assert!(backend.delete_li().is_empty());
  assert!(backend.slot("slot_a").temporary);
}

#[test]
fn fenced_drop_keeps_the_new_owner_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.temporary = true;
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.fail_next_atomic();
  runtime.block_on(async {
    let sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
    drop(sink);
    hio::yield_now().await;
  });
  assert!(backend.delete_li().is_empty());
  assert!(backend.slot("slot_a").temporary);
}

#[test]
fn dropped_sink_preserves_advanced_confirmed_position() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(1_000);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup());
  let key = row_key();
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0).expect("encode row");
  let abort = AbortSource::new().token();
  let mut last_lsn = 0;
  for commit_ts in [100_u64, 200, 300] {
    let mutation = LogicalMutation {
      key: &key,
      change: MutationChange::Put(&value),
      old_value: None,
      start_ts: Tso::new(commit_ts - 1),
      commit_ts: Tso::new(commit_ts),
      origin: CdcOrigin::Local,
    };
    let batch = LogicalBatch {
      engine: EngineKind::Pg,
      resolved_ts: Tso::new(commit_ts),
      mutation_li: slice::from_ref(&mutation),
    };
    runtime.block_on(async {
      sink
        .encode_batch(&batch, TimeoutBudget::empty(), &abort)
        .await
        .expect("encode batch");
      last_lsn = LsnTsoCodec::end_lsn(commit_ts);
      let mut body = Vec::new();
      ReplMsg::StandbyStatusUpdate {
        write_lsn: last_lsn,
        flush_lsn: last_lsn,
        apply_lsn: last_lsn,
        reply_time: 0,
        reply_requested: false,
      }
      .encode(&mut body)
      .expect("encode status");
      sink.on_standby_status(&body).await.expect("standby status");
    });
  }
  assert_eq!(backend.slot("slot_a").confirmed_flush_lsn, last_lsn);
  runtime.block_on(async {
    drop(sink);
    for _ in 0..8 {
      hio::yield_now().await;
    }
  });
  let released = backend.slot("slot_a");
  assert_eq!(released.lease_owner, 0);
  assert_eq!(released.confirmed_flush_lsn, last_lsn);
  assert_eq!(released.confirmed_commit_ts, 300);
}

#[test]
fn cancelled_resumed_transaction_never_fabricates_a_commit() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let slot = SlotState::new("slot_a", "pgoutput", 0);
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend, config(), slot, setup());
  let key = row_key();
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0).expect("encode row");
  let mutation = LogicalMutation {
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: Tso::new(10),
    commit_ts: Tso::new(100),
    origin: CdcOrigin::Local,
  };
  let abort = AbortSource::new();
  let first_batch = LogicalBatch {
    engine: EngineKind::Pg,
    resolved_ts: Tso::new(50),
    mutation_li: slice::from_ref(&mutation),
  };
  let first_body_li = runtime.block_on(async {
    sink
      .encode_batch(&first_batch, TimeoutBudget::empty(), &abort.token())
      .await
      .expect("encode")
      .expect("frames")
  });
  let first_message_li = frame_message_li(&first_body_li);
  assert!(matches!(
    first_message_li.first(),
    Some(PgOutputMsg::Begin { .. })
  ));
  assert!(
    first_message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Commit { .. }))
  );

  // The next batch continues the same transaction, but the session is already
  // cancelled. A synthetic `Commit` would make the subscriber apply only half
  // of it, so the stream must fail and be replayed instead.
  abort.abort();
  let second_batch = LogicalBatch {
    engine: EngineKind::Pg,
    resolved_ts: Tso::new(100),
    mutation_li: slice::from_ref(&mutation),
  };
  let result = runtime.block_on(async {
    sink
      .encode_batch(&second_batch, TimeoutBudget::empty(), &abort.token())
      .await
  });
  assert!(
    result.is_err(),
    "the open transaction must not be committed"
  );
  assert_eq!(sink.queued_cnt(), 0);
}

#[test]
fn dropped_sink_cleanup_checks_the_creation_identity() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.owner_id = 11;
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.temporary = true;
  slot.session_id = 11;
  slot.acquire(11, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let sink = PgReplSink::new(backend.clone(), cfg, slot.clone(), setup());

  // A replacement temporary slot reuses the name, session and lease epoch but
  // carries a fresh creation generation.
  let mut replaced = SlotState::new("slot_a", "pgoutput", 0);
  replaced.temporary = true;
  replaced.session_id = 11;
  replaced.lease_epoch = slot.lease_epoch;
  replaced.lease_owner = slot.lease_owner;
  assert_ne!(replaced.creation_gen, slot.creation_gen);
  backend.seed_slot(&replaced);
  runtime.block_on(async {
    drop(sink);
    for _ in 0..8 {
      hio::yield_now().await;
    }
  });
  assert_eq!(backend.slot("slot_a"), replaced);
  assert!(backend.delete_li().is_empty());
}

#[test]
fn fenced_finish_checks_the_creation_identity() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.owner_id = 11;
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.temporary = true;
  slot.session_id = 11;
  slot.acquire(11, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot.clone(), setup());

  let mut replaced = SlotState::new("slot_a", "pgoutput", 0);
  replaced.temporary = true;
  replaced.session_id = 11;
  replaced.lease_epoch = slot.lease_epoch;
  replaced.lease_owner = slot.lease_owner;
  backend.seed_slot(&replaced);
  runtime.block_on(sink.persist_finish()).expect("finish");
  assert_eq!(backend.slot("slot_a"), replaced);
  assert!(backend.delete_li().is_empty());
}
