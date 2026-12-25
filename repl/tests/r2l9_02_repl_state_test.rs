//! Regression checks for `R2L9_02`: atomic outbound queue state updates,
//! strict `StreamAbort` xid ownership, and explicit invalid `start_lsn` errors.

use anydb_base::{ColId, OwnedDatum};
use anydb_pg_proto::{
  PgOutputColumn, PgOutputMsg, PgOutputVersion, ReplMsg, ReplStreamSpi, TupleData, TupleValue,
};
use anydb_pg_repl::{
  ChangeBatch, Error, InboundRelation, InboundRow, InboundSink, InboundState, LsnTsoCodec,
  PgReplSink, PgReplStream, Result, RowChange, RowOp, StreamingMode,
};
use anydb_spi_sql::{CdcOrigin, ChangeOp};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod publisher_support;

use publisher_support::{
  MockBackend, cdc_event, config, owned_slot, row_key, row_value, stream_setup, table_meta,
};

#[derive(Default)]
struct RecordingInboundSink {
  begin_cnt: u32,
  commit_cnt: u32,
  abort_cnt: u32,
  insert_cnt: u32,
}

impl InboundSink for RecordingInboundSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    self.begin_cnt += 1;
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    self.commit_cnt += 1;
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    self.abort_cnt += 1;
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
    self.insert_cnt += 1;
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

fn encode_pgoutput(message: &PgOutputMsg<'_>) -> Vec<u8> {
  let mut out = Vec::new();
  message
    .encode(PgOutputVersion::V4, &mut out)
    .expect("encode pgoutput");
  out
}

fn decode_xlog_pgoutput(raw: &[u8]) -> PgOutputMsg<'_> {
  decode_xlog_pgoutput_in_stream(raw, false)
}

fn decode_xlog_pgoutput_in_stream(raw: &[u8], in_streaming: bool) -> PgOutputMsg<'_> {
  match ReplMsg::parse(raw).expect("repl msg") {
    ReplMsg::XLogData { data, .. } => {
      PgOutputMsg::parse_in_stream(PgOutputVersion::V4, in_streaming, data).expect("pgoutput")
    }
    other => panic!("expected XLogData frame, got {other:?}"),
  }
}

#[test]
fn ensure_relation_overflow_does_not_skip_relation_on_retry() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  let val = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Uint128(9.into())),
    ],
  );
  let change = RowChange {
    op: RowOp::Insert,
    key: &key,
    value: Some(&val),
    old_value: None,
    origin: CdcOrigin::Local,
  };

  // Measure the exact Begin and Relation frame lengths.
  let mut probe = PgReplSink::new(
    backend.clone(),
    config(),
    owned_slot("probe"),
    stream_setup(),
  )
  .expect("probe sink");
  runtime.block_on(async {
    probe.begin_txn(100, 90, false).expect("begin");
    probe.apply_row(100, &change).await.expect("apply row");
    probe.commit_txn(100).expect("commit");
  });
  let mut probe_frames = Vec::new();
  while let Some(raw) = probe.pop_queued() {
    probe_frames.push(raw);
  }
  assert!(
    probe_frames.len() >= 4,
    "expected Begin + Type/Relation + Insert + Commit"
  );
  let begin_len = probe_frames[0].len();
  let relation_idx = probe_frames
    .iter()
    .position(|raw| matches!(decode_xlog_pgoutput(raw), PgOutputMsg::Relation { .. }))
    .expect("relation frame");
  let rel_len = probe_frames[relation_idx].len();

  // Bound the queue so Begin fits, while Begin + Relation overflows by 1 byte.
  // Retrying after draining Begin must still emit Type + Relation + Insert cleanly.
  let mut cfg = config();
  cfg.max_buffer_len = begin_len + rel_len - 1;
  let mut sink =
    PgReplSink::new(backend, cfg, owned_slot("slot_rel_retry"), stream_setup()).expect("sink");

  let mut queued = Vec::new();
  runtime.block_on(async {
    sink.begin_txn(100, 90, false).expect("begin");
    let err = sink
      .apply_row(100, &change)
      .await
      .expect_err("Begin + Relation must overflow when Relation cannot fit");
    assert!(matches!(err, Error::BufferOverflow(_)));
    let drained_begin = sink.pop_queued().expect("Begin must remain queued");
    assert!(matches!(
      decode_xlog_pgoutput(&drained_begin),
      PgOutputMsg::Begin { .. }
    ));
    assert_eq!(sink.queued_cnt(), 0);

    match sink.apply_row(100, &change).await {
      Ok(()) => {}
      Err(Error::BufferOverflow(_)) => {
        while let Some(raw) = sink.pop_queued() {
          queued.push(raw);
        }
        sink
          .apply_row(100, &change)
          .await
          .expect("Insert after draining Relation");
      }
      Err(other) => panic!("unexpected retry error: {other:?}"),
    }
    while let Some(raw) = sink.pop_queued() {
      queued.push(raw);
    }
    sink.commit_txn(100).expect("commit");
  });
  while let Some(raw) = sink.pop_queued() {
    queued.push(raw);
  }

  let messages: Vec<PgOutputMsg<'_>> = queued.iter().map(|raw| decode_xlog_pgoutput(raw)).collect();
  let rel_cnt = messages
    .iter()
    .filter(|msg| matches!(msg, PgOutputMsg::Relation { .. }))
    .count();
  let ins_cnt = messages
    .iter()
    .filter(|msg| matches!(msg, PgOutputMsg::Insert { .. }))
    .count();
  assert_eq!(
    rel_cnt, 1,
    "retry must emit Relation exactly once: {messages:?}"
  );
  assert_eq!(
    ins_cnt, 1,
    "retry must emit Insert exactly once: {messages:?}"
  );
  let rel_pos = messages
    .iter()
    .position(|msg| matches!(msg, PgOutputMsg::Relation { .. }))
    .expect("relation present");
  let ins_pos = messages
    .iter()
    .position(|msg| matches!(msg, PgOutputMsg::Insert { .. }))
    .expect("insert present");
  assert!(
    rel_pos < ins_pos,
    "Relation must precede Insert: {messages:?}"
  );
}

#[test]
fn streaming_commit_overflow_rolls_back_stream_stop_and_keepalive_preserves_state() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut meta = table_meta();
  meta.column_li[1].pg_type = anydb_base::SqlType::Text;
  backend.insert_table(meta);
  let key = row_key(4_096);
  let val_small = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("a".into())),
    ],
  );
  let change_small = RowChange {
    op: RowOp::Insert,
    key: &key,
    value: Some(&val_small),
    old_value: None,
    origin: CdcOrigin::Local,
  };
  let val_large = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Int8(8)),
      (ColId::new(2), OwnedDatum::Text("x".repeat(256).into())),
    ],
  );
  let change_large = RowChange {
    op: RowOp::Insert,
    key: &key,
    value: Some(&val_large),
    old_value: None,
    origin: CdcOrigin::Local,
  };

  let mut stream_setup_on = stream_setup();
  stream_setup_on.streaming = StreamingMode::On;

  // Measure StreamStart + Relation + Insert1, Insert2, StreamStop, and StreamCommit sizes.
  let mut probe = PgReplSink::new(
    backend.clone(),
    config(),
    owned_slot("probe_stream"),
    stream_setup_on.clone(),
  )
  .expect("probe sink");
  runtime.block_on(async {
    probe.begin_txn(100, 90, true).expect("begin");
    probe
      .apply_row(100, &change_small)
      .await
      .expect("apply small");
    probe
      .apply_row(100, &change_large)
      .await
      .expect("apply large");
    probe.commit_txn(100).expect("commit");
  });
  let mut frames = Vec::new();
  while let Some(raw) = probe.pop_queued() {
    frames.push(raw);
  }
  let ins_idx = frames
    .iter()
    .rposition(|raw| {
      matches!(
        decode_xlog_pgoutput_in_stream(raw, true),
        PgOutputMsg::Insert { .. }
      )
    })
    .expect("large insert frame");
  let ins_len = frames[ins_idx].len();
  let stop_len = frames[ins_idx + 1].len();
  let commit_len = frames[ins_idx + 2].len();
  assert!(matches!(
    decode_xlog_pgoutput_in_stream(&frames[ins_idx + 1], true),
    PgOutputMsg::StreamStop
  ));
  assert!(matches!(
    decode_xlog_pgoutput_in_stream(&frames[ins_idx + 2], true),
    PgOutputMsg::StreamCommit { .. }
  ));

  // Prime StreamStart + Relation with the small row, drain it, then leave the
  // large `Insert` queued so `max_buffer_len` fits `Insert + StreamStop`
  // while falling 1 byte short of `Insert + StreamStop + StreamCommit`.
  let mut cfg = config();
  cfg.max_buffer_len = ins_len + stop_len + commit_len - 1;
  assert!(cfg.max_buffer_len >= ins_len + stop_len);
  let mut sink = PgReplSink::new(
    backend.clone(),
    cfg,
    owned_slot("slot_stream"),
    stream_setup_on,
  )
  .expect("sink");

  runtime.block_on(async {
    sink.begin_txn(100, 90, true).expect("begin");
    sink
      .apply_row(100, &change_small)
      .await
      .expect("apply small");
    while sink.queued_cnt() > 0 {
      let _ = sink.pop_queued();
    }
    sink
      .apply_row(100, &change_large)
      .await
      .expect("apply large");
    assert_eq!(sink.queued_cnt(), 1);
    let err = sink
      .commit_txn(100)
      .expect_err("StreamStop + StreamCommit must fail atomically on overflow");
    assert!(matches!(err, Error::BufferOverflow(_)));
    // Rolling back StreamStop keeps only the prior Insert queued.
    assert_eq!(sink.queued_cnt(), 1);
    let popped_insert = sink.pop_queued().expect("insert frame");
    assert!(matches!(
      decode_xlog_pgoutput_in_stream(&popped_insert, true),
      PgOutputMsg::Insert { .. }
    ));

    // Retrying after draining must emit a single unique StreamStop + StreamCommit pair.
    sink.commit_txn(100).expect("retry commit");
  });

  let mut close_frames = Vec::new();
  while let Some(raw) = sink.pop_queued() {
    close_frames.push(raw);
  }
  let close_msgs: Vec<PgOutputMsg<'_>> = close_frames
    .iter()
    .map(|raw| decode_xlog_pgoutput_in_stream(raw, true))
    .collect();
  assert_eq!(close_msgs.len(), 2, "must emit exactly two closing frames");
  assert!(matches!(close_msgs[0], PgOutputMsg::StreamStop));
  assert!(matches!(close_msgs[1], PgOutputMsg::StreamCommit { .. }));

  // Keepalive failure on overflow must not advance last_keepalive_lsn / last_keepalive_ms.
  let mut ka_cfg = config();
  ka_cfg.max_buffer_len = ins_len + 8;
  let mut ka_sink =
    PgReplSink::new(backend, ka_cfg, owned_slot("slot_ka"), stream_setup()).expect("ka sink");
  runtime.block_on(async {
    ka_sink.begin_txn(200, 190, false).expect("begin 200");
    ka_sink
      .apply_row(200, &change_small)
      .await
      .expect("prime row 200");
    while ka_sink.queued_cnt() > 0 {
      let _ = ka_sink.pop_queued();
    }
    ka_sink
      .apply_row(200, &change_large)
      .await
      .expect("row 200");
    assert_eq!(ka_sink.queued_cnt(), 1);
    let err = ka_sink
      .queue_keepalive()
      .expect_err("keepalive must overflow while Insert holds the buffer");
    assert!(matches!(err, Error::BufferOverflow(_)));
    let _ = ka_sink.pop_queued();
    let emitted = ka_sink
      .queue_keepalive()
      .expect("retry after drain must still emit the keepalive");
    assert!(
      emitted,
      "keepalive watermark must not have been pre-advanced"
    );
  });
  let ka_raw = ka_sink.pop_queued().expect("keepalive frame");
  assert!(matches!(
    ReplMsg::parse(&ka_raw).expect("parse keepalive"),
    ReplMsg::PrimaryKeepalive { wal_end, .. } if wal_end == LsnTsoCodec::commit_lsn(199)
  ));
}

#[test]
fn inbound_stream_abort_mismatch_preserves_active_stream_transaction() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingInboundSink::default();
    let relation = PgOutputMsg::Relation {
      stream_xid: None,
      rel_id: 1,
      nspname: "public",
      relname: "orders",
      replica_identity: b'd',
      col_li: vec![PgOutputColumn {
        flag: 1,
        name: "id",
        data_type: 23,
        type_modifier: -1,
      }],
    };
    state
      .apply(&encode_pgoutput(&relation), &mut sink)
      .await
      .expect("relation");
    state
      .apply(
        &encode_pgoutput(&PgOutputMsg::StreamStart {
          xid: 100,
          first_seg: 1,
        }),
        &mut sink,
      )
      .await
      .expect("stream start 100");
    state
      .apply(
        &encode_pgoutput(&PgOutputMsg::Insert {
          stream_xid: Some(100),
          rel_id: 1,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"42")],
          },
        }),
        &mut sink,
      )
      .await
      .expect("insert 100");
    assert_eq!(state.active_stream_xid(), Some(100));

    let err = state
      .apply(
        &encode_pgoutput(&PgOutputMsg::StreamAbort {
          xid: 999,
          subxid: 999,
          abort_lsn: Some(123),
          abort_time: Some(0),
        }),
        &mut sink,
      )
      .await
      .expect_err("mismatched StreamAbort must return protocol error");
    assert!(matches!(err, Error::Protocol(_)));
    assert_eq!(
      sink.abort_cnt, 0,
      "mismatched abort must not call sink.abort()"
    );
    assert_eq!(
      state.active_stream_xid(),
      Some(100),
      "active_stream_xid must remain intact"
    );

    // Transaction 100 can still finish its segment and commit normally.
    state
      .apply(&encode_pgoutput(&PgOutputMsg::StreamStop), &mut sink)
      .await
      .expect("stream stop 100");
    state
      .apply(
        &encode_pgoutput(&PgOutputMsg::StreamCommit {
          xid: 100,
          flag: 0,
          commit_lsn: 200,
          end_lsn: 201,
          commit_time: 0,
        }),
        &mut sink,
      )
      .await
      .expect("stream commit 100");
    assert_eq!(sink.begin_cnt, 1);
    assert_eq!(sink.insert_cnt, 1);
    assert_eq!(sink.commit_cnt, 1);
    assert_eq!(sink.abort_cnt, 0);
    assert_eq!(state.applied_lsn(), 201);
    assert_eq!(state.active_stream_xid(), None);
  });
}

#[test]
fn invalid_nonzero_start_lsn_returns_error_instead_of_replaying_from_zero() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      50,
      10,
      ChangeOp::Put,
      key.clone(),
      Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))])),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 50,
  });
  let slot = owned_slot("slot_bad_lsn");
  backend.seed_slot(&slot);

  let mut setup = stream_setup();
  setup.start_lsn = 1;

  let err = PgReplStream::try_new(backend.clone(), config(), slot.clone(), setup.clone())
    .err()
    .expect("try_new must reject invalid non-zero start_lsn");
  assert!(matches!(err, Error::BadLsn(1)));

  let mut stream = PgReplStream::new(backend.clone(), config(), slot, setup);
  let abort = AbortSource::new().token();
  let diag = runtime
    .block_on(stream.next_frame(&abort))
    .expect_err("starting stream via next_frame must reject invalid non-zero start_lsn");
  assert!(diag.message.contains("LSN 1"));
  assert!(
    backend.checkpoint_li().is_empty(),
    "stream must fail before polling from commit_ts = 0"
  );
}
