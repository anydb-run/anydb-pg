//! Publisher stream: CDC batch ordering, filtering and frame boundaries.

use core::num::NonZeroU32;

use anydb_base::{ColId, OrgId, OwnedDatum, SqlType};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, TableMeta};
use anydb_pg_proto::{OldTuple, PgOutputMsg, PgOutputVersion, ReplStreamSpi, TupleValue};
use anydb_pg_repl::{
  ChangeBatch, LsnTsoCodec, MetaEvent, PgReplStream, StreamSetup, StreamingMode,
  TRUNCATE_RESTART_IDENTITY,
};
use anydb_spi_sql::ChangeOp;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod publisher_support;

use publisher_support::*;

#[test]
fn start_lsn_skips_a_transaction_at_the_boundary() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(
        100,
        10,
        ChangeOp::Put,
        key.clone(),
        Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))])),
        None,
      ),
      cdc_event(
        101,
        11,
        ChangeOp::Put,
        key.clone(),
        Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(2))])),
        None,
      ),
    ],
    meta_li: Vec::new(),
    resolved_ts: 101,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut setup = stream_setup();
  setup.start_lsn = LsnTsoCodec::commit_lsn(100);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let begin_li: Vec<u64> = message_li
    .iter()
    .filter_map(|message| match message {
      PgOutputMsg::Begin { final_lsn, .. } => Some(*final_lsn),
      _ => None,
    })
    .collect();
  assert_eq!(begin_li, vec![LsnTsoCodec::commit_lsn(101)]);
  assert_eq!(
    message_li
      .iter()
      .filter(|message| matches!(message, PgOutputMsg::Insert { .. }))
      .count(),
    1
  );
}

#[test]
fn publisher_emits_type_relation_and_old_tuple() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  let insert_row = row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))]);
  // A replica-identity key change is what makes PostgreSQL send a `'K'` tuple.
  let update_row = row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(2))]);
  let delete_row = row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(
        100,
        10,
        ChangeOp::Put,
        key.clone(),
        Some(insert_row.clone()),
        None,
      ),
      cdc_event(
        200,
        20,
        ChangeOp::Put,
        key.clone(),
        Some(update_row),
        Some(insert_row),
      ),
      cdc_event(300, 30, ChangeOp::Delete, key, None, Some(delete_row)),
    ],
    meta_li: Vec::new(),
    resolved_ts: 300,
  });

  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);

  let first_type = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Type { .. }))
    .expect("extension Type");
  let first_relation = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Relation { .. }))
    .expect("relation");
  assert!(first_type < first_relation);
  let Some(PgOutputMsg::Relation { col_li, .. }) = message_li.get(first_relation) else {
    panic!("expected relation");
  };
  assert_eq!(col_li[0].flag, 0x01);
  assert_eq!(col_li[1].flag, 0);

  let mut begin_li = Vec::new();
  let mut commit_li = Vec::new();
  let mut update_cnt = 0;
  let mut insert_cnt = 0;
  let mut delete_cnt = 0;
  for message in &message_li {
    match message {
      PgOutputMsg::Begin { final_lsn, .. } => begin_li.push(*final_lsn),
      PgOutputMsg::Commit {
        commit_lsn,
        end_lsn,
        ..
      } => commit_li.push((*commit_lsn, *end_lsn)),
      PgOutputMsg::Insert { .. } => insert_cnt += 1,
      PgOutputMsg::Update { old, .. } => {
        update_cnt += 1;
        assert!(old.is_some(), "update must carry the key tuple");
      }
      PgOutputMsg::Delete { old, .. } => {
        delete_cnt += 1;
        assert!(matches!(old, OldTuple::Key(_)));
      }
      _ => {}
    }
  }
  assert_eq!(insert_cnt, 1);
  assert_eq!(update_cnt, 1);
  assert_eq!(delete_cnt, 1);
  assert_eq!(begin_li, vec![200, 400, 600]);
  assert_eq!(commit_li, vec![(200, 201), (400, 401), (600, 601)]);
}

#[test]
fn truncate_of_one_commit_follows_its_dml() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      400,
      40,
      ChangeOp::Put,
      key.clone(),
      Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))])),
      None,
    )],
    meta_li: vec![MetaEvent::Truncate {
      commit_ts: 400,
      phys_table_id: 4_096,
      pg_oid: 20_000,
      cascade: false,
      restart_identity: true,
    }],
    resolved_ts: 400,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let insert_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Insert { .. }))
    .expect("insert");
  let truncate_index = message_li
    .iter()
    .position(|message| matches!(message, PgOutputMsg::Truncate { .. }))
    .expect("truncate");
  assert!(insert_index < truncate_index);
  let Some(PgOutputMsg::Truncate { opt, .. }) = message_li.get(truncate_index) else {
    panic!("expected truncate");
  };
  assert_ne!(opt & TRUNCATE_RESTART_IDENTITY, 0);
}

#[test]
fn missing_old_value_fails_instead_of_inserting() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(100, 10, ChangeOp::Delete, key, None, None)],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut result = Ok(None);
    for _ in 0..4 {
      result = stream.next_frame(&abort).await;
      if result.is_err() {
        break;
      }
    }
    assert!(result.is_err());
  });
}

#[test]
fn stream_buffer_bound_is_enforced() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      100,
      10,
      ChangeOp::Put,
      key.clone(),
      Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))])),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = owned_slot("slot_a");
  let mut cfg = config();
  cfg.max_buffer_len = 8;
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, cfg, slot, stream_setup());
  runtime.block_on(async {
    let abort = AbortSource::new().token();
    let mut result = Ok(None);
    for _ in 0..4 {
      result = stream.next_frame(&abort).await;
      if result.is_err() {
        break;
      }
    }
    assert!(result.is_err());
  });
}

/// Table whose replica-identity column is the second projected column.
fn table_meta_key_second() -> TableMeta {
  let key_col = ColId::new(2);
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "payload", SqlType::Text),
    ColumnMeta::new(key_col, "id", SqlType::Int8),
  ];
  meta.constraint_li = vec![ConstraintMeta {
    name: "orders_pkey".into(),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![key_col],
    expr_raw: None,
  }];
  meta
}

#[test]
fn stream_keeps_the_negotiated_options() {
  let slot = owned_slot("slot_a");
  let setup = StreamSetup {
    streaming: StreamingMode::On,
    two_phase: true,
    logical_message: true,
    ..stream_setup()
  };
  let stream = PgReplStream::new(MockBackend::new(), config(), slot, setup);
  assert!(stream.streaming());
  assert!(stream.two_phase());
  assert!(stream.logical_message());
}

#[test]
fn key_tuple_is_full_width_when_the_key_is_not_first() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta_key_second());
  let key = row_key(4_096);
  let value = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Text("payload".into())),
      (ColId::new(2), OwnedDatum::Int8(1)),
    ],
  );
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(100, 10, ChangeOp::Delete, key, None, Some(value))],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let Some(PgOutputMsg::Delete {
    old: OldTuple::Key(tuple),
    ..
  }) = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Delete { .. }))
  else {
    panic!("expected delete");
  };
  assert_eq!(tuple.col_li.len(), 2);
  assert_eq!(tuple.col_li[0], TupleValue::Null);
  assert!(matches!(&tuple.col_li[1], TupleValue::Text(raw) if **raw == b"1"[..]));
}

#[test]
fn unresolved_batch_does_not_end_the_stream() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  let payload = row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))]);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      300,
      30,
      ChangeOp::Put,
      key.clone(),
      Some(payload.clone()),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(200, 20, ChangeOp::Put, key, Some(payload), None)],
    meta_li: Vec::new(),
    resolved_ts: 300,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let begin_li: Vec<u64> = message_li
    .iter()
    .filter_map(|message| match message {
      PgOutputMsg::Begin { final_lsn, .. } => Some(*final_lsn),
      _ => None,
    })
    .collect();
  assert_eq!(begin_li, vec![400, 600]);
}

#[test]
fn poll_position_follows_the_resolved_watermark_only() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      300,
      30,
      ChangeOp::Put,
      key.clone(),
      Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))])),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend.clone(), config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  assert!(raw_li.is_empty());
  // The unresolved commit 300 must not move the next poll past 100.
  assert_eq!(backend.checkpoint_li(), vec![0, 100]);
}

#[test]
fn truncate_of_a_foreign_org_is_ignored() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut foreign = table_meta();
  foreign.org_id = OrgId::new(2);
  backend.insert_table(foreign);
  backend.push_batch(ChangeBatch {
    event_li: Vec::new(),
    meta_li: vec![MetaEvent::Truncate {
      commit_ts: 400,
      phys_table_id: 4_096,
      pg_oid: 20_000,
      cascade: false,
      restart_identity: false,
    }],
    resolved_ts: 400,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  assert!(message_li.iter().all(|message| !matches!(
    message,
    PgOutputMsg::Truncate { .. } | PgOutputMsg::Relation { .. } | PgOutputMsg::Type { .. }
  )));
}

#[test]
fn publisher_skips_unpublished_table() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  backend.set_publication(Some(vec![1]));
  let key = row_key(4_096);
  backend.push_batch(ChangeBatch {
    event_li: vec![cdc_event(
      200,
      20,
      ChangeOp::Put,
      key.clone(),
      Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))])),
      None,
    )],
    meta_li: Vec::new(),
    resolved_ts: 200,
  });
  let slot = owned_slot("slot_a");
  let setup = StreamSetup {
    publication_oid_li: Some(vec![1]),
    ..stream_setup()
  };
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  assert!(
    message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Insert { .. }))
  );
}

#[test]
fn unchanged_identity_key_omits_the_old_tuple() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  let insert_row = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Uint128(5_u128.into())),
    ],
  );
  let update_row = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Uint128(9_u128.into())),
    ],
  );
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(
        100,
        10,
        ChangeOp::Put,
        key.clone(),
        Some(insert_row.clone()),
        None,
      ),
      cdc_event(
        200,
        20,
        ChangeOp::Put,
        key,
        Some(update_row),
        Some(insert_row),
      ),
    ],
    meta_li: Vec::new(),
    resolved_ts: 200,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);
  let update = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Update { .. }))
    .expect("update");
  let PgOutputMsg::Update { old, .. } = update else {
    unreachable!("matched update");
  };
  assert!(
    old.is_none(),
    "an update that keeps the replica-identity key omits the old tuple"
  );
}

/// Parses streamed messages, whose `Relation`/`Insert`/`Type` bodies start with
/// the transaction id.
fn streaming_message_li(raw_li: &[Vec<u8>]) -> Vec<PgOutputMsg<'_>> {
  raw_li
    .iter()
    .map(|raw| PgOutputMsg::parse_in_stream(PgOutputVersion::V4, true, raw).expect("pgoutput"))
    .collect()
}

#[test]
fn large_transaction_streams_each_change_with_the_transaction_id() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  let event_li = (0..64)
    .map(|index| {
      cdc_event(
        100,
        10,
        ChangeOp::Put,
        key.clone(),
        Some(row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(index))])),
        None,
      )
    })
    .collect();
  backend.push_batch(ChangeBatch {
    event_li,
    meta_li: Vec::new(),
    resolved_ts: 100,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let setup = StreamSetup {
    streaming: StreamingMode::On,
    ..stream_setup()
  };
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = streaming_message_li(&raw_li);
  let xid = match &message_li[0] {
    PgOutputMsg::StreamStart { xid, .. } => *xid,
    other => panic!("first message must be StreamStart: {other:?}"),
  };
  assert!(
    message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Begin { .. })),
    "a streamed transaction never sends Begin"
  );
  let insert_cnt = message_li
    .iter()
    .filter(|message| matches!(message, PgOutputMsg::Insert { .. }))
    .count();
  assert_eq!(insert_cnt, 64, "every insert is streamed");
  assert!(message_li.iter().all(|message| match message {
    PgOutputMsg::Insert { stream_xid, .. }
    | PgOutputMsg::Relation { stream_xid, .. }
    | PgOutputMsg::Type { stream_xid, .. } => *stream_xid == Some(xid),
    _ => true,
  }));
  assert!(
    message_li
      .iter()
      .any(|message| matches!(message, PgOutputMsg::StreamStop))
  );
  assert!(message_li.iter().any(|message| matches!(
    message,
    PgOutputMsg::StreamCommit { xid: commit_xid, .. } if *commit_xid == xid
  )));
  assert!(
    message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Commit { .. })),
    "a streamed transaction never sends Commit"
  );
}

#[test]
fn streamed_update_with_unchanged_key_omits_the_old_tuple() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.insert_table(table_meta());
  let key = row_key(4_096);
  let insert_row = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Uint128(5_u128.into())),
    ],
  );
  let update_row = row_value(
    &key,
    &[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Uint128(9_u128.into())),
    ],
  );
  backend.push_batch(ChangeBatch {
    event_li: vec![
      cdc_event(
        100,
        10,
        ChangeOp::Put,
        key.clone(),
        Some(insert_row.clone()),
        None,
      ),
      cdc_event(
        200,
        20,
        ChangeOp::Put,
        key,
        Some(update_row),
        Some(insert_row),
      ),
    ],
    meta_li: Vec::new(),
    resolved_ts: 200,
  });
  let slot = owned_slot("slot_a");
  backend.seed_slot(&slot);
  let setup = StreamSetup {
    streaming: StreamingMode::On,
    ..stream_setup()
  };
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = streaming_message_li(&raw_li);
  let update = message_li
    .iter()
    .find(|message| matches!(message, PgOutputMsg::Update { .. }))
    .expect("update");
  let PgOutputMsg::Update { old, .. } = update else {
    unreachable!("matched update");
  };
  assert!(old.is_none());
}

#[test]
fn relation_sent_sieve_retains_hot_table_across_eviction() {
  use anydb_base::TableId;

  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let base = table_meta();
  let total_tables: i64 = 4_160;
  let hot_phys: i64 = 4_096;
  let cold_phys: i64 = 4_097;

  for offset in 0..total_tables {
    let mut meta = base.clone();
    let phys = hot_phys + offset;
    meta.phys_table_id = phys;
    meta.table_id = TableId::new(u64::try_from(offset + 1).expect("positive table id"));
    meta.pg_oid = 20_000 + u32::try_from(offset).expect("oid offset");
    meta.name = format!("orders_{offset}").into();
    backend.insert_table(meta);
  }

  let mut event_li = Vec::with_capacity(usize::try_from(total_tables).expect("count") + 4);
  let mut emit_insert = |commit_ts: u64, phys: i64| {
    let key = row_key(phys);
    let value = row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(1))]);
    event_li.push(cdc_event(
      commit_ts,
      commit_ts - 1,
      ChangeOp::Put,
      key,
      Some(value),
      None,
    ));
  };

  emit_insert(100, hot_phys);
  emit_insert(101, cold_phys);
  let mut next_ts = 102_u64;
  for offset in 2..total_tables {
    if offset == 2_500 {
      emit_insert(next_ts, hot_phys);
      next_ts += 1;
    }
    emit_insert(next_ts, hot_phys + offset);
    next_ts += 1;
  }
  emit_insert(next_ts, hot_phys);
  emit_insert(next_ts + 1, cold_phys);

  backend.push_batch(ChangeBatch {
    event_li,
    meta_li: Vec::new(),
    resolved_ts: next_ts + 1,
  });

  let slot = owned_slot("slot_sieve");
  backend.seed_slot(&slot);
  let mut stream = PgReplStream::new(backend, config(), slot, stream_setup());
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);

  let hot_rel_cnt = message_li
    .iter()
    .filter(|msg| matches!(msg, PgOutputMsg::Relation { rel_id: 20_000, .. }))
    .count();
  let cold_rel_cnt = message_li
    .iter()
    .filter(|msg| matches!(msg, PgOutputMsg::Relation { rel_id: 20_001, .. }))
    .count();
  assert_eq!(
    hot_rel_cnt, 1,
    "SIEVE cache must keep hot relation across >4096 distinct tables"
  );
  assert_eq!(
    cold_rel_cnt, 2,
    "cold evicted relation must re-announce its descriptor on reuse"
  );
}

#[test]
fn publication_filter_skips_unpublished_oids_via_vacuum_filter() {
  use anydb_base::TableId;

  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let base = table_meta();
  let mut published_oid_li = Vec::new();
  let mut event_li = Vec::new();

  for offset in 0_i64..48 {
    let mut meta = base.clone();
    let phys = 8_000 + offset;
    let oid = 30_000 + u32::try_from(offset).expect("oid");
    meta.phys_table_id = phys;
    meta.table_id = TableId::new(u64::try_from(offset + 100).expect("tid"));
    meta.pg_oid = oid;
    meta.name = format!("pub_t_{offset}").into();
    backend.insert_table(meta);
    if offset < 32 {
      published_oid_li.push(oid);
    }
    let key = row_key(phys);
    let value = row_value(&key, &[(ColId::new(1), OwnedDatum::Int8(offset))]);
    event_li.push(cdc_event(
      200 + u64::try_from(offset).expect("ts"),
      199,
      ChangeOp::Put,
      key,
      Some(value),
      None,
    ));
  }

  backend.push_batch(ChangeBatch {
    event_li,
    meta_li: Vec::new(),
    resolved_ts: 300,
  });

  let slot = owned_slot("slot_vf_pub");
  backend.seed_slot(&slot);
  let mut setup = stream_setup();
  setup.publication_oid_li = Some(published_oid_li);
  let mut stream = PgReplStream::new(backend, config(), slot, setup);
  let raw_li = collect_message(&runtime, &mut stream);
  let message_li = message_li(&raw_li);

  let rel_oid_li: Vec<u32> = message_li
    .iter()
    .filter_map(|msg| match msg {
      PgOutputMsg::Relation { rel_id, .. } => Some(*rel_id),
      _ => None,
    })
    .collect();
  assert_eq!(rel_oid_li.len(), 32);
  assert!(
    rel_oid_li
      .iter()
      .all(|&oid| (30_000..30_032).contains(&oid))
  );
  let insert_cnt = message_li
    .iter()
    .filter(|msg| matches!(msg, PgOutputMsg::Insert { .. }))
    .count();
  assert_eq!(insert_cnt, 32);
}
