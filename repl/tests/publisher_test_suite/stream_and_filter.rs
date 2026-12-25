//! Streamed CDC transactions, relation SIEVE retention and publication OID filtering.

use anydb_base::{ColId, OwnedDatum, TableId};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion};
use anydb_pg_repl::{ChangeBatch, PgReplStream, StreamSetup, StreamingMode};
use anydb_spi_sql::ChangeOp;
use hio::MockRuntime;

use super::{collect_message, message_li, publisher_support::*};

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
    panic!("expected PgOutputMsg::Update, got {update:?}");
  };
  assert!(old.is_none());
}

#[test]
fn relation_sent_sieve_retains_hot_table_across_eviction() {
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
fn publication_filter_skips_unpublished_oids() {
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
