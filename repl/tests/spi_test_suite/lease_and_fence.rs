//! Lease renewal, fencing and creation-identity checks.

use anydb_tuple::RowKeyAad;

use super::*;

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
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  runtime.block_on(sink.maintain()).expect("maintain");
  let safe_li = backend.safe_li();
  assert_eq!(safe_li.len(), 1);
  assert_eq!(safe_li[0].1, 199);
}

#[test]
fn confirm_skips_writes_when_flush_lsn_does_not_advance() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 30_000;
  let initial_lsn = LsnTsoCodec::commit_lsn(200);
  let mut slot = SlotState::new("slot_r18c6", "pgoutput", 0);
  slot.acknowledge(initial_lsn).expect("ack");
  slot
    .acquire(cfg.owner_id, 1, cfg.lease_ttl_ms)
    .expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(tso_at(100));
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  runtime.block_on(sink.maintain()).expect("initial maintain");
  let safe_after_maintain = backend.safe_cnt();
  assert_eq!(safe_after_maintain, 1);

  let mut frame = Vec::with_capacity(34);
  frame.push(b'r');
  frame.extend_from_slice(&initial_lsn.to_be_bytes());
  frame.extend_from_slice(&initial_lsn.to_be_bytes());
  frame.extend_from_slice(&initial_lsn.to_be_bytes());
  frame.extend_from_slice(&0_i64.to_be_bytes());
  frame.push(0);
  for _ in 0..5 {
    runtime
      .block_on(sink.on_standby_status(&frame))
      .expect("unchanged standby status");
  }
  assert_eq!(
    backend.safe_cnt(),
    safe_after_maintain,
    "unchanged flush_lsn inside renewal window must not write PD safe point"
  );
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
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  runtime
    .block_on(sink.maintain())
    .expect("renew before expiry");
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
    slot
      .acquire(cfg.owner_id, 100, cfg.lease_ttl_ms)
      .expect("acquire");
    let original = slot.encode().expect("encode slot");
    backend.seed_slot(&slot);
    backend.set_tso(tso_at(expired_ms));
    let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
    let result = runtime.block_on(sink.maintain());
    assert!(
      matches!(result, Err(Error::LeaseFenced(..))),
      "maintain at {expired_ms}"
    );
    assert_eq!(
      backend.slot("slot_a").encode().expect("encode slot"),
      original
    );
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
    slot
      .acquire(cfg.owner_id, 100, cfg.lease_ttl_ms)
      .expect("acquire");
    let original = slot.encode().expect("encode slot");
    backend.seed_slot(&slot);
    backend.set_tso(tso_at(expired_ms));
    let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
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
    assert_eq!(
      backend.slot("slot_a").encode().expect("encode slot"),
      original
    );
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
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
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
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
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
    let sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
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
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  let key = row_key();
  let aad = RowKeyAad::new(KeyspaceId::new(3).expect("ks"), &key);
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0, aad).expect("encode row");
  let mut last_lsn = 0;
  for commit_ts in [100_u64, 200, 300] {
    let commit_ts_u32 = u32::try_from(commit_ts).expect("u32");
    let mutation = LogicalMutation {
      table_id: SpiTableId::new(4_096),
      key: &key,
      change: MutationChange::Put(&value),
      old_value: None,
      start_ts: CommitTs::from_part(0, commit_ts_u32 - 1),
      commit_ts: CommitTs::from_part(0, commit_ts_u32),
      origin: CdcOrigin::Local,
    };
    let batch = LogicalBatch {
      engine: EngineId::PG,
      tenant_id: TenantId::new(1).expect("tenant"),
      db_id: SpiDatabaseId::new(1),
      resolved_ts: CommitTs::from_part(0, commit_ts_u32),
      mutation_li: slice::from_ref(&mutation),
    };
    runtime.block_on(async {
      sink.encode_batch(&batch).await.expect("encode batch");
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
  let mut sink = PgReplSink::new(backend, config(), slot, setup()).expect("sink");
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
  let abort = AbortSource::new();
  let first_batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    db_id: SpiDatabaseId::new(1),
    resolved_ts: CommitTs::from_part(0, 50),
    mutation_li: slice::from_ref(&mutation),
  };
  let first_body_li = runtime.block_on(async {
    sink
      .encode_batch_abortable(&first_batch, Some(&abort.token()))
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
    engine: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    db_id: SpiDatabaseId::new(1),
    resolved_ts: CommitTs::from_part(0, 100),
    mutation_li: slice::from_ref(&mutation),
  };
  let err = runtime
    .block_on(async {
      sink
        .encode_batch_abortable(&second_batch, Some(&abort.token()))
        .await
    })
    .expect_err("the open transaction must not be committed");
  assert!(
    matches!(err, Error::Protocol(_)),
    "expected Protocol cancellation error, got {err:?}"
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
  let sink = PgReplSink::new(backend.clone(), cfg, slot.clone(), setup()).expect("sink");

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
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot.clone(), setup()).expect("sink");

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

#[test]
fn persistent_fenced_finish_returns_lease_fenced_and_preserves_persisted_progress() {
  let runtime = MockRuntime::new().expect("runtime");

  // 1. Preemption between `get` and `compare_and_put` on a persistent slot
  //    must return `Error::LeaseFenced` and disarm `Drop` without extra `get`.
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_a", "pgoutput", 0);
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  backend.fail_next_cas();
  let res = runtime.block_on(sink.persist_finish());
  assert!(matches!(res, Err(Error::LeaseFenced(..))));
  let gets_after = backend.get_cnt();
  runtime.block_on(async {
    drop(sink);
    for _ in 0..4 {
      hio::yield_now().await;
    }
  });
  assert_eq!(backend.get_cnt(), gets_after);

  // 2. Successful persistent finish releases the freshly read `persisted` row
  //    so confirmed progress never regresses to an earlier `self.slot` snapshot.
  let backend2 = MockBackend::new();
  let cfg2 = config();
  let mut stale_slot = SlotState::new("slot_b", "pgoutput", 0);
  stale_slot
    .acquire(cfg2.owner_id, 1, 10_000_000)
    .expect("acquire");
  let mut advanced = stale_slot.clone();
  let advanced_lsn = LsnTsoCodec::end_lsn(500);
  advanced.acknowledge(advanced_lsn).expect("ack");
  backend2.seed_slot(&advanced);
  let mut sink2 = PgReplSink::new(backend2.clone(), cfg2, stale_slot, setup()).expect("sink");
  runtime.block_on(sink2.persist_finish()).expect("finish");
  let released = backend2.slot("slot_b");
  assert_eq!(released.lease_owner, 0);
  assert_eq!(released.confirmed_flush_lsn, advanced_lsn);
  assert_eq!(released.confirmed_commit_ts, 500);
}

#[test]
fn temporary_finish_safe_point_error_propagates_without_extra_drop_get() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = SlotState::new("slot_tmp", "pgoutput", 0);
  slot.temporary = true;
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  backend.fail_next_delete_safe_point();

  let err = runtime
    .block_on(sink.persist_finish())
    .expect_err("safe point delete failure must propagate");
  assert!(matches!(err, Error::Protocol(_)));
  assert!(backend.delete_li().is_empty());

  let gets_after_finish = backend.get_cnt();
  runtime.block_on(async {
    drop(sink);
    for _ in 0..4 {
      hio::yield_now().await;
    }
  });
  assert_eq!(
    backend.get_cnt(),
    gets_after_finish,
    "Drop must stay disarmed after temporary slot deletion"
  );
}
