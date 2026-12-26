//! Slot persistence, lease fencing and safe-point naming.

use anydb_pg_repl::{
  Error, LsnTsoCodec, SlotState, SnapshotRecord, TSO_ORDER_MASK, safe_point, service_id, slot_key,
  snapshot_key,
};

#[test]
fn slot_state_round_trip_encoding() {
  let mut state = SlotState::try_new("slot_a", "pgoutput", 0).expect("valid slot state");
  state.acquire(7, 100, 1_000).expect("acquire");
  state.two_phase = true;
  state.failover = true;
  state.snapshot_ts = 55;
  state.acknowledge(LsnTsoCodec::end_lsn(9)).expect("ack");
  let encoded = state.encode().expect("encode slot");
  let decoded = SlotState::decode(&encoded).expect("decode");
  assert_eq!(decoded, state);
  assert_eq!(decoded.confirmed_commit_ts, 9);
  assert_eq!(decoded.confirmed_flush_lsn, LsnTsoCodec::end_lsn(9));
}

#[test]
fn lease_fencing_rejects_a_second_live_owner() {
  let mut state = SlotState::try_new("slot_a", "pgoutput", 0).expect("valid slot state");
  state.acquire(1, 100, 50).expect("first owner");
  assert_eq!(state.lease_epoch, 1);
  let err = state.acquire(2, 120, 50).expect_err("live owner active");
  assert!(
    matches!(&err, Error::SlotInUse(name) if name == "slot_a"),
    "expected SlotInUse, got {err:?}"
  );
  state.acquire(1, 160, 50).expect("expired lease");
  assert_eq!(state.lease_epoch, 2);
  let err = state.check_epoch(1).expect_err("stale epoch");
  assert!(
    matches!(&err, Error::LeaseFenced(name, 1, 2) if name == "slot_a"),
    "expected LeaseFenced(1, 2), got {err:?}"
  );
  state.check_epoch(2).expect("current epoch");
}

#[test]
fn expired_lease_cannot_renew_its_own_epoch() {
  let mut state = SlotState::try_new("slot_a", "pgoutput", 0).expect("valid slot state");
  state.acquire(1, 100, 50).expect("acquire");
  state.renew(1, 149, 50).expect("renew before expiry");
  assert_eq!(state.lease_until_ms, 199);
  let err = state.renew(1, 199, 50).expect_err("expiry boundary");
  assert!(
    matches!(&err, Error::LeaseFenced(name, 1, 1) if name == "slot_a"),
    "expected LeaseFenced at boundary, got {err:?}"
  );
  let err = state.renew(1, 200, 50).expect_err("after expiry");
  assert!(
    matches!(&err, Error::LeaseFenced(name, 1, 1) if name == "slot_a"),
    "expected LeaseFenced after expiry, got {err:?}"
  );
  assert_eq!(state.lease_until_ms, 199);
  assert_eq!(state.lease_epoch, 1);
  assert_eq!(state.lease_owner, 1);
}

#[test]
fn subscriber_acknowledgement_is_monotonic() {
  let mut state = SlotState::try_new("slot_a", "pgoutput", 0).expect("valid slot state");
  state.acknowledge(LsnTsoCodec::end_lsn(20)).expect("ack");
  state
    .acknowledge(LsnTsoCodec::end_lsn(10))
    .expect("stale ack");
  assert_eq!(state.confirmed_commit_ts, 20);
  // With 63 order bits every u64 LSN maps to a commit position; only the
  // reserved commit tag at position zero is invalid.
  assert_eq!(
    LsnTsoCodec::lsn_to_commit_ts(u64::MAX).expect("max lsn"),
    TSO_ORDER_MASK
  );
  let err = LsnTsoCodec::lsn_to_commit_ts(1).expect_err("reserved zero position");
  assert!(
    matches!(err, Error::BadLsn(1)),
    "expected BadLsn(1), got {err:?}"
  );
}

#[test]
fn service_identifier_is_keyspace_namespaced() {
  let name = service_id(3, 1, 2, 42, 7);
  assert_eq!(name, "anydb_ks3_pg_o1_d2_slot_42_gen_7");
  assert_ne!(service_id(3, 1, 2, 42, 7), service_id(3, 1, 2, 42, 8));
  assert_eq!(
    slot_key(1, 2, "slot_a"),
    anydb_catalog::repl_slot_key(1, 2, "slot_a")
  );
  assert_ne!(slot_key(1, 2, "slot_a"), slot_key(1, 2, "slot_a_"));
  assert_eq!(
    anydb_catalog::parse_repl_slot_key(&slot_key(1, 2, "slot_a")),
    Some((1, 2, "slot_a"))
  );
  assert_eq!(
    anydb_catalog::parse_repl_snapshot_key(&snapshot_key(1, 2, "slot_a")),
    Some((1, 2, "slot_a"))
  );
  assert_eq!(safe_point(10), 9);
  assert_eq!(safe_point(0), 0);
}

#[test]
fn snapshot_record_round_trip_and_expiry() {
  let record = SnapshotRecord::new("slot_a", 77, 3, 1_000, 5);
  assert!(record.is_live(999));
  assert!(!record.is_live(1_000));
  let decoded = SnapshotRecord::decode(&record.encode().expect("encode snapshot")).expect("decode");
  assert_eq!(decoded, record);
}

#[test]
fn oversized_slot_plugin_and_snapshot_names_fail_encoding() {
  let too_long = "x".repeat(usize::from(u16::MAX) + 1);
  let bad_name = SlotState::try_new(&too_long, "pgoutput", 0).expect("valid slot state");
  let err = bad_name.encode().expect_err("oversized slot name");
  assert!(
    matches!(err, Error::Syntax(_)),
    "expected Syntax, got {err:?}"
  );

  let bad_plugin = SlotState::try_new("slot_a", &too_long, 0).expect("valid slot state");
  let err = bad_plugin.encode().expect_err("oversized plugin name");
  assert!(
    matches!(err, Error::Syntax(_)),
    "expected Syntax, got {err:?}"
  );

  let bad_snapshot = SnapshotRecord::new(&too_long, 77, 3, 1_000, 5);
  let err = bad_snapshot.encode().expect_err("oversized snapshot name");
  assert!(
    matches!(err, Error::Syntax(_)),
    "expected Syntax, got {err:?}"
  );
}

#[test]
fn try_new_rejects_invalid_nonzero_lsn_instead_of_zeroing_commit_ts() {
  let err = SlotState::try_new("slot_bad", "pgoutput", 1)
    .expect_err("invalid nonzero consistent_point must fail instead of defaulting to 0");
  assert!(
    matches!(err, Error::BadLsn(1)),
    "expected BadLsn(1), got {err:?}"
  );

  let zero = SlotState::try_new("slot_zero", "pgoutput", 0).expect("lsn 0 valid");
  assert_eq!(zero.confirmed_flush_lsn, 0);
  assert_eq!(zero.confirmed_commit_ts, 0);

  let valid = SlotState::try_new("slot_ok", "pgoutput", LsnTsoCodec::end_lsn(42))
    .expect("valid lsn must succeed");
  assert_eq!(valid.confirmed_flush_lsn, LsnTsoCodec::end_lsn(42));
  assert_eq!(valid.confirmed_commit_ts, 42);
}
