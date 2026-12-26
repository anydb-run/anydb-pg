//! Outbound transaction state machine and slot-lease ownership rules.

use anydb_pg_repl::{OutboundTxnState, SlotState, owns_lease};

#[test]
fn outbound_txn_state_orders_pending_begun_and_streaming() {
  let pending = OutboundTxnState::PendingBegin {
    commit_ts: 7,
    start_ts: 6,
    streaming: false,
  };
  assert_eq!(pending.commit_ts(), Some(7));
  assert_eq!(pending.begun_commit_ts(), None);
  assert!(!pending.is_streaming());

  let begun = OutboundTxnState::Begun { commit_ts: 7 };
  assert_eq!(begun.begun_commit_ts(), Some(7));
  assert_eq!(begun.active_xid(), None);

  let streaming = OutboundTxnState::Streaming {
    commit_ts: 8,
    xid: 11,
  };
  assert!(streaming.is_streaming());
  assert_eq!(streaming.active_xid(), Some(11));
  assert_eq!(streaming.commit_ts(), Some(8));

  assert_eq!(OutboundTxnState::Idle.commit_ts(), None);
}

#[test]
fn lease_guard_arms_only_for_an_owned_slot() {
  let mut slot = SlotState::try_new("sink_tests", "pgoutput", 0).expect("valid slot state");
  assert!(!owns_lease(&slot));
  slot.lease_owner = 42;
  assert!(owns_lease(&slot));
  slot.lease_owner = 0;
  assert!(!owns_lease(&slot));
}
