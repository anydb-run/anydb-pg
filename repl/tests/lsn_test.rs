//! LSN/TSO mapping, keepalive safety and system identity.

use anydb_pg_proto::PG_EPOCH_UNIX_MICRO;
use anydb_pg_repl::{Error, LsnTsoCodec, TSO_ORDER_MASK, lsn_text, system_id};

#[test]
fn commit_position_is_monotonic_and_reversible() {
  for commit_ts in [1_u64, 42, 1_000_000, TSO_ORDER_MASK] {
    let commit_lsn = LsnTsoCodec::commit_lsn(commit_ts);
    let end_lsn = LsnTsoCodec::end_lsn(commit_ts);
    assert_eq!(commit_lsn, commit_ts << 1);
    assert_eq!(end_lsn, (commit_ts << 1) | 1);
    assert!(commit_lsn < end_lsn);
    assert_eq!(
      LsnTsoCodec::lsn_to_commit_ts(commit_lsn).expect("commit lsn"),
      commit_ts
    );
    assert_eq!(
      LsnTsoCodec::lsn_to_commit_ts(end_lsn).expect("end lsn"),
      commit_ts
    );
    assert_eq!(
      LsnTsoCodec::begin_final_lsn(commit_ts),
      LsnTsoCodec::commit_lsn(commit_ts)
    );
  }
  LsnTsoCodec::assert_commit_ts(TSO_ORDER_MASK).expect("max TSO within mask");
  let err = LsnTsoCodec::assert_commit_ts(TSO_ORDER_MASK + 1).expect_err("overflow TSO");
  assert!(
    matches!(err, Error::TsoOverflow(ts) if ts == TSO_ORDER_MASK + 1),
    "expected TsoOverflow, got {err:?}"
  );
}

#[test]
fn keepalive_never_reaches_the_unflushed_transaction() {
  let unflushed = 900_u64;
  let wal_end = LsnTsoCodec::keepalive_wal_end(unflushed).expect("one flushed transaction");
  assert_eq!(wal_end, (unflushed - 1) << 1);
  assert!(LsnTsoCodec::lsn_to_commit_ts(wal_end).expect("decodable") < unflushed);
  let err = LsnTsoCodec::keepalive_wal_end(0).expect_err("zero unflushed ts");
  assert!(
    matches!(err, Error::BadLsn(0)),
    "expected BadLsn(0), got {err:?}"
  );
}

#[test]
fn commit_time_uses_the_postgres_epoch() {
  let physical_milli = 1_700_000_000_000_u64;
  let commit_ts = physical_milli << anydb_base::TSO_LOGICAL_BIT;
  let micro = LsnTsoCodec::commit_time_micro(commit_ts);
  assert_eq!(micro, (physical_milli as i64) * 1_000 - PG_EPOCH_UNIX_MICRO);
}

#[test]
fn pre_epoch_tso_clamps_commit_time_to_zero() {
  // The mock cluster starts its TSO physical clock at 1,000,000 ms, well
  // before 2000-01-01; PostgreSQL must still receive a non-negative time.
  let commit_ts = 1_000_000_u64 << anydb_base::TSO_LOGICAL_BIT;
  assert_eq!(LsnTsoCodec::commit_time_micro(commit_ts), 0);
}

#[test]
fn system_id_is_bound_to_cluster_and_keyspace() {
  let first = system_id(7, 3);
  assert_eq!(first, system_id(7, 3));
  assert_ne!(first, system_id(7, 4));
  assert_ne!(first, system_id(8, 3));
}

#[test]
fn lsn_rendering_matches_pg_lsn_out() {
  assert_eq!(lsn_text(0x16B6C50), "0/016B6C50");
  assert_eq!(lsn_text(0x1_0000_0000), "1/00000000");
}
