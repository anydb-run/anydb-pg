//! Deterministic total-order mapping between TiKV commit timestamps and
//! PostgreSQL log sequence numbers.
//!
//! TiKV allocates a monotonically increasing 64-bit TSO whose physical part is
//! Unix milliseconds and whose low [`anydb_base::TSO_LOGICAL_BIT`] bits are a
//! logical counter. A commit timestamp is therefore a dense total order over
//! committed transactions. PostgreSQL only needs an LSN to be monotonic, so the
//! codec maps
//!
//! ```text
//! begin.final_lsn  = commit_ts << 1
//! commit.commit_lsn = commit_ts << 1
//! commit.end_lsn    = (commit_ts << 1) | 1
//! ```
//!
//! The low bit reserves one position for the commit record itself, which keeps
//! `commit_lsn < end_lsn`. Because the shift uses only one bit, the full 63-bit
//! commit timestamp fits a `u64` LSN without collision; with 18 logical bits
//! that leaves 45 physical millisecond bits, valid until the year 3084.

use anydb_base::now_us;
use anydb_pg_proto::PG_EPOCH_UNIX_MICRO;
use ihash::hash64;

use crate::error::{Error, Result};

/// Number of low TiKV TSO bits that form the replication order.
pub const TSO_ORDER_BIT_CNT: u32 = 63;

/// Largest commit timestamp the LSN mapping can represent.
pub const TSO_ORDER_MASK: u64 = u64::MAX >> 1;

/// Marker bit that distinguishes the commit record position.
const COMMIT_TAG: u64 = 1;

/// TiKV to PostgreSQL LSN bijection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LsnTsoCodec;

impl LsnTsoCodec {
  /// Rejects a commit timestamp outside the advertised 63-bit window.
  ///
  /// A deployment runs this assertion once during startup so an unexpected PD
  /// clock change cannot silently alias two transactions onto one LSN.
  pub const fn assert_commit_ts(commit_ts: u64) -> Result<u64> {
    if commit_ts > TSO_ORDER_MASK {
      return Err(Error::TsoOverflow(commit_ts));
    }
    Ok(commit_ts)
  }

  /// LSN written into `Begin.final_lsn` and `Commit.commit_lsn`.
  #[inline]
  pub const fn commit_lsn(commit_ts: u64) -> u64 {
    commit_ts << 1
  }

  /// LSN written into `Commit.end_lsn`.
  #[inline]
  pub const fn end_lsn(commit_ts: u64) -> u64 {
    (commit_ts << 1) | COMMIT_TAG
  }

  /// Alias of [`Self::commit_lsn`] that documents the `Begin` field name.
  #[inline]
  pub const fn begin_final_lsn(commit_ts: u64) -> u64 {
    Self::commit_lsn(commit_ts)
  }

  /// Recovers the commit timestamp of an LSN produced by this codec.
  ///
  /// The commit tag is accepted as well, so a subscriber's `flush_lsn` may be
  /// either `commit_lsn` or `end_lsn`.
  pub const fn lsn_to_commit_ts(lsn: u64) -> Result<u64> {
    let commit_ts = lsn >> 1;
    if commit_ts > TSO_ORDER_MASK {
      return Err(Error::BadLsn(lsn));
    }
    if commit_ts == 0 && lsn & COMMIT_TAG != 0 {
      return Err(Error::BadLsn(lsn));
    }
    Ok(commit_ts)
  }

  /// Safe `PrimaryKeepalive.wal_end` for the oldest unflushed transaction.
  ///
  /// The value is strictly below `min_unflushed_commit_ts`, so a keepalive can
  /// never acknowledge a transaction whose buffers have not reached the
  /// subscriber.
  pub const fn keepalive_wal_end(min_unflushed_commit_ts: u64) -> Result<u64> {
    match min_unflushed_commit_ts.checked_sub(1) {
      Some(safe_ts) => Ok(Self::commit_lsn(safe_ts)),
      None => Err(Error::BadLsn(0)),
    }
  }

  /// Whether `lsn` sits on a commit-record boundary.
  #[inline]
  pub const fn is_commit_lsn(lsn: u64) -> bool {
    lsn & COMMIT_TAG == 0
  }

  /// PostgreSQL epoch microseconds for one TiKV commit timestamp.
  ///
  /// TiKV TSO physical bits are Unix milliseconds; PostgreSQL pgoutput carries
  /// Unix microseconds relative to 2000-01-01.
  pub fn commit_time_micro(commit_ts: u64) -> i64 {
    let physical_ms = (commit_ts >> anydb_base::TSO_LOGICAL_BIT) as i64;
    // A mock or non-epoch TSO can predate 2000-01-01 and make the difference
    // negative; PostgreSQL timestamps start at the 2000 epoch, so clamp it.
    physical_ms
      .saturating_mul(1_000)
      .saturating_sub(PG_EPOCH_UNIX_MICRO)
      .max(0)
  }

  /// PostgreSQL epoch microseconds for the current wall clock.
  pub fn now_micro() -> i64 {
    now_us().saturating_sub(PG_EPOCH_UNIX_MICRO)
  }
}

/// Stable `IDENTIFY_SYSTEM.systemid` bound to one PD cluster and keyspace.
///
/// Hashing hides the PD cluster identifier and keeps two keyspaces of the same
/// cluster from sharing a system id, which would let a subscriber attach to the
/// wrong stream.
#[inline]
pub fn system_id(cluster_id: u64, keyspace_id: u32) -> u64 {
  let mut raw = [0_u8; 12];
  raw[..8].copy_from_slice(&cluster_id.to_be_bytes());
  raw[8..].copy_from_slice(&keyspace_id.to_be_bytes());
  hash64(&raw)
}

/// Splits an LSN into its high 32 bits for `%X/%08X` rendering.
#[inline]
pub fn lsn_split(lsn: u64) -> (u32, u32) {
  ((lsn >> 32) as u32, lsn as u32)
}

/// Renders an LSN exactly as PostgreSQL `pg_lsn_out` does.
pub fn lsn_text(lsn: u64) -> String {
  let (hi, lo) = lsn_split(lsn);
  format!("{hi:X}/{lo:08X}")
}
