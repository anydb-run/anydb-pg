//! Streaming replication frames and the `pgoutput` logical decoding codec.
//!
//! A logical replication connection exchanges `CopyData` frames after
//! `START_REPLICATION`. The payload inside one `CopyData` frame starts with a
//! one-byte replication tag ([`ReplMsg`]); the server's `XLogData` payload is
//! itself a `pgoutput` message ([`PgOutputMsg`]) whose layout depends on the
//! negotiated `proto_version` 1 through 4.
//!
//! Every decoder borrows strings and column bytes directly from the received
//! frame, and every count is validated before a vector is allocated.

mod message;
mod pgoutput;
mod util;

use core::{fmt, str::FromStr};

use crate::error::{ProtoError, Result};

/// `Relation` column flag: the column is part of the replica identity key.
pub const COLUMN_FLAG_PART_OF_KEY: u8 = 0x01;

/// A PostgreSQL log sequence number.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PgLsn(pub u64);

impl PgLsn {
  /// Wraps a raw LSN.
  #[inline]
  pub const fn new(raw: u64) -> Self {
    Self(raw)
  }

  /// Raw 64-bit LSN.
  #[inline]
  pub const fn as_u64(self) -> u64 {
    self.0
  }
}

impl fmt::Display for PgLsn {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{:X}/{:08X}", self.0 >> 32, self.0 as u32)
  }
}

impl FromStr for PgLsn {
  type Err = ProtoError;

  fn from_str(text: &str) -> Result<Self> {
    let (hi, lo) = text.split_once('/').ok_or(ProtoError::BadValue("pg lsn"))?;
    if hi.is_empty() || lo.is_empty() || hi.len() > 8 || lo.len() > 8 {
      return Err(ProtoError::BadValue("pg lsn"));
    }
    let hi = u32::from_str_radix(hi, 16).map_err(|_| ProtoError::BadValue("pg lsn"))?;
    let lo = u32::from_str_radix(lo, 16).map_err(|_| ProtoError::BadValue("pg lsn"))?;
    Ok(Self((u64::from(hi) << 32) | u64::from(lo)))
  }
}

/// One frame on the `CopyBoth` replication stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplMsg<'a> {
  /// WAL data from the publisher (`'w'`).
  XLogData {
    /// First WAL position covered by the payload.
    wal_start: u64,
    /// End WAL position after the payload.
    wal_end: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// `pgoutput` message bytes.
    data: &'a [u8],
  },
  /// Publisher heartbeat (`'k'`).
  PrimaryKeepalive {
    /// Current end WAL position.
    wal_end: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// Whether the subscriber should answer immediately.
    reply_requested: bool,
  },
  /// Subscriber progress report (`'r'`).
  StandbyStatusUpdate {
    /// WAL written locally.
    write_lsn: u64,
    /// WAL flushed locally.
    flush_lsn: u64,
    /// WAL applied locally.
    apply_lsn: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    reply_time: i64,
    /// Whether the subscriber wants an immediate heartbeat.
    reply_requested: bool,
  },
  /// Subscriber hot-standby feedback (`'h'`).
  HotStandbyFeedback {
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// Oldest running transaction.
    xmin: u32,
    /// Epoch of `xmin`.
    xmin_epoch: u32,
    /// Oldest catalog transaction.
    catalog_xmin: u32,
    /// Epoch of `catalog_xmin`.
    catalog_xmin_epoch: u32,
  },
}

/// `pgoutput` protocol version negotiated by `START_REPLICATION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum PgOutputVersion {
  /// Transactional messages only.
  V1 = 1,
  /// Streaming transactions.
  V2 = 2,
  /// Streaming with two-phase commit.
  V3 = 3,
  /// Parallel streaming with the extended abort record.
  V4 = 4,
}

impl PgOutputVersion {
  /// Decodes a `proto_version` value in `1..=4`.
  pub const fn from_u8(value: u8) -> Option<Self> {
    match value {
      1 => Some(Self::V1),
      2 => Some(Self::V2),
      3 => Some(Self::V3),
      4 => Some(Self::V4),
      _ => None,
    }
  }

  /// Wire value of the version.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }
}

/// One column of a `Relation` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOutputColumn<'a> {
  /// Column flag; [`COLUMN_FLAG_PART_OF_KEY`] marks a replica identity key.
  pub flag: u8,
  /// Column name.
  pub name: &'a str,
  /// Publisher type OID.
  pub data_type: u32,
  /// Type modifier, `-1` when unspecified.
  pub type_modifier: i32,
}

impl PgOutputColumn<'_> {
  /// Whether the column belongs to the replica identity key.
  #[inline]
  pub const fn is_part_of_key(self) -> bool {
    self.flag & COLUMN_FLAG_PART_OF_KEY != 0
  }
}

/// One column value in a `TupleData`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TupleValue<'a> {
  /// SQL NULL (`'n'`).
  Null,
  /// Unchanged TOAST value (`'u'`).
  Toast,
  /// Text representation (`'t'`).
  Text(&'a [u8]),
  /// Binary representation (`'b'`).
  Binary(&'a [u8]),
}

/// A decoded `TupleData` record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TupleData<'a> {
  /// Column values in relation order.
  pub col_li: Vec<TupleValue<'a>>,
}

/// Old tuple carried by `Update` and `Delete`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OldTuple<'a> {
  /// Replica identity key tuple (`'K'`).
  Key(TupleData<'a>),
  /// Full old tuple (`'O'`).
  Full(TupleData<'a>),
}

/// One `pgoutput` logical decoding message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputMsg<'a> {
  /// Transaction start (`'B'`).
  Begin {
    /// Final LSN of the transaction.
    final_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
    /// Transaction id.
    xid: u32,
  },
  /// Transaction end (`'C'`).
  Commit {
    /// Commit flag.
    flag: u8,
    /// Commit LSN.
    commit_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
  },
  /// Origin of the changes (`'O'`).
  Origin {
    /// Commit LSN on the origin node.
    origin_lsn: u64,
    /// Origin name.
    name: &'a str,
  },
  /// Logical decoding message (`'M'`).
  Message {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Message flags; bit `0x01` marks a transactional message.
    flag: u8,
    /// LSN of the message.
    lsn: u64,
    /// Message prefix.
    prefix: &'a str,
    /// Message content; `None` when the publisher sent a NULL body.
    content: Option<&'a [u8]>,
  },
  /// Extension type announcement (`'Y'`).
  Type {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Publisher type OID.
    remote_oid: u32,
    /// Type schema.
    nspname: &'a str,
    /// Type name.
    typname: &'a str,
  },
  /// Relation metadata (`'R'`).
  Relation {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// Relation schema.
    nspname: &'a str,
    /// Relation name.
    relname: &'a str,
    /// Replica identity setting.
    replica_identity: u8,
    /// Column metadata.
    col_li: Vec<PgOutputColumn<'a>>,
  },
  /// Two-phase prepare start (`'b'`, v3).
  BeginPrepare {
    /// Final LSN of the transaction.
    final_lsn: u64,
    /// End LSN of the prepare record.
    end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Row insert (`'I'`).
  Insert {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// New tuple.
    tuple: TupleData<'a>,
  },
  /// Row update (`'U'`).
  Update {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// Optional old tuple.
    old: Option<OldTuple<'a>>,
    /// New tuple.
    tuple: TupleData<'a>,
  },
  /// Row delete (`'D'`).
  Delete {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Relation OID.
    rel_id: u32,
    /// Replica identity tuple.
    old: OldTuple<'a>,
  },
  /// Table truncation (`'T'`).
  Truncate {
    /// Streaming transaction id immediately after tag from protocol v2.
    stream_xid: Option<u32>,
    /// Truncate options.
    opt: u8,
    /// Truncated relation OIDs.
    rel_id_li: Vec<u32>,
  },
  /// Streaming transaction start (`'S'`, v2).
  StreamStart {
    /// Transaction id.
    xid: u32,
    /// Whether this is the first segment.
    first_seg: u8,
  },
  /// Streaming transaction end (`'E'`, v2).
  StreamStop,
  /// Streaming transaction commit (`'c'`, v2).
  StreamCommit {
    /// Transaction id.
    xid: u32,
    /// Commit flag.
    flag: u8,
    /// Commit LSN.
    commit_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
  },
  /// Streaming transaction abort (`'A'`, v2; extended in v4).
  StreamAbort {
    /// Transaction id.
    xid: u32,
    /// Subtransaction id.
    subxid: u32,
    /// Abort LSN; present from v4.
    abort_lsn: Option<u64>,
    /// Abort time in microseconds since the PostgreSQL epoch; present from v4.
    abort_time: Option<i64>,
  },
  /// Two-phase prepare (`'P'`, v3).
  Prepare {
    /// Prepare flag.
    flag: u8,
    /// Prepare LSN.
    prepare_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Prepared transaction commit (`'K'`, v3).
  CommitPrepared {
    /// Commit flag.
    flag: u8,
    /// Commit LSN.
    commit_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Commit time in microseconds since the PostgreSQL epoch.
    commit_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Prepared transaction rollback (`'r'`, v3).
  RollbackPrepared {
    /// Rollback flag.
    flag: u8,
    /// Prepare end LSN.
    prepare_end_lsn: u64,
    /// Rollback end LSN.
    rollback_end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Rollback time in microseconds since the PostgreSQL epoch.
    rollback_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
  /// Streaming two-phase prepare (`'p'`, v3).
  ///
  /// The wire layout is identical to `Prepare`: the flag precedes the LSN
  /// fields and the global id.
  StreamPrepare {
    /// Prepare flag.
    flag: u8,
    /// Prepare LSN.
    prepare_lsn: u64,
    /// End LSN.
    end_lsn: u64,
    /// Prepare time in microseconds since the PostgreSQL epoch.
    prepare_time: i64,
    /// Transaction id.
    xid: u32,
    /// Global transaction id.
    gid: &'a str,
  },
}
