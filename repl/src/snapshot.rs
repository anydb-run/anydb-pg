//! Cluster-wide replication snapshots used by `CREATE SUBSCRIPTION ... COPY`.
//!
//! `CREATE_REPLICATION_SLOT ... (SNAPSHOT 'export')` writes one
//! `SYS_REPL_SNAPSHOT` row that any worker core can read. A `tablesync` worker
//! that lands on a different core therefore resolves the same `snapshot_ts` and
//! reads an identical snapshot instead of falling back to a core-local value.

use anydb_catalog::repl_snapshot_key;

use crate::{
  error::{Error, Result},
  reader::Reader,
};

/// Layout version of a persisted snapshot row.
const SNAPSHOT_FORMAT: u8 = 1;

/// What `CREATE_REPLICATION_SLOT` asked the publisher to do with a snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SnapshotAction {
  /// Reuse an existing cluster-wide snapshot.
  Use,
  /// Export a new cluster-wide snapshot.
  #[default]
  Export,
  /// Do not take a snapshot.
  Nothing,
}

impl SnapshotAction {
  /// Parses the option value `'use'`, `'export'` or `'nothing'`.
  pub fn parse(value: &str) -> Result<Self> {
    if value.eq_ignore_ascii_case("use") {
      Ok(Self::Use)
    } else if value.eq_ignore_ascii_case("export") {
      Ok(Self::Export)
    } else if value.eq_ignore_ascii_case("nothing") {
      Ok(Self::Nothing)
    } else {
      Err(Error::Syntax(format!("unknown SNAPSHOT action {value}")))
    }
  }

  /// Wire spelling used in diagnostics.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Use => "use",
      Self::Export => "export",
      Self::Nothing => "nothing",
    }
  }
}

/// Durable snapshot bookkeeping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRecord {
  /// Exported snapshot name; the slot name by convention.
  pub name: String,
  /// TiKV timestamp the snapshot reads at.
  pub snapshot_ts: u64,
  /// Owner lease that exported the snapshot.
  pub owner_lease: u64,
  /// Expiry in PD TSO physical milliseconds.
  pub ttl_ms: u64,
  /// Creating database.
  pub db_id: u64,
}

impl SnapshotRecord {
  /// Builds an exported snapshot record.
  #[must_use]
  pub fn new(name: &str, snapshot_ts: u64, owner_lease: u64, ttl_ms: u64, db_id: u64) -> Self {
    Self {
      name: name.to_owned(),
      snapshot_ts,
      owner_lease,
      ttl_ms,
      db_id,
    }
  }

  /// Whether the record is still valid at `now_ms`.
  #[inline]
  pub fn is_live(&self, now_ms: u64) -> bool {
    self.ttl_ms > now_ms
  }

  /// Encodes the row value.
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 8 * 4 + 2 + self.name.len());
    out.push(SNAPSHOT_FORMAT);
    out.extend_from_slice(&self.snapshot_ts.to_be_bytes());
    out.extend_from_slice(&self.owner_lease.to_be_bytes());
    out.extend_from_slice(&self.ttl_ms.to_be_bytes());
    out.extend_from_slice(&self.db_id.to_be_bytes());
    let len = u16::try_from(self.name.len()).unwrap_or_else(|_| floor_boundary(&self.name));
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&self.name.as_bytes()[..usize::from(len)]);
    out
  }

  /// Decodes a persisted row value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut r = Reader::new(raw);
    if r.u8().ok_or(Error::Corrupt("snapshot truncated"))? != SNAPSHOT_FORMAT {
      return Err(Error::Corrupt("snapshot format"));
    }
    let next = |r: &mut Reader<'_>| r.u64().ok_or(Error::Corrupt("snapshot truncated"));
    let snapshot_ts = next(&mut r)?;
    let owner_lease = next(&mut r)?;
    let ttl_ms = next(&mut r)?;
    let db_id = next(&mut r)?;
    let name = r.u16_string().ok_or(Error::Corrupt("snapshot name"))?;
    if !r.is_empty() {
      return Err(Error::Corrupt("snapshot trailing bytes"));
    }
    Ok(Self {
      name,
      snapshot_ts,
      owner_lease,
      ttl_ms,
      db_id,
    })
  }
}

/// Catalog key of one exported snapshot, located by its complete name.
#[inline]
pub fn snapshot_key(org_id: u64, db_id: u64, name: &str) -> Vec<u8> {
  repl_snapshot_key(org_id, db_id, name)
}

/// Largest UTF-8 character boundary at or below `u16::MAX`.
fn floor_boundary(text: &str) -> u16 {
  let mut end = text.len().min(usize::from(u16::MAX));
  while end > 0 && !text.is_char_boundary(end) {
    end -= 1;
  }
  u16::try_from(end).unwrap_or(0)
}
