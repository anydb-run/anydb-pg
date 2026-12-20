//! Durable per-table initial-copy phases and applied LSN of inbound subscriptions.

use core::{result::Result as StdResult, str};

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::sub_lease_key;

/// Wire version of a persisted subscription sync row.
const SUB_SYNC_WIRE_VER: u8 = 1;
/// Marker suffix distinguishing sync rows from `SYS_SUB_LEASE` lease rows.
const SUB_SYNC_KEY_TAG: &[u8] = b"sync";
/// Fixed bytes of one serialized table entry besides its two names.
const SUB_SYNC_ENTRY_MIN_LEN: usize = 2 * 4 + 1;

/// Initial-copy synchronization phase of one replicated table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubTablePhase {
  /// Table discovered and not yet copied.
  Init,
  /// Snapshot `COPY` is in progress.
  DataCopy,
  /// Snapshot `COPY` finished and incremental streaming applies.
  Ready,
}

impl SubTablePhase {
  /// Stable one-byte wire tag.
  #[inline]
  const fn code(self) -> u8 {
    match self {
      Self::Init => 0,
      Self::DataCopy => 1,
      Self::Ready => 2,
    }
  }

  /// Decodes one wire tag.
  #[inline]
  fn from_code(code: u8) -> Option<Self> {
    match code {
      0 => Some(Self::Init),
      1 => Some(Self::DataCopy),
      2 => Some(Self::Ready),
      _ => None,
    }
  }
}

/// Durable synchronization phase of one subscription table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubTableSyncState {
  /// Schema name reported by the publisher.
  pub schema: String,
  /// Table name reported by the publisher.
  pub table: String,
  /// Current initial-copy phase.
  pub phase: SubTablePhase,
}

/// Durable per-table phases and applied LSN of one inbound subscription.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubscriptionSyncState {
  /// Last publisher LSN acknowledged by a committed inbound transaction.
  pub applied_lsn: u64,
  /// Synchronization phases of the tables known to this subscription.
  pub table_li: Vec<SubTableSyncState>,
}

/// Raw TiKV key of one subscription's durable synchronization row.
///
/// The row lives beside inbound subscription leases in `SYS_SUB_LEASE`, with a
/// distinct suffix so it can never alias a lease key. It sits outside the CDC
/// metadata window because every applied transaction advances it.
#[must_use]
pub fn subscription_state_key(org_id: OrgId, db_id: DatabaseId, sub_oid: u32) -> Vec<u8> {
  let mut key = sub_lease_key(org_id.get(), db_id.get(), u64::from(sub_oid));
  key.extend_from_slice(SUB_SYNC_KEY_TAG);
  key
}

impl SubscriptionSyncState {
  /// Phase recorded for one table, or `None` before the table is registered.
  #[must_use]
  pub fn table_phase(&self, schema: &str, table: &str) -> Option<SubTablePhase> {
    self
      .table_li
      .iter()
      .find(|entry| entry.schema == schema && entry.table == table)
      .map(|entry| entry.phase)
  }

  /// Records one table's phase, inserting the table row when absent.
  pub fn set_table_phase(&mut self, schema: &str, table: &str, phase: SubTablePhase) {
    if let Some(entry) = self
      .table_li
      .iter_mut()
      .find(|entry| entry.schema == schema && entry.table == table)
    {
      entry.phase = phase;
      return;
    }
    self.table_li.push(SubTableSyncState {
      schema: schema.to_owned(),
      table: table.to_owned(),
      phase,
    });
  }

  /// Whether one table already completed its snapshot copy.
  #[must_use]
  pub fn is_table_ready(&self, schema: &str, table: &str) -> bool {
    self.table_phase(schema, table) == Some(SubTablePhase::Ready)
  }

  /// Tables of `table_li` that still need the initial snapshot copy.
  #[must_use]
  pub fn pending_table_li(&self, table_li: &[(String, String)]) -> Vec<(String, String)> {
    table_li
      .iter()
      .filter(|(schema, table)| !self.is_table_ready(schema, table))
      .cloned()
      .collect()
  }

  /// Resets every table phase so a recreated slot recopies from the start.
  pub fn reset_phases(&mut self) {
    self.table_li.clear();
  }

  /// Serializes this row into a versioned binary payload.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut w = Vec::with_capacity(13 + self.table_li.len() * 32);
    w.push(SUB_SYNC_WIRE_VER);
    w.extend_from_slice(&self.applied_lsn.to_be_bytes());
    let cnt = u32::try_from(self.table_li.len()).unwrap_or(u32::MAX);
    w.extend_from_slice(&cnt.to_be_bytes());
    for entry in &self.table_li {
      for text in [entry.schema.as_str(), entry.table.as_str()] {
        let len = u32::try_from(text.len()).unwrap_or(u32::MAX);
        w.extend_from_slice(&len.to_be_bytes());
        if len != u32::MAX {
          w.extend_from_slice(text.as_bytes());
        }
      }
      w.push(entry.phase.code());
    }
    w
  }

  /// Decodes a binary payload produced by [`Self::encode`].
  ///
  /// # Errors
  ///
  /// Returns a static description when the payload is truncated, carries an
  /// unknown version or phase, or contains invalid UTF-8.
  pub fn decode(raw: &[u8]) -> StdResult<Self, &'static str> {
    let mut pos = 0_usize;
    match next_u8(raw, &mut pos)? {
      SUB_SYNC_WIRE_VER => {}
      _ => return Err("unsupported subscription sync version"),
    }
    let applied_lsn = next_u64(raw, &mut pos)?;
    let cnt = next_u32(raw, &mut pos)? as usize;
    if cnt > (raw.len().saturating_sub(pos)) / SUB_SYNC_ENTRY_MIN_LEN {
      return Err("subscription sync table count exceeds payload");
    }
    let mut table_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      let schema = next_str(raw, &mut pos)?;
      let table = next_str(raw, &mut pos)?;
      let code = next_u8(raw, &mut pos)?;
      let phase = SubTablePhase::from_code(code).ok_or("invalid subscription sync phase")?;
      table_li.push(SubTableSyncState {
        schema,
        table,
        phase,
      });
    }
    if pos != raw.len() {
      return Err("trailing bytes in subscription sync payload");
    }
    Ok(Self {
      applied_lsn,
      table_li,
    })
  }
}

fn next_u8(raw: &[u8], pos: &mut usize) -> StdResult<u8, &'static str> {
  let byte = raw
    .get(*pos)
    .copied()
    .ok_or("truncated subscription sync payload")?;
  *pos += 1;
  Ok(byte)
}

fn next_u32(raw: &[u8], pos: &mut usize) -> StdResult<u32, &'static str> {
  let end = pos
    .checked_add(4)
    .ok_or("subscription sync payload offset overflow")?;
  let slice = raw
    .get(*pos..end)
    .ok_or("truncated subscription sync payload")?;
  *pos = end;
  Ok(u32::from_be_bytes(
    slice
      .try_into()
      .map_err(|_| "truncated subscription sync payload")?,
  ))
}

fn next_u64(raw: &[u8], pos: &mut usize) -> StdResult<u64, &'static str> {
  let end = pos
    .checked_add(8)
    .ok_or("subscription sync payload offset overflow")?;
  let slice = raw
    .get(*pos..end)
    .ok_or("truncated subscription sync payload")?;
  *pos = end;
  Ok(u64::from_be_bytes(
    slice
      .try_into()
      .map_err(|_| "truncated subscription sync payload")?,
  ))
}

fn next_str(raw: &[u8], pos: &mut usize) -> StdResult<String, &'static str> {
  let len = next_u32(raw, pos)? as usize;
  let end = pos
    .checked_add(len)
    .ok_or("subscription sync payload offset overflow")?;
  let slice = raw
    .get(*pos..end)
    .ok_or("truncated subscription sync payload")?;
  *pos = end;
  str::from_utf8(slice)
    .map(str::to_owned)
    .map_err(|_| "invalid utf8 in subscription sync payload")
}
