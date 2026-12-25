//! Cluster-wide outbound replication slot state and lease fencing.
//!
//! A slot row lives in `SYS_REPL_SLOT` under
//! `repl_slot_key(org, database, name)`. Every `StandbyStatusUpdate`
//! rewrites `(confirmed_flush_lsn, confirmed_commit_ts, lease epoch)`, and a new
//! worker may only publish after it bumps the epoch. An older worker whose
//! socket survived a `SO_REUSEPORT` rebalance therefore fails the fence instead
//! of racing the new owner.
//!
//! Lease timestamps use PD TSO physical milliseconds, so two stateless compute
//! nodes agree on expiry without sharing a wall clock.

use anydb_catalog::repl_slot_key;
use ihash::hash64;

use crate::{
  backend::fresh_owner_id,
  error::{Error, Result},
  lsn::{LsnTsoCodec, lsn_text},
  reader::Reader,
};

/// Layout version of a persisted slot row.
const SLOT_FORMAT: u8 = 2;

/// Fixed prefix before the variable-length slot name and plugin.
const SLOT_FIXED_LEN: usize = 1 + 8 * 10 + 2 + 2 + 1;

/// PostgreSQL `NAMEDATALEN - 1` byte limit for a slot name.
pub const MAX_IDENT_LEN: usize = anydb_catalog::REPL_NAME_MAX_LEN;

/// Durable state of one logical replication slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotState {
  /// Slot name, stable across reconnects.
  pub name: String,
  /// Output plugin negotiated by `CREATE_REPLICATION_SLOT`.
  pub plugin: String,
  /// Stable 64-bit identity of the slot name, used by the PD barrier and pid.
  pub slot_id: u64,
  /// Non-reusable creation generation persisted for stale cleanup fencing.
  pub creation_gen: u64,
  /// Owning session of a temporary slot; zero for persistent slots.
  pub session_id: u64,
  /// Monotonic lease epoch; every acquisition increments it.
  pub lease_epoch: u64,
  /// Current lease owner, zero when released.
  pub lease_owner: u64,
  /// PD TSO physical-millisecond expiry of the current lease.
  pub lease_until_ms: u64,
  /// Last LSN acknowledged by the subscriber.
  pub confirmed_flush_lsn: u64,
  /// Commit timestamp encoded by `confirmed_flush_lsn`.
  pub confirmed_commit_ts: u64,
  /// Oldest WAL position still needed; equals the creation point here.
  pub restart_lsn: u64,
  /// Snapshot timestamp exported for the initial `COPY`.
  pub snapshot_ts: u64,
  /// Whether two-phase commit messages were negotiated.
  pub two_phase: bool,
  /// Whether the slot survives failover (always true in this cluster store).
  pub failover: bool,
  /// Whether the slot is temporary; temporary slots are still durable so a
  /// `SO_REUSEPORT` hand-off cannot lose the position mid-sync.
  pub temporary: bool,
}

impl SlotState {
  /// Builds a new slot at `consistent_point`, rejecting invalid non-zero LSN positions.
  pub fn try_new(name: &str, plugin: &str, consistent_point: u64) -> Result<Self> {
    let commit_ts = LsnTsoCodec::lsn_to_commit_ts(consistent_point)?;
    Ok(Self {
      name: name.to_owned(),
      plugin: plugin.to_owned(),
      slot_id: slot_id(name),
      creation_gen: fresh_owner_id(),
      session_id: 0,
      lease_epoch: 0,
      lease_owner: 0,
      lease_until_ms: 0,
      confirmed_flush_lsn: consistent_point,
      confirmed_commit_ts: commit_ts,
      restart_lsn: consistent_point,
      snapshot_ts: 0,
      two_phase: false,
      failover: false,
      temporary: false,
    })
  }

  /// Builds a new slot at a validated `consistent_point`.
  ///
  /// # Panics
  ///
  /// Panics if `consistent_point` is an invalid LSN (such as `1`); prefer [`Self::try_new`].
  #[must_use]
  pub fn new(name: &str, plugin: &str, consistent_point: u64) -> Self {
    Self::try_new(name, plugin, consistent_point)
      .unwrap_or_else(|err| panic!("invalid replication slot LSN {consistent_point}: {err}"))
  }

  /// Acquires the slot lease, bumping the fencing epoch.
  ///
  /// Any live lease is rejected, regardless of its owner: a clean finish always
  /// releases `lease_owner`, so a non-zero live owner means another stream is
  /// still publishing and must not be stolen.
  pub fn acquire(&mut self, owner: u64, now_ms: u64, ttl_ms: u64) -> Result<()> {
    if owner == 0 {
      return Err(Error::Corrupt("lease owner is zero"));
    }
    if self.is_live(now_ms) {
      return Err(Error::SlotInUse(self.name.clone()));
    }
    self.lease_epoch = self.lease_epoch.saturating_add(1);
    self.lease_owner = owner;
    self.lease_until_ms = now_ms.saturating_add(ttl_ms);
    Ok(())
  }

  /// Extends the lease of the current owner without reviving an expired lease.
  ///
  /// An owner whose lease already reached its expiry at `now_ms` has lost the
  /// slot even when no successor has bumped the epoch yet, so it must fail
  /// instead of writing a later expiry that would keep the stale stream alive.
  pub fn renew(&mut self, epoch: u64, now_ms: u64, ttl_ms: u64) -> Result<()> {
    self.check_epoch(epoch)?;
    if !self.is_live(now_ms) {
      return Err(Error::LeaseFenced(
        self.name.clone(),
        epoch,
        self.lease_epoch,
      ));
    }
    self.lease_until_ms = now_ms.saturating_add(ttl_ms);
    Ok(())
  }

  /// Validates that the persisted row still belongs to this stream and holds a
  /// live lease at `now_ms`.
  ///
  /// Both lease maintenance and subscriber feedback call this before building
  /// a candidate row, so an expired owner cannot extend its lease or advance
  /// the confirmed position in the window before another stream takes over.
  pub(crate) fn check_lease(&self, persisted: &Self, now_ms: u64) -> Result<()> {
    if persisted.creation_gen != self.creation_gen
      || persisted.session_id != self.session_id
      || persisted.temporary != self.temporary
      || persisted.lease_epoch != self.lease_epoch
      || persisted.lease_owner != self.lease_owner
    {
      return Err(Error::LeaseFenced(
        self.name.clone(),
        self.lease_epoch,
        persisted.lease_epoch,
      ));
    }
    if !persisted.is_live(now_ms) {
      return Err(Error::LeaseFenced(
        self.name.clone(),
        self.lease_epoch,
        persisted.lease_epoch,
      ));
    }
    Ok(())
  }

  /// Rejects a stream whose epoch has been superseded.
  pub fn check_epoch(&self, epoch: u64) -> Result<()> {
    if self.lease_epoch != epoch {
      return Err(Error::LeaseFenced(
        self.name.clone(),
        epoch,
        self.lease_epoch,
      ));
    }
    Ok(())
  }

  /// Releases the lease without discarding the confirmed position.
  pub fn release(&mut self) {
    self.lease_owner = 0;
    self.lease_until_ms = 0;
  }

  /// Whether a live lease exists at `now_ms`.
  #[inline]
  pub fn is_live(&self, now_ms: u64) -> bool {
    self.lease_owner != 0 && self.lease_until_ms > now_ms
  }

  /// Records a subscriber acknowledgement.
  ///
  /// `flush_lsn` must not move backwards; the larger of the old and new value
  /// wins so a duplicated or reordered status frame is harmless.
  pub fn acknowledge(&mut self, flush_lsn: u64) -> Result<()> {
    if flush_lsn < self.confirmed_flush_lsn {
      return Ok(());
    }
    let commit_ts = LsnTsoCodec::lsn_to_commit_ts(flush_lsn)?;
    self.confirmed_flush_lsn = flush_lsn;
    self.confirmed_commit_ts = self.confirmed_commit_ts.max(commit_ts);
    Ok(())
  }

  /// Confirmed flush position rendered in PostgreSQL `pg_lsn` form.
  pub fn confirmed_text(&self) -> String {
    lsn_text(self.confirmed_flush_lsn)
  }

  /// Encodes the row value.
  ///
  /// Rejects a name or plugin longer than `u16::MAX` bytes instead of
  /// truncating the UTF-8 sequence.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(SLOT_FIXED_LEN + self.name.len() + self.plugin.len());
    out.push(SLOT_FORMAT);
    for value in [
      self.slot_id,
      self.creation_gen,
      self.session_id,
      self.lease_epoch,
      self.lease_owner,
      self.lease_until_ms,
      self.confirmed_flush_lsn,
      self.confirmed_commit_ts,
      self.restart_lsn,
      self.snapshot_ts,
    ] {
      out.extend_from_slice(&value.to_be_bytes());
    }
    push_len_str(&mut out, &self.name, "slot name")?;
    push_len_str(&mut out, &self.plugin, "slot plugin")?;
    let flag =
      u8::from(self.two_phase) | (u8::from(self.failover) << 1) | (u8::from(self.temporary) << 2);
    out.push(flag);
    Ok(out)
  }

  /// Decodes a persisted row value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut r = Reader::new(raw);
    if r.u8().ok_or(Error::Corrupt("slot truncated"))? != SLOT_FORMAT {
      return Err(Error::Corrupt("slot format"));
    }
    let next = |r: &mut Reader<'_>| r.u64().ok_or(Error::Corrupt("slot truncated"));
    let slot_id = next(&mut r)?;
    let creation_gen = next(&mut r)?;
    let session_id = next(&mut r)?;
    let lease_epoch = next(&mut r)?;
    let lease_owner = next(&mut r)?;
    let lease_until_ms = next(&mut r)?;
    let confirmed_flush_lsn = next(&mut r)?;
    let confirmed_commit_ts = next(&mut r)?;
    let restart_lsn = next(&mut r)?;
    let snapshot_ts = next(&mut r)?;
    let name = r.u16_string().ok_or(Error::Corrupt("slot name"))?;
    let plugin = r.u16_string().ok_or(Error::Corrupt("slot plugin"))?;
    let flag = r.u8().ok_or(Error::Corrupt("slot flags"))?;
    if !r.is_empty() {
      return Err(Error::Corrupt("slot trailing bytes"));
    }
    Ok(Self {
      name,
      plugin,
      slot_id,
      creation_gen,
      session_id,
      lease_epoch,
      lease_owner,
      lease_until_ms,
      confirmed_flush_lsn,
      confirmed_commit_ts,
      restart_lsn,
      snapshot_ts,
      two_phase: flag & 0x01 != 0,
      failover: flag & 0x02 != 0,
      temporary: flag & 0x04 != 0,
    })
  }
}

/// Durable identity of one slot creation, saved by cleanup lists and guards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SlotIdentity {
  /// Slot name resolving the catalog key.
  pub(crate) name: String,
  /// Stable name hash stored in the row.
  pub(crate) slot_id: u64,
  /// Non-reusable creation generation.
  pub(crate) creation_gen: u64,
  /// Owning session of a temporary slot.
  pub(crate) session_id: u64,
  /// Whether the saved slot was temporary.
  pub(crate) temporary: bool,
}

impl SlotIdentity {
  /// Captures the identity of `state`.
  pub(crate) fn of(state: &SlotState) -> Self {
    Self {
      name: state.name.clone(),
      slot_id: state.slot_id,
      creation_gen: state.creation_gen,
      session_id: state.session_id,
      temporary: state.temporary,
    }
  }

  /// Whether `state` is still the exact slot creation this identity captured.
  #[inline]
  pub(crate) fn matches(&self, state: &SlotState) -> bool {
    self.name == state.name
      && self.slot_id == state.slot_id
      && self.creation_gen == state.creation_gen
      && self.session_id == state.session_id
      && self.temporary == state.temporary
  }
}

/// Validates a slot or snapshot name against PostgreSQL's identifier limit.
pub fn validate_ident(name: &str) -> Result<()> {
  if name.is_empty() {
    return Err(Error::Syntax("empty replication name".into()));
  }
  if name.len() > MAX_IDENT_LEN {
    return Err(Error::Syntax(format!(
      "replication name exceeds {MAX_IDENT_LEN} bytes"
    )));
  }
  Ok(())
}

/// Stable slot identity hashed from its name.
///
/// The catalog key locates the row by the full name; this digest only names
/// the PD barrier and the synthetic replication pid.
#[inline]
pub fn slot_id(name: &str) -> u64 {
  hash64(name.as_bytes())
}

/// Catalog key of one slot, located by its complete name.
#[inline]
pub fn slot_key(org_id: u64, db_id: u64, name: &str) -> Vec<u8> {
  repl_slot_key(org_id, db_id, name)
}

/// Namespaced PD GC barrier identifier of one slot.
///
/// The keyspace, engine, organisation and database prefixes keep two
/// keyspaces, engines, organisations or databases with the same slot name
/// from overwriting each other's protected timestamp, and the creation
/// generation keeps a rebuilt slot from sharing its barrier with a stale
/// deletion.
pub fn service_id(
  keyspace_id: u32,
  org_id: u64,
  db_id: u64,
  slot_id: u64,
  creation_gen: u64,
) -> String {
  format!("anydb_ks{keyspace_id}_pg_o{org_id}_d{db_id}_slot_{slot_id}_gen_{creation_gen}",)
}

/// Safe point requested from PD for a confirmed flush position.
///
/// One timestamp below the confirmed commit protects the historical snapshot
/// and `OldValue` reads that the slot may still need.
#[inline]
pub fn safe_point(confirmed_commit_ts: u64) -> u64 {
  confirmed_commit_ts.saturating_sub(1)
}

/// Appends a `u16`-length-prefixed UTF-8 string, rejecting values above `u16::MAX` bytes.
pub(crate) fn push_len_str(out: &mut Vec<u8>, text: &str, label: &'static str) -> Result<()> {
  let len = u16::try_from(text.len())
    .map_err(|_| Error::Syntax(format!("{label} exceeds {} bytes", u16::MAX)))?;
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(text.as_bytes());
  Ok(())
}
