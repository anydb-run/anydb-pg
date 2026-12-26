//! Outbound `pgoutput` sink driven by the shared `engine/cdc` change stream.
//!
//! [`PgReplSink`] is the concrete [`ReplSinkSpi`](anydb_cdc::ReplSinkSpi)
//! client of `anydb_cdc`: it
//! consumes an already ordered, old-value-complete `LogicalBatch` and encodes
//! `pgoutput` v1-v4 frames. Ordering, the `OldValueCache` fallback and the
//! anti-loop `txn_source` filter stay in `engine/cdc`; this module only keeps
//! the PostgreSQL wire rules, the slot lease and its GC barrier watermark.
//!
//! The encoding rules live in sibling modules: row projection in [`row`],
//! relation caching in [`relation`], frame buffering in [`frame`], lease and
//! PD barrier maintenance in [`lease`], and the
//! [`ReplSinkSpi`](anydb_cdc::ReplSinkSpi) entry points in [`encode`].

use std::{collections::VecDeque, hash::Hash, mem::size_of, rc::Rc};

use anydb_base::now_us;
use anydb_cdc::{CdcChange, CdcOrigin, LogicalMutation, MutationChange, OwnedMutation};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion};
use ihash::{HashSet, HashSetExt};
use wsieve::WSieve;

use crate::{
  backend::{ChangeBatch, ReplBackend, ReplConfig},
  command::Origin,
  error::{Error, Result},
  lsn::LsnTsoCodec,
  pgoutput::TypeAnnouncer,
  publisher::StreamSetup,
  slot::{SlotState, service_id, slot_key},
};

mod encode;
mod frame;
mod lease;
mod relation;
mod row;

use lease::SlotLeaseGuard;
use relation::CachedRelation;

/// Upper bound of every per-stream descriptor cache.
pub(super) const CACHE_LIMIT: usize = 4096;
/// Byte budget of cached schema names per stream.
pub(super) const SCHEMA_CACHE_BYTE_LIMIT: usize = 1 << 20;
/// Byte budget of cached relation descriptors per stream.
pub(super) const RELATION_CACHE_BYTE_LIMIT: usize = 16 << 20;
/// Byte budget of the sent-relation announcement set per stream.
pub(super) const RELATION_SENT_BYTE_LIMIT: usize = CACHE_LIMIT * size_of::<i64>();

/// Capacity of a freshly allocated frame buffer.
const FRAME_BUFFER_CAPACITY: usize = 34;

/// Upper bound of the drained frame-buffer pool.
const RECYCLE_LIMIT: usize = 16;

/// PostgreSQL row operation carried by one logical mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOp {
  /// A new row.
  Insert,
  /// A row replacing an existing one.
  Update,
  /// A removed row.
  Delete,
}

/// One row-level change borrowed from a CDC mutation or event.
#[derive(Debug, Clone, Copy)]
pub struct RowChange<'a> {
  /// Insert, update or delete.
  pub op: RowOp,
  /// Logical row key.
  pub key: &'a [u8],
  /// After-image for an insert or update.
  pub value: Option<&'a [u8]>,
  /// Before-image when the CDC pipeline supplied one.
  pub old_value: Option<&'a [u8]>,
  /// Anti-loop origin tag.
  pub origin: CdcOrigin,
}

impl<'a> RowChange<'a> {
  /// Projects one owned CDC change.
  #[must_use]
  pub fn from_change(change: &'a CdcChange) -> Self {
    let op = match (&change.change, change.old_value.as_deref()) {
      (OwnedMutation::Delete, _) => RowOp::Delete,
      (OwnedMutation::Put(_), Some(_)) => RowOp::Update,
      (OwnedMutation::Put(_), None) => RowOp::Insert,
    };
    Self {
      op,
      key: &change.key,
      value: change.value(),
      old_value: change.old_value.as_deref(),
      origin: change.origin,
    }
  }

  /// Projects one shared `engine/cdc` mutation.
  #[must_use]
  pub fn from_mutation(mutation: &'a LogicalMutation<'a>) -> Self {
    let op = match (mutation.change, mutation.old_value) {
      (MutationChange::Delete, _) => RowOp::Delete,
      (MutationChange::Put(_), Some(_)) => RowOp::Update,
      (MutationChange::Put(_), None) => RowOp::Insert,
    };
    Self {
      op,
      key: mutation.key,
      value: mutation.value(),
      old_value: mutation.old_value,
      origin: mutation.origin,
    }
  }
}

/// Outbound transaction encoding state.
///
/// The deferred `Begin`, the emitted `Begin`/`StreamStart` and the streaming
/// variant used to be five independent fields. The variants now make the
/// legal order explicit and keep the streaming xid only where it is valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundTxnState {
  /// No outbound transaction is being encoded.
  Idle,
  /// `Begin` is deferred until the first in-scope row or truncate.
  PendingBegin {
    /// Commit timestamp of the transaction.
    commit_ts: u64,
    /// Start timestamp carried by the mutation.
    start_ts: u64,
    /// Whether the negotiated stream uses the v2 streaming protocol.
    streaming: bool,
  },
  /// `Begin` was emitted for a plain transaction.
  Begun {
    /// Commit timestamp of the transaction.
    commit_ts: u64,
  },
  /// `StreamStart` was emitted for a streamed transaction.
  Streaming {
    /// Commit timestamp of the transaction.
    commit_ts: u64,
    /// Transaction id carried by every in-stream message.
    xid: u32,
  },
}

impl OutboundTxnState {
  /// Commit timestamp of the transaction that already emitted its opener.
  #[inline]
  pub const fn begun_commit_ts(self) -> Option<u64> {
    match self {
      Self::Begun { commit_ts } | Self::Streaming { commit_ts, .. } => Some(commit_ts),
      Self::Idle | Self::PendingBegin { .. } => None,
    }
  }

  /// Commit timestamp of either the pending or the emitted transaction.
  #[inline]
  pub const fn commit_ts(self) -> Option<u64> {
    match self {
      Self::PendingBegin { commit_ts, .. }
      | Self::Begun { commit_ts }
      | Self::Streaming { commit_ts, .. } => Some(commit_ts),
      Self::Idle => None,
    }
  }

  /// Transaction id carried by a streaming transaction.
  #[inline]
  pub const fn active_xid(self) -> Option<u32> {
    match self {
      Self::Streaming { xid, .. } => Some(xid),
      Self::Idle | Self::PendingBegin { .. } | Self::Begun { .. } => None,
    }
  }

  /// Whether the current transaction streams its segments.
  #[inline]
  pub const fn is_streaming(self) -> bool {
    matches!(self, Self::Streaming { .. })
  }
}

/// Outbound PostgreSQL replication sink bound to one slot and session.
pub struct PgReplSink<B: ReplBackend + 'static> {
  backend: B,
  cfg: ReplConfig,
  slot_key: Vec<u8>,
  slot: SlotState,
  service_id: String,
  version: PgOutputVersion,
  origin: Origin,
  publication_filter: Option<HashSet<u32>>,
  relation_map: WSieve<i64, Rc<CachedRelation>>,
  relation_sent: WSieve<i64, ()>,
  schema_map: WSieve<u64, String>,
  type_cache: TypeAnnouncer,
  queued: VecDeque<Vec<u8>>,
  /// Reusable frame buffers returned by the publisher after each flush.
  recycle_li: Vec<Vec<u8>>,
  pending_byte_cnt: usize,
  /// Outbound transaction encoding state.
  txn: OutboundTxnState,
  last_commit_ts: u64,
  last_keepalive_lsn: u64,
  last_keepalive_ms: u64,
  last_maintain_ms: u64,
  min_unflushed: Option<u64>,
  /// Transaction that may continue in the next batch.
  open_commit_ts: Option<u64>,
  /// Last PD GC barrier timestamp installed by this stream; never regresses.
  safe_point_ts: u64,
  /// Slot lease ownership guard; releases the lease on drop.
  lease: Option<SlotLeaseGuard<B>>,
  binary: bool,
  streaming: bool,
  two_phase: bool,
  logical_message: bool,
}

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Creates a sink continuing `slot` with the negotiated stream options.
  pub fn new(backend: B, cfg: ReplConfig, slot: SlotState, setup: StreamSetup) -> Result<Self> {
    let relation_map = new_descriptor_cache(CACHE_LIMIT, RELATION_CACHE_BYTE_LIMIT)?;
    let relation_sent = new_descriptor_cache(CACHE_LIMIT, RELATION_SENT_BYTE_LIMIT)?;
    let schema_map = new_descriptor_cache(CACHE_LIMIT, SCHEMA_CACHE_BYTE_LIMIT)?;
    let slot_key = slot_key(cfg.org_id.get(), cfg.db_id.get(), &slot.name);
    let service_id = service_id(
      backend.keyspace_id(),
      cfg.org_id.get(),
      cfg.db_id.get(),
      slot.slot_id,
      slot.creation_gen,
    );
    let last_commit_ts = slot.confirmed_commit_ts;
    let lease = SlotLeaseGuard::new(&backend, &cfg, &slot, &slot_key, &service_id);
    Ok(Self {
      backend,
      cfg,
      slot_key,
      slot,
      service_id,
      version: setup.version,
      origin: setup.origin,
      publication_filter: setup.publication_oid_li.as_deref().map(|oid_li| {
        let mut set = HashSet::with_capacity(oid_li.len());
        set.extend(oid_li.iter().copied());
        set
      }),
      relation_map,
      relation_sent,
      schema_map,
      type_cache: TypeAnnouncer::new(),
      queued: VecDeque::new(),
      recycle_li: Vec::new(),
      pending_byte_cnt: 0,
      txn: OutboundTxnState::Idle,
      last_commit_ts,
      last_keepalive_lsn: LsnTsoCodec::commit_lsn(last_commit_ts),
      last_keepalive_ms: 0,
      last_maintain_ms: 0,
      min_unflushed: None,
      open_commit_ts: None,
      safe_point_ts: 0,
      lease,
      binary: setup.binary,
      streaming: setup.streaming.is_streaming(),
      two_phase: setup.two_phase,
      logical_message: setup.logical_message,
    })
  }

  /// Confirmed position of the slot.
  #[inline]
  pub const fn slot(&self) -> &SlotState {
    &self.slot
  }

  /// Whether streaming transactions were negotiated.
  #[inline]
  pub const fn streaming(&self) -> bool {
    self.streaming
  }

  /// Whether two-phase messages were negotiated.
  #[inline]
  pub const fn two_phase(&self) -> bool {
    self.two_phase
  }

  /// Whether logical decoding messages were requested.
  #[inline]
  pub const fn logical_message(&self) -> bool {
    self.logical_message
  }

  /// Number of encoded frames waiting to reach the socket.
  #[inline]
  pub fn queued_cnt(&self) -> usize {
    self.queued.len()
  }

  /// Pops one encoded `CopyData` body and releases its buffer budget.
  pub fn pop_queued(&mut self) -> Option<Vec<u8>> {
    let body = self.queued.pop_front()?;
    self.pending_byte_cnt = self.pending_byte_cnt.saturating_sub(body.len());
    Some(body)
  }

  /// Returns one drained frame buffer for reuse by the next message.
  pub fn recycle(&mut self, mut body: Vec<u8>) {
    if self.recycle_li.len() >= RECYCLE_LIMIT {
      return;
    }
    body.clear();
    self.recycle_li.push(body);
  }

  /// Takes one recycled frame buffer, or allocates a fresh one.
  pub(super) fn take_frame_buffer(&mut self) -> Vec<u8> {
    self
      .recycle_li
      .pop()
      .unwrap_or_else(|| Vec::with_capacity(FRAME_BUFFER_CAPACITY))
  }

  /// Polls the backend for the next ordered change batch.
  pub async fn poll_batch(&mut self, checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    self.backend.poll(checkpoint_ts).await
  }

  /// Starts the transaction `commit_ts`.
  ///
  /// `Begin` is deferred until the first in-scope row or truncate actually
  /// passes filtering, so a stream never emits empty transactions for foreign
  /// orgs or metadata-only events.
  pub fn begin_txn(&mut self, commit_ts: u64, start_ts: u64, streaming: bool) -> Result<()> {
    LsnTsoCodec::assert_commit_ts(commit_ts)?;
    if !matches!(self.txn, OutboundTxnState::Idle) {
      return Err(Error::Protocol(
        "nested replication transaction begin".into(),
      ));
    }
    self.txn = OutboundTxnState::PendingBegin {
      commit_ts,
      start_ts,
      streaming: streaming && self.streaming,
    };
    Ok(())
  }

  /// Queues the deferred `Begin` of `commit_ts`.
  fn ensure_begin(&mut self, commit_ts: u64) -> Result<()> {
    if self.txn.begun_commit_ts() == Some(commit_ts) {
      return Ok(());
    }
    let OutboundTxnState::PendingBegin {
      commit_ts: pending_ts,
      start_ts,
      streaming,
    } = self.txn
    else {
      return Err(Error::Protocol(
        "row emitted outside a replication transaction".into(),
      ));
    };
    if pending_ts != commit_ts {
      return Err(Error::Protocol(
        "row commit timestamp differs from its transaction".into(),
      ));
    }
    let xid = transaction_id(start_ts, commit_ts);
    if streaming {
      self.queue_msg(commit_ts, PgOutputMsg::StreamStart { xid, first_seg: 1 })?;
      self.txn = OutboundTxnState::Streaming {
        commit_ts: pending_ts,
        xid,
      };
      self.min_unflushed = Some(commit_ts);
      return Ok(());
    }
    self.queue_msg(
      commit_ts,
      PgOutputMsg::Begin {
        final_lsn: LsnTsoCodec::begin_final_lsn(commit_ts),
        commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
        xid,
      },
    )?;
    self.txn = OutboundTxnState::Begun {
      commit_ts: pending_ts,
    };
    self.min_unflushed = Some(commit_ts);
    Ok(())
  }

  /// Closes the transaction with its `Commit` message when `Begin` was sent.
  pub fn commit_txn(&mut self, commit_ts: u64) -> Result<()> {
    if let Some(begun) = self.txn.begun_commit_ts()
      && begun != commit_ts
    {
      return Err(Error::Protocol(
        "commit timestamp differs from the open transaction".into(),
      ));
    }
    match self.txn {
      OutboundTxnState::Streaming { xid, .. } => {
        // A streamed transaction is closed with `StreamStop` (end of segment)
        // followed by `StreamCommit` (transaction commit); a normal `Commit`
        // would make the subscriber expect a matching `Begin`. Emit both frames
        // atomically so a `BufferOverflow` never leaves an orphan `StreamStop`.
        let stop_body = self.encode_msg_body(commit_ts, PgOutputMsg::StreamStop)?;
        let commit_body = match self.encode_msg_body(
          commit_ts,
          PgOutputMsg::StreamCommit {
            xid,
            flag: 0,
            commit_lsn: LsnTsoCodec::commit_lsn(commit_ts),
            end_lsn: LsnTsoCodec::end_lsn(commit_ts),
            commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
          },
        ) {
          Ok(body) => body,
          Err(err) => {
            self.recycle(stop_body);
            return Err(err);
          }
        };
        self.push_body_atomic(vec![stop_body, commit_body])?;
      }
      OutboundTxnState::Begun { .. } => {
        self.queue_msg(
          commit_ts,
          PgOutputMsg::Commit {
            flag: 0,
            commit_lsn: LsnTsoCodec::commit_lsn(commit_ts),
            end_lsn: LsnTsoCodec::end_lsn(commit_ts),
            commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
          },
        )?;
      }
      OutboundTxnState::Idle | OutboundTxnState::PendingBegin { .. } => {}
    }
    self.txn = OutboundTxnState::Idle;
    self.min_unflushed = None;
    self.last_commit_ts = self.last_commit_ts.max(commit_ts);
    Ok(())
  }

  /// Drops the deferred or partially emitted transaction `commit_ts`.
  fn abandon_txn(&mut self, commit_ts: u64) {
    if self.txn.commit_ts() == Some(commit_ts) {
      self.txn = OutboundTxnState::Idle;
    }
    self.min_unflushed = None;
    if self.open_commit_ts == Some(commit_ts) {
      self.open_commit_ts = None;
    }
  }

  /// Disarms the slot lease guard after an explicit release.
  pub(super) fn release_lease(&mut self) {
    if let Some(guard) = self.lease.as_mut() {
      guard.disarm();
    }
    self.lease = None;
  }
}

/// Derives a stable 32-bit PostgreSQL transaction id.
#[inline]
fn transaction_id(start_ts: u64, commit_ts: u64) -> u32 {
  let mixed = start_ts ^ (commit_ts.rotate_left(17));
  (mixed as u32).max(1)
}

/// Whether this stream owns the slot lease and must release it on drop.
#[inline]
pub fn owns_lease(slot: &SlotState) -> bool {
  slot.lease_owner != 0
}

/// Allocates one bounded descriptor cache, propagating invalid-bound failures.
#[inline]
fn new_descriptor_cache<K: Hash + Eq, V>(
  max_entry: usize,
  max_weight: usize,
) -> Result<WSieve<K, V>> {
  WSieve::try_new(max_entry, max_weight)
    .map_err(|err| Error::Protocol(format!("descriptor cache setup failed: {err}")))
}

/// Current Unix milliseconds.
#[inline]
pub(super) fn now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1_000
}
