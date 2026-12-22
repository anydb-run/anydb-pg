//! Outbound publisher: ordered CDC batches to `pgoutput` v1-v4 frames.
//!
//! The stream merges data and metadata events in one `(commit_ts, start_ts)`
//! heap and drives the shared [`PgReplSink`], which owns the PostgreSQL wire
//! encoding and the slot lease. Ordering, old-value completion and anti-loop
//! filtering already happen inside `engine/cdc`; the heap here only merges the
//! metadata stream that the catalog emits beside the data feed.

use core::{mem, pin::pin};

use anydb_cdc::{CdcChange, ResolvedHeap};
use anydb_base::PgDiag;
use anydb_pg_proto::{PgOutputVersion, PgResult, ReplFrame, ReplStreamSpi};
use hio::{Either, select};
use hio_sync::AbortToken;

use crate::{
  backend::{ChangeBatch, MetaEvent, ReplBackend, ReplConfig},
  command::{Origin, StreamingMode},
  error::Result,
  lsn::LsnTsoCodec,
  sink::{PgReplSink, RowChange},
  slot::SlotState,
};

/// Heap start timestamp that orders a same-commit truncate after every DML of
/// its transaction. A truncate retires the old scope, so letting it run first
/// would suppress rows the transaction produced before the command.
const META_LAST_TS: u64 = u64::MAX;

/// One buffered event in publication order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StreamItem {
  /// Committed data change.
  Data(CdcChange),
  /// Mode A truncate or DDL invalidation.
  Meta(MetaEvent),
}

/// One transaction whose `Begin` reached the wire but whose rows are still
/// being produced. Keeping the cursor here lets `next_frame` drain the frame
/// queue between items, so the 64 MiB bound is real backpressure instead of a
/// hard failure for large transactions.
struct TxnPending {
  commit_ts: u64,
  start_ts: u64,
  /// Next item not yet applied; `None` means pull from the heap.
  current: Option<StreamItem>,
  /// Whether this transaction is sent with the v2 streaming protocol.
  streaming: bool,
  begun: bool,
}

/// One step of a pending transaction.
enum TxnStep {
  Begin {
    commit_ts: u64,
    start_ts: u64,
    streaming: bool,
  },
  Item {
    commit_ts: u64,
  },
  Commit {
    commit_ts: u64,
  },
}

/// Negotiated options of one outbound stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSetup {
  /// Negotiated `pgoutput` version.
  pub version: PgOutputVersion,
  /// Decoding origin requested by the subscriber.
  pub origin: Origin,
  /// Publication table OIDs; `None` publishes every table.
  pub publication_oid_li: Option<Vec<u32>>,
  /// Whether tuples use the binary representation.
  pub binary: bool,
  /// Streaming mode requested by the subscriber.
  pub streaming: StreamingMode,
  /// Whether the subscriber negotiated two-phase messages.
  pub two_phase: bool,
  /// Whether the subscriber requested logical decoding messages.
  pub logical_message: bool,
  /// Subscriber-requested start position; `0` resumes at the slot waterline.
  pub start_lsn: u64,
}

/// Outbound replication stream owned by one PostgreSQL session.
pub struct PgReplStream<B: ReplBackend + 'static> {
  sink: PgReplSink<B>,
  heap: ResolvedHeap<StreamItem>,
  resolved_ts: u64,
  poll_ts: u64,
  start_commit_ts: u64,
  started: bool,
  finished: bool,
  txn: Option<TxnPending>,
  /// Reusable buffer backing the borrowed [`ReplFrame::CopyData`] payload.
  frame_buf: Vec<u8>,
}

impl<B: ReplBackend + 'static> PgReplStream<B> {
  /// Creates a stream continuing `slot`.
  #[must_use]
  pub fn new(backend: B, cfg: ReplConfig, slot: SlotState, setup: StreamSetup) -> Self {
    let start_commit_ts = LsnTsoCodec::lsn_to_commit_ts(setup.start_lsn).unwrap_or(0);
    let poll_ts = slot.confirmed_commit_ts.max(start_commit_ts);
    Self {
      sink: PgReplSink::new(backend, cfg, slot, setup),
      heap: ResolvedHeap::new(),
      resolved_ts: 0,
      poll_ts,
      start_commit_ts,
      started: false,
      finished: false,
      txn: None,
      frame_buf: Vec::new(),
    }
  }

  /// Confirmed position of the slot.
  #[inline]
  pub const fn slot(&self) -> &SlotState {
    self.sink.slot()
  }

  /// Whether streaming transactions were negotiated.
  #[inline]
  pub const fn streaming(&self) -> bool {
    self.sink.streaming()
  }

  /// Whether two-phase messages were negotiated.
  #[inline]
  pub const fn two_phase(&self) -> bool {
    self.sink.two_phase()
  }

  /// Whether logical decoding messages were requested.
  #[inline]
  pub const fn logical_message(&self) -> bool {
    self.sink.logical_message()
  }

  /// Polls one batch and merges it into the heap.
  ///
  /// Returns `false` only when the backend signalled the end of the stream;
  /// `true` means a batch was absorbed, even if it carried no event that is
  /// resolved yet.
  async fn fill(&mut self) -> Result<bool> {
    self.sink.maintain().await?;
    let Some(batch) = self.sink.poll_batch(self.poll_ts).await? else {
      return Ok(false);
    };
    self.absorb(batch);
    Ok(true)
  }

  /// Merges one batch into the ordered heap.
  ///
  /// `poll_ts` follows the resolved watermark only. An event may commit later
  /// than the current watermark; advancing the poll position to its
  /// `commit_ts` would skip every commit in between on the next poll.
  fn absorb(&mut self, batch: ChangeBatch) {
    self.resolved_ts = self.resolved_ts.max(batch.resolved_ts);
    self.poll_ts = self.poll_ts.max(batch.resolved_ts);
    for event in batch.event_li {
      self.heap.push(
        event.commit_ts.get(),
        event.start_ts.get(),
        StreamItem::Data(event),
      );
    }
    for meta in batch.meta_li {
      let start_ts = match &meta {
        MetaEvent::Truncate { .. } => META_LAST_TS,
        MetaEvent::Relation { .. } => 0,
      };
      self
        .heap
        .push(meta.commit_ts(), start_ts, StreamItem::Meta(meta));
    }
  }

  /// Starts one transaction whose commit position is resolved.
  ///
  /// Transactions at or below a subscriber-requested `start_lsn` are skipped
  /// entirely instead of being replayed.
  fn start_txn(&mut self) -> bool {
    loop {
      let Some(first) = self.heap.pop_ready(self.resolved_ts) else {
        return false;
      };
      let commit_ts = first.commit_ts;
      if commit_ts <= self.start_commit_ts {
        continue;
      }
      // Only the first item is materialized here. The remaining items of the
      // same commit stay in the heap and are pulled one per `next_frame`, so a
      // large transaction never parks its whole event list in memory.
      let start_ts = match &first.item {
        StreamItem::Data(event) => event.start_ts.get(),
        StreamItem::Meta(_) => 0,
      };
      self.txn = Some(TxnPending {
        commit_ts,
        start_ts,
        current: Some(first.item),
        streaming: self.sink.streaming(),
        begun: false,
      });
      return true;
    }
  }

  /// Advances the pending transaction by one message and returns.
  ///
  /// At most one item is applied per call, which lets `next_frame` drain the
  /// queued frames before the next item is encoded. The item is popped right
  /// before applying so an aborted step halts replication cleanly. The step
  /// races the abort token so a session shutdown interrupts a slow catalog
  /// lookup instead of finishing the transaction.
  async fn step_txn(&mut self, abort: &AbortToken) -> Result<()> {
    if abort.is_aborted() {
      return Ok(());
    }
    let step = pin!(self.step_txn_inner());
    match select(step, abort.aborted()).await {
      Either::Left(result) => result,
      Either::Right(()) => Ok(()),
    }
  }

  /// Applies exactly one step of the pending transaction.
  async fn step_txn_inner(&mut self) -> Result<()> {
    let step = {
      let Some(txn) = self.txn.as_mut() else {
        return Ok(());
      };
      if !txn.begun {
        txn.begun = true;
        TxnStep::Begin {
          commit_ts: txn.commit_ts,
          start_ts: txn.start_ts,
          streaming: txn.streaming,
        }
      } else if txn.current.is_some() || self.heap.peek_commit_ts() == Some(txn.commit_ts) {
        TxnStep::Item {
          commit_ts: txn.commit_ts,
        }
      } else {
        TxnStep::Commit {
          commit_ts: txn.commit_ts,
        }
      }
    };
    match step {
      TxnStep::Begin {
        commit_ts,
        start_ts,
        streaming,
      } => self.sink.begin_txn(commit_ts, start_ts, streaming),
      TxnStep::Item { commit_ts } => {
        let item = match self.txn.as_mut().and_then(|txn| txn.current.take()) {
          Some(item) => Some(item),
          None => self
            .heap
            .pop()
            .filter(|entry| entry.commit_ts == commit_ts)
            .map(|entry| entry.item),
        };
        match item {
          Some(StreamItem::Meta(meta)) => self.sink.apply_meta(commit_ts, &meta).await?,
          Some(StreamItem::Data(event)) => {
            let change = RowChange::from_change(&event);
            self.sink.apply_row(commit_ts, &change).await?;
          }
          None => {}
        }
        Ok(())
      }
      TxnStep::Commit { commit_ts } => {
        // Persist the commit before dropping the cursor: a `BufferOverflow`
        // error must leave the transaction pending so a retry can still close
        // it instead of losing the whole batch state.
        self.sink.commit_txn(commit_ts)?;
        self.txn = None;
        Ok(())
      }
    }
  }
}

impl<B: ReplBackend + 'static> ReplStreamSpi for PgReplStream<B> {
  async fn next_frame(&mut self, abort: &AbortToken) -> PgResult<Option<ReplFrame<'_>>> {
    if !self.started {
      self.started = true;
      return Ok(Some(ReplFrame::CopyBothStart));
    }
    loop {
      if let Some(body) = self.sink.pop_queued() {
        let old = mem::replace(&mut self.frame_buf, body);
        self.sink.recycle(old);
        return Ok(Some(ReplFrame::CopyData(&self.frame_buf)));
      }
      if self.finished {
        return Ok(None);
      }
      if abort.is_aborted() {
        self.finished = true;
        self
          .sink
          .persist_finish()
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        return Ok(None);
      }
      // Renew the lease and GC safe point even while one transaction streams
      // for longer than a lease TTL; the call is a no-op until its interval.
      self
        .sink
        .maintain()
        .await
        .map_err(|err| Box::new(PgDiag::from(err)))?;
      if self.txn.is_some() {
        self
          .step_txn(abort)
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        continue;
      }
      if self.start_txn() {
        continue;
      }
      let has_more = {
        let fill = pin!(self.fill());
        match select(fill, abort.aborted()).await {
          Either::Left(res) => res.map_err(|err| Box::new(PgDiag::from(err)))?,
          Either::Right(()) => false,
        }
      };
      if !has_more {
        self.finished = true;
        self
          .sink
          .persist_finish()
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        return Ok(None);
      }
      // A batch may only buffer events above the resolved watermark, or carry
      // nothing at all; keep polling instead of ending the stream early.
      if self.start_txn() {
        continue;
      }
      if self
        .sink
        .queue_keepalive()
        .map_err(|err| Box::new(PgDiag::from(err)))?
      {
        continue;
      }
    }
  }

  async fn on_standby_status(&mut self, data: &[u8], _abort: &AbortToken) -> PgResult<()> {
    self
      .sink
      .on_standby_status(data)
      .await
      .map_err(|err| Box::new(PgDiag::from(err)))?;
    Ok(())
  }

  async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
    if !self.finished {
      self.finished = true;
      self
        .sink
        .persist_finish()
        .await
        .map_err(|err| Box::new(PgDiag::from(err)))?;
    }
    Ok(())
  }
}
