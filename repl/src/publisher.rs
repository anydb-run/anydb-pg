//! Outbound publisher: ordered CDC batches to `pgoutput` v1-v4 frames.
//!
//! The stream merges data and metadata events in one `(commit_ts, start_ts)`
//! heap and drives the shared [`PgReplSink`], which owns the PostgreSQL wire
//! encoding and the slot lease. Ordering, old-value completion and anti-loop
//! filtering already happen inside `engine/cdc`; the heap here only merges the
//! metadata stream that the catalog emits beside the data feed.

use core::{mem, pin::pin};

use anydb_base::PgDiag;
use anydb_cdc::{CdcChange, ResolvedHeap};
use anydb_pg_proto::{PgOutputVersion, PgResult, ReplFrame, ReplStreamSpi};
use hio::{Either, select};
use hio_sync::AbortToken;

use crate::{
  backend::{ChangeBatch, MetaEvent, ReplBackend, ReplConfig},
  command::{Origin, StreamingMode},
  error::{Error, Result},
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

/// Outbound sink wrapper separating valid streams from deferred setup errors.
enum StreamSink<B: ReplBackend + 'static> {
  Ready(Box<PgReplSink<B>>),
  Failed {
    slot: SlotState,
    streaming: bool,
    two_phase: bool,
    logical_message: bool,
    error: Option<Error>,
  },
}

/// Outbound replication stream owned by one PostgreSQL session.
pub struct PgReplStream<B: ReplBackend + 'static> {
  sink: StreamSink<B>,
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
  /// Creates a stream continuing `slot`, failing immediately on invalid options.
  pub fn try_new(backend: B, cfg: ReplConfig, slot: SlotState, setup: StreamSetup) -> Result<Self> {
    let start_commit_ts = if setup.start_lsn == 0 {
      0
    } else {
      LsnTsoCodec::lsn_to_commit_ts(setup.start_lsn)?
    };
    let poll_ts = slot.confirmed_commit_ts.max(start_commit_ts);
    let sink = PgReplSink::new(backend, cfg, slot, setup)?;
    Ok(Self {
      sink: StreamSink::Ready(Box::new(sink)),
      heap: ResolvedHeap::new(),
      resolved_ts: 0,
      poll_ts,
      start_commit_ts,
      started: false,
      finished: false,
      txn: None,
      frame_buf: Vec::new(),
    })
  }

  /// Creates a stream continuing `slot`; setup failures surface on first drive.
  #[must_use]
  pub fn new(backend: B, cfg: ReplConfig, slot: SlotState, setup: StreamSetup) -> Self {
    let slot_fallback = slot.clone();
    let streaming = setup.streaming.is_streaming();
    let two_phase = setup.two_phase;
    let logical_message = setup.logical_message;
    match Self::try_new(backend, cfg, slot, setup) {
      Ok(stream) => stream,
      Err(err) => Self {
        sink: StreamSink::Failed {
          slot: slot_fallback,
          streaming,
          two_phase,
          logical_message,
          error: Some(err),
        },
        heap: ResolvedHeap::new(),
        resolved_ts: 0,
        poll_ts: 0,
        start_commit_ts: 0,
        started: false,
        finished: false,
        txn: None,
        frame_buf: Vec::new(),
      },
    }
  }

  fn sink_mut(&mut self) -> Result<&mut PgReplSink<B>> {
    match &mut self.sink {
      StreamSink::Ready(sink) => Ok(sink),
      StreamSink::Failed { error, .. } => Err(error.take().unwrap_or_else(|| {
        Error::Protocol("replication stream failed during initialization".into())
      })),
    }
  }

  /// Confirmed position of the slot.
  #[inline]
  pub const fn slot(&self) -> &SlotState {
    match &self.sink {
      StreamSink::Ready(sink) => sink.slot(),
      StreamSink::Failed { slot, .. } => slot,
    }
  }

  /// Whether streaming transactions were negotiated.
  #[inline]
  pub const fn streaming(&self) -> bool {
    match &self.sink {
      StreamSink::Ready(sink) => sink.streaming(),
      StreamSink::Failed { streaming, .. } => *streaming,
    }
  }

  /// Whether two-phase messages were negotiated.
  #[inline]
  pub const fn two_phase(&self) -> bool {
    match &self.sink {
      StreamSink::Ready(sink) => sink.two_phase(),
      StreamSink::Failed { two_phase, .. } => *two_phase,
    }
  }

  /// Whether logical decoding messages were requested.
  #[inline]
  pub const fn logical_message(&self) -> bool {
    match &self.sink {
      StreamSink::Ready(sink) => sink.logical_message(),
      StreamSink::Failed {
        logical_message, ..
      } => *logical_message,
    }
  }

  /// Polls one batch and merges it into the heap.
  ///
  /// Returns `false` only when the backend signalled the end of the stream;
  /// `true` means a batch was absorbed, even if it carried no event that is
  /// resolved yet.
  async fn fill(&mut self) -> Result<bool> {
    let poll_ts = self.poll_ts;
    let sink = self.sink_mut()?;
    sink.maintain().await?;
    let Some(batch) = sink.poll_batch(poll_ts).await? else {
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
    let streaming = self.streaming();
    while let Some(first) = self.heap.pop_ready(self.resolved_ts) {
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
        streaming,
        begun: false,
      });
      return true;
    }
    false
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
      } => self.sink_mut()?.begin_txn(commit_ts, start_ts, streaming),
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
          Some(StreamItem::Meta(meta)) => self.sink_mut()?.apply_meta(commit_ts, &meta).await?,
          Some(StreamItem::Data(event)) => {
            let change = RowChange::from_change(&event);
            self.sink_mut()?.apply_row(commit_ts, &change).await?;
          }
          None => {}
        }
        Ok(())
      }
      TxnStep::Commit { commit_ts } => {
        // Persist the commit before dropping the cursor: a `BufferOverflow`
        // error must leave the transaction pending so a retry can still close
        // it instead of losing the whole batch state.
        self.sink_mut()?.commit_txn(commit_ts)?;
        self.txn = None;
        Ok(())
      }
    }
  }
}

impl<B: ReplBackend + 'static> ReplStreamSpi for PgReplStream<B> {
  async fn next_frame(&mut self, abort: &AbortToken) -> PgResult<Option<ReplFrame<'_>>> {
    if let StreamSink::Failed { error, .. } = &mut self.sink {
      let err = error.take().unwrap_or_else(|| {
        Error::Protocol("replication stream failed during initialization".into())
      });
      return Err(Box::new(PgDiag::from(err)));
    }
    if !self.started {
      self.started = true;
      return Ok(Some(ReplFrame::CopyBothStart));
    }
    loop {
      if let Some(body) = self
        .sink_mut()
        .map_err(|err| Box::new(PgDiag::from(err)))?
        .pop_queued()
      {
        let old = mem::replace(&mut self.frame_buf, body);
        self
          .sink_mut()
          .map_err(|err| Box::new(PgDiag::from(err)))?
          .recycle(old);
        return Ok(Some(ReplFrame::CopyData(&self.frame_buf)));
      }
      if self.finished {
        return Ok(None);
      }
      if abort.is_aborted() {
        self.finished = true;
        self
          .sink_mut()
          .map_err(|err| Box::new(PgDiag::from(err)))?
          .persist_finish()
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        return Ok(None);
      }
      // Renew the lease and GC safe point even while one transaction streams
      // for longer than a lease TTL; the call is a no-op until its interval.
      self
        .sink_mut()
        .map_err(|err| Box::new(PgDiag::from(err)))?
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
          .sink_mut()
          .map_err(|err| Box::new(PgDiag::from(err)))?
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
        .sink_mut()
        .map_err(|err| Box::new(PgDiag::from(err)))?
        .queue_keepalive()
        .map_err(|err| Box::new(PgDiag::from(err)))?
      {
        continue;
      }
    }
  }

  async fn on_standby_status(&mut self, data: &[u8], _abort: &AbortToken) -> PgResult<()> {
    self
      .sink_mut()
      .map_err(|err| Box::new(PgDiag::from(err)))?
      .on_standby_status(data)
      .await
      .map_err(|err| Box::new(PgDiag::from(err)))?;
    Ok(())
  }

  async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
    if !self.finished {
      self.finished = true;
      self
        .sink_mut()
        .map_err(|err| Box::new(PgDiag::from(err)))?
        .persist_finish()
        .await
        .map_err(|err| Box::new(PgDiag::from(err)))?;
    }
    Ok(())
  }
}
