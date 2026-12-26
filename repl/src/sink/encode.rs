//! `ReplSinkSpi` entry points over the shared `engine/cdc` batch contract.

use anydb_cdc::{
  Error as CdcError, LogicalBatch, LogicalMutation, ReplSinkSpi, Result as CdcResult, hlc_to_tso,
};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion};
use anydb_spi_type::{CommitTs, EngineId};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  lsn::LsnTsoCodec,
  sink::{OutboundTxnState, PgReplSink, ReplBackend, RowChange},
};

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Encodes one ordered logical batch with optional cancellation polling.
  pub async fn encode_batch_abortable(
    &mut self,
    batch: &LogicalBatch<'_>,
    abort: Option<&AbortToken>,
  ) -> Result<Option<Vec<Vec<u8>>>> {
    if abort.is_some_and(AbortToken::is_aborted) {
      // A transaction whose `Begin` left in an earlier batch is already on the
      // wire. A streamed transaction can still be closed legally, but a plain
      // one cannot: see `close_cancelled_txn`.
      if let Some(open) = self.open_commit_ts {
        let base = self.queued.len();
        self.close_cancelled_txn(open, base, self.txn.begun_commit_ts() == Some(open))?;
        return Ok(self.take_queued());
      }
      return Ok(None);
    }
    if batch.engine != Self::ENGINE {
      return Err(Error::Protocol(
        "logical batch belongs to another engine".into(),
      ));
    }
    let resolved_ts = hlc_to_tso(batch.resolved_ts.get())
      .map_err(|err| Error::Protocol(err.to_string()))?
      .get();
    let batch_base = self.queued.len();
    let result = self
      .encode_mutation_li(batch.mutation_li, resolved_ts, abort)
      .await;
    if let Err(err) = result {
      self.truncate_queued(batch_base);
      self.discard_txn();
      return Err(err);
    }
    Ok(self.take_queued())
  }
}

impl<B: ReplBackend + 'static> ReplSinkSpi for PgReplSink<B> {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a>
    = Vec<Vec<u8>>
  where
    B: 'a;

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Vec<Vec<u8>>>> {
    self
      .encode_batch_abortable(batch, None)
      .await
      .map_err(CdcError::from)
  }

  async fn ack_watermark(&mut self, confirmed_ts: CommitTs) -> CdcResult<()> {
    let ts_u64 = hlc_to_tso(confirmed_ts.get())
      .map_err(|err| CdcError::from(Error::Protocol(err.to_string())))?
      .get();
    let flush_lsn = LsnTsoCodec::commit_lsn(ts_u64);
    self.confirm(flush_lsn).await.map_err(CdcError::from)
  }
}

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Encodes every mutation of one logical batch into the frame queue.
  async fn encode_mutation_li(
    &mut self,
    mutation_li: &[LogicalMutation<'_>],
    resolved_ts: u64,
    abort: Option<&AbortToken>,
  ) -> Result<()> {
    let mut index = 0_usize;
    let mut txn_frame_base = 0_usize;
    while index < mutation_li.len() {
      let raw_commit_ts = mutation_li[index].commit_ts;
      let commit_ts = hlc_to_tso(raw_commit_ts.get())
        .map_err(|err| Error::Protocol(err.to_string()))?
        .get();
      let start_ts = hlc_to_tso(mutation_li[index].start_ts.get())
        .map_err(|err| Error::Protocol(err.to_string()))?
        .get();
      let resumed = self.open_commit_ts == Some(commit_ts);
      if !resumed {
        if let Some(open) = self.open_commit_ts {
          self.commit_txn(open)?;
        }
        // The batch SPI is a synchronous stream: streamed transactions are
        // only negotiated by the publisher path, where `next_frame` can flush
        // between segments.
        self.begin_txn(commit_ts, start_ts, false)?;
        self.open_commit_ts = Some(commit_ts);
        txn_frame_base = self.queued.len();
      }
      while index < mutation_li.len() && mutation_li[index].commit_ts == raw_commit_ts {
        let change = RowChange::from_mutation(&mutation_li[index]);
        self.apply_row(commit_ts, &change).await?;
        index += 1;
        if abort.is_some_and(AbortToken::is_aborted) {
          self.close_cancelled_txn(commit_ts, txn_frame_base, resumed)?;
          return Ok(());
        }
      }
    }
    // A transaction whose commit is still below the resolved watermark is
    // complete; one that reaches it may continue in the next batch, so key the
    // open transaction by `commit_ts` and emit `Commit` exactly once.
    if let Some(open) = self.open_commit_ts
      && open <= resolved_ts
    {
      self.commit_txn(open)?;
      self.open_commit_ts = None;
    }
    Ok(())
  }

  /// Discards every outbound transaction field after an encode failure.
  fn discard_txn(&mut self) {
    self.txn = OutboundTxnState::Idle;
    self.min_unflushed = None;
    self.open_commit_ts = None;
  }

  /// Closes or discards the transaction interrupted by an abort.
  ///
  /// `resumed` marks a transaction whose `Begin` was returned by an earlier
  /// `encode_batch` call. Such a frame cannot be retracted. A streamed
  /// transaction is aborted with `StreamAbort`, which the subscriber rolls
  /// back; a plain transaction has no abort message, so the stream fails and
  /// the subscriber discards the half-applied batch when the connection ends.
  /// A transaction that started inside this call is dropped from `base`
  /// instead, so no `Begin` frame ever reaches the wire.
  fn close_cancelled_txn(&mut self, commit_ts: u64, base: usize, resumed: bool) -> Result<()> {
    if resumed && self.txn.begun_commit_ts() == Some(commit_ts) {
      if self.txn.is_streaming() {
        self.abort_streaming_txn(commit_ts)?;
      } else {
        // Emitting a synthetic `Commit` here would make the subscriber commit a
        // partially replicated transaction. Report the cancellation instead so
        // the stream reconnects and replays from the last acknowledged LSN.
        self.open_commit_ts = None;
        return Err(Error::Protocol(
          "replication batch cancelled inside an open transaction".into(),
        ));
      }
    } else {
      self.truncate_queued(base);
      self.abandon_txn(commit_ts);
    }
    self.open_commit_ts = None;
    Ok(())
  }

  /// Closes one streamed transaction whose segment already reached the wire.
  fn abort_streaming_txn(&mut self, commit_ts: u64) -> Result<()> {
    if let Some(xid) = self.txn.active_xid() {
      self.queue_msg(commit_ts, PgOutputMsg::StreamStop)?;
      let (abort_lsn, abort_time) = if self.version >= PgOutputVersion::V4 {
        (
          Some(LsnTsoCodec::commit_lsn(commit_ts)),
          Some(LsnTsoCodec::commit_time_micro(commit_ts)),
        )
      } else {
        (None, None)
      };
      self.queue_msg(
        commit_ts,
        PgOutputMsg::StreamAbort {
          xid,
          subxid: xid,
          abort_lsn,
          abort_time,
        },
      )?;
    }
    self.txn = OutboundTxnState::Idle;
    self.min_unflushed = None;
    Ok(())
  }

  /// Drops queued frames above `base`, recycling their buffers.
  fn truncate_queued(&mut self, base: usize) {
    while self.queued.len() > base {
      if let Some(body) = self.queued.pop_back() {
        self.pending_byte_cnt = self.pending_byte_cnt.saturating_sub(body.len());
        self.recycle(body);
      }
    }
  }

  /// Drains every queued frame into the SPI result.
  fn take_queued(&mut self) -> Option<Vec<Vec<u8>>> {
    let mut frame_li = Vec::with_capacity(self.queued.len());
    while let Some(body) = self.pop_queued() {
      frame_li.push(body);
    }
    (!frame_li.is_empty()).then_some(frame_li)
  }
}
