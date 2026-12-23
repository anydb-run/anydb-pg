//! Inbound `pgoutput` source driven by the shared `ReplSourceSpi` contract.
//!
//! [`PgReplSource`] applies the decoded upstream change records of one
//! `CREATE SUBSCRIPTION` batch through [`ReplSourceSpi::apply_batch`]. Every
//! record must carry [`CdcOrigin::Replica`] with the source's own tag, so a
//! local `engine/cdc` feed filters the applied writes and bidirectional
//! replication can never echo.

use anydb_spi_sql::{ReplSourceSpi, ReplicaTag, SqlErr, SqlResult};
use anydb_spi_type::EngineId;
use anydb_pg_proto::PgOutputVersion;
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  subscriber::{decode::InboundSink, state::InboundState},
};

/// Non-zero `txn_source` low byte written by every inbound replication txn.
///
/// The CDC pipeline drops events whose `txn_source & 0xFF != 0` when loop
/// filtering is on, which is what keeps two-way replication from echoing forever.
pub const REPL_SOURCE_TAG: u8 = ReplicaTag::MIN.get();

/// Inbound `txn_source` tag value of one replication transaction.
pub const REPL_INBOUND_SOURCE: u64 = REPL_SOURCE_TAG as u64;

/// Native batch of decoded `pgoutput` records from one publisher transaction.
pub struct PgReplBatch<'a> {
  /// Anti-loop tag the applier writes onto the resulting KV mutations.
  pub source_tag: ReplicaTag,
  /// Decoded `pgoutput` frames in publisher order.
  pub record_li: &'a [&'a [u8]],
  /// Publisher WAL position after the last record of this batch.
  pub checkpoint_lsn: u64,
}

/// Applies decoded upstream change records to the inbound sink.
///
/// The batch carries native `pgoutput` frames and a WAL LSN checkpoint; the
/// `LogicalBatch` never reaches the inbound side.
pub struct PgReplSource<'a, S: InboundSink> {
  state: &'a mut InboundState,
  sink: &'a mut S,
  checkpoint: u64,
}

impl<'a, S: InboundSink> PgReplSource<'a, S> {
  /// Creates an applier over one decoding state and inbound sink.
  #[must_use]
  pub const fn new(state: &'a mut InboundState, sink: &'a mut S) -> Self {
    let checkpoint = state.applied_lsn();
    Self {
      state,
      sink,
      checkpoint,
    }
  }

  /// Last durably applied upstream position.
  #[inline]
  pub const fn applied_lsn(&self) -> u64 {
    self.state.applied_lsn()
  }

  /// Applies a decoded upstream batch with cooperative cancellation polling.
  pub async fn apply_batch_abortable(
    &mut self,
    batch: &PgReplBatch<'_>,
    abort: Option<&AbortToken>,
  ) -> Result<u64> {
    if batch.source_tag != ReplicaTag::MIN {
      return Err(Error::Protocol(
        "inbound batch is not tagged as a replica write".into(),
      ));
    }
    for record in batch.record_li {
      if abort.is_some_and(AbortToken::is_aborted) {
        return Err(Error::Protocol(
          "inbound apply aborted before the batch completed".into(),
        ));
      }
      self
        .state
        .apply_with_tag(record, self.sink, REPL_SOURCE_TAG)
        .await?;
    }
    // Only a durable commit advances the decoder position; a batch that ends in
    // an open `Begin` must not checkpoint past it.
    self.checkpoint = self.state.applied_lsn().max(self.checkpoint);
    Ok(self.checkpoint)
  }
}

impl<'p, S: InboundSink> ReplSourceSpi for PgReplSource<'p, S> {
  const ENGINE: EngineId = EngineId::PG;
  type Batch<'b> = PgReplBatch<'b>;
  type Checkpoint = u64;

  #[inline]
  fn txn_source_tag(&self) -> ReplicaTag {
    ReplicaTag::MIN
  }

  async fn apply_batch<'b>(&mut self, batch: &'b PgReplBatch<'b>) -> SqlResult<u64> {
    self
      .apply_batch_abortable(batch, None)
      .await
      .map_err(SqlErr::from)
  }

  #[inline]
  fn checkpoint(&self) -> u64 {
    self.checkpoint
  }
}

/// Owned inbound applier with no borrow of a foreign decoding state.
///
/// [`PgReplSource`] borrows both the decoding state and the sink for the
/// lifetime of one batch. A static module association such as
/// `ServerModule` needs a self-contained value instead, so this
/// wrapper owns the state and the sink and delegates every batch to a
/// short-lived [`PgReplSource`]. The applied LSN of `state` is the single
/// source of truth for [`ReplSourceSpi::checkpoint`], so a batch that fails
/// after committing some of its transactions never reports a stale position.
pub struct PgOwnedReplSource<S: InboundSink> {
  state: InboundState,
  sink: S,
}

impl<S: InboundSink> PgOwnedReplSource<S> {
  /// Creates an owned applier resumed at `resume_lsn`.
  ///
  /// The resume position is seeded from the subscriber's
  /// `confirmed_flush_lsn`, so an empty stream never reports a checkpoint
  /// ahead of what the upstream publisher already acknowledged.
  #[must_use]
  pub fn new(sink: S, resume_lsn: u64) -> Self {
    Self {
      state: InboundState::with_applied_lsn(PgOutputVersion::V4, resume_lsn),
      sink,
    }
  }

  /// Last durably applied upstream position.
  #[inline]
  pub const fn applied_lsn(&self) -> u64 {
    self.state.applied_lsn()
  }

  /// Applies a decoded upstream batch with cooperative cancellation polling.
  pub async fn apply_batch_abortable(
    &mut self,
    batch: &PgReplBatch<'_>,
    abort: Option<&AbortToken>,
  ) -> Result<u64> {
    PgReplSource::new(&mut self.state, &mut self.sink)
      .apply_batch_abortable(batch, abort)
      .await
  }
}

impl<S: InboundSink> ReplSourceSpi for PgOwnedReplSource<S> {
  const ENGINE: EngineId = EngineId::PG;
  type Batch<'b> = PgReplBatch<'b>;
  type Checkpoint = u64;

  #[inline]
  fn txn_source_tag(&self) -> ReplicaTag {
    ReplicaTag::MIN
  }

  async fn apply_batch<'b>(&mut self, batch: &'b PgReplBatch<'b>) -> SqlResult<u64> {
    self
      .apply_batch_abortable(batch, None)
      .await
      .map_err(SqlErr::from)
  }

  #[inline]
  fn checkpoint(&self) -> u64 {
    self.state.applied_lsn()
  }
}
