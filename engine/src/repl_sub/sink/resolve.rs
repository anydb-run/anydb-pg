//! Pending-commit resolution entrypoints for inbound replication sync rows.

use anydb_spi_kv::KvStore;

use super::{EmbedInboundSink, ReplResult, pending::PendingResolution};

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  /// Attempts to resolve a pending commit without trusting an in-memory lsn.
  pub(super) async fn try_resolve_pending_commit(&mut self) -> ReplResult<PendingResolution> {
    self
      .try_resolve_pending_commit_detail()
      .await
      .map(|(resolution, _)| resolution)
  }

  /// Attempts to resolve a pending commit and reports whether recovery applied.
  pub(super) async fn try_resolve_pending_commit_detail(
    &mut self,
  ) -> ReplResult<(PendingResolution, bool)> {
    let Some(sync_key) = self.sync_key() else {
      self.active_txn = None;
      self.pending_commit = None;
      return Ok((PendingResolution::Committed, false));
    };
    let raw = self
      .leader_get_li(&[sync_key])
      .await?
      .into_iter()
      .next()
      .flatten();
    self.resolve_pending_with_sync_detail(raw.as_deref()).await
  }
}
