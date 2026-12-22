//! `LISTEN` / `NOTIFY` staging and delivery.

use anydb_spi_kv::KvStore;

use super::*;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Stages notifications raised by `pg_notify` expression evaluation.
  pub(super) fn stage_eval_notify(&mut self, effect: &EvalEffect) -> PgResult<()> {
    for (channel, payload) in &effect.notify_li {
      let notification = Notification::new(channel, payload)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
      self
        .txn
        .notify_buf
        .notify_one(notification)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    Ok(())
  }

  /// Notifications delivered to this session and not yet consumed.
  pub fn take_notification_li(&mut self) -> Vec<(String, String)> {
    self
      .engine
      .tier2
      .take_pending(self.env.tier2_id)
      .into_iter()
      .map(|(_, channel, payload)| (channel.to_string(), payload.to_string()))
      .collect()
  }
}
