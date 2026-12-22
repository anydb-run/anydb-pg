//! Session, LISTEN/NOTIFY and pending delivery state.

use anydb_kv_spi::KvStore;

use super::*;

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Creates empty Tier-2 state over one static backend.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Allocates a session identifier.
  pub fn new_session(&self) -> u64 {
    let id = self.next_session.get();
    self.next_session.set(id.saturating_add(1));
    self
      .session_map
      .borrow_mut()
      .insert(id, SessionTier2::default());
    id
  }

  /// Releases every Tier-2 resource of one session.
  ///
  /// Removing the entry drops its listener set and queued notifications, so a
  /// session that ends its connection leaves no fan-out state behind.
  pub fn drop_session(&self, session: u64) {
    self.session_map.borrow_mut().remove(&session);
    // Trigger recursion guards live in a thread-local map keyed by session id,
    // so they must be released together with the Tier-2 session entry.
    super::trigger::forget_session(session);
  }

  /// Evicts every Tier-2 entry owned by one `(org, database)` pair.
  ///
  /// `DROP DATABASE` removes the stored rows first; this clears the compiled
  /// routine and partition caches so a recreated database with the same name
  /// never observes stale in-memory definitions.
  pub fn drop_db_state(&self, org_id: OrgId, db_id: DatabaseId) {
    self.func_map.borrow_mut().evict_db(org_id, db_id);
    self
      .part_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == org_id && *db == db_id));
  }

  /// Number of live sessions with Tier-2 state.
  #[inline]
  pub fn session_cnt(&self) -> usize {
    self.session_map.borrow().len()
  }

  /// Subscribes one session to `channel`.
  ///
  /// # Errors
  ///
  /// Rejects an empty or overlong channel name.
  pub fn listen(
    &self,
    session: u64,
    org: OrgId,
    db: DatabaseId,
    channel: &str,
  ) -> Result<(), String> {
    Notification::validate_channel(channel).map_err(|err| err.to_string())?;
    let mut map = self.session_map.borrow_mut();
    let state = map.entry(session).or_default();
    let key = (org, db, channel.into());
    if !state.listen.contains(&key) {
      state.listen.push(key);
    }
    Ok(())
  }

  /// Removes one subscription, or every subscription for `None`.
  ///
  /// # Errors
  ///
  /// Rejects an invalid channel name.
  pub fn unlisten(
    &self,
    session: u64,
    org: OrgId,
    db: DatabaseId,
    channel: Option<&str>,
  ) -> Result<(), String> {
    let mut map = self.session_map.borrow_mut();
    let state = map.entry(session).or_default();
    match channel {
      Some(channel) => {
        Notification::validate_channel(channel).map_err(|err| err.to_string())?;
        state
          .listen
          .retain(|(listen_org, listen_db, listen_channel)| {
            *listen_org != org || *listen_db != db || listen_channel.as_ref() != channel
          });
      }
      None => state
        .listen
        .retain(|(listen_org, listen_db, _)| *listen_org != org || *listen_db != db),
    }
    Ok(())
  }

  /// Fans committed notifications of `(org, db)` out to matching listeners.
  ///
  /// A session listening on the same channel name in a different org or
  /// database never receives the row.
  pub fn deliver_from(
    &self,
    pid: u32,
    org: OrgId,
    db: DatabaseId,
    notification_li: &[Notification],
  ) {
    if notification_li.is_empty() {
      return;
    }
    let mut map = self.session_map.borrow_mut();
    for state in map.values_mut() {
      for notification in notification_li {
        if state
          .listen
          .iter()
          .any(|(listen_org, listen_db, listen_channel)| {
            *listen_org == org
              && *listen_db == db
              && listen_channel.as_ref() == notification.channel()
          })
        {
          state.pending.push((
            pid,
            LocalHipStr::from(notification.channel().to_owned()),
            LocalHipStr::from(notification.payload().to_owned()),
          ));
          state.wake.notify_one();
        }
      }
    }
  }

  /// Active `LISTEN` channels of one session in `(org, db)`, in registration order.
  ///
  /// The session view exposes the list through `pg_listening_channels()`, so a
  /// statement cannot observe another session's or database's subscriptions.
  pub fn listening_channel_li(&self, session: u64, org: OrgId, db: DatabaseId) -> Vec<String> {
    self
      .session_map
      .borrow()
      .get(&session)
      .map(|state| {
        state
          .listen
          .iter()
          .filter(|(listen_org, listen_db, _)| *listen_org == org && *listen_db == db)
          .map(|(_, _, channel)| channel.as_ref().to_owned())
          .collect()
      })
      .unwrap_or_default()
  }

  /// Whether one session listens on at least one channel.
  pub fn is_listening(&self, session: u64) -> bool {
    self
      .session_map
      .borrow()
      .get(&session)
      .is_some_and(|state| !state.listen.is_empty())
  }

  /// Returns the event-driven wake handle of one session.
  pub fn wake_handle(&self, session: u64) -> Rc<Notify> {
    self
      .session_map
      .borrow()
      .get(&session)
      .map_or_else(|| Rc::new(Notify::new()), |state| Rc::clone(&state.wake))
  }

  /// Drains the notifications queued for one session.
  pub fn take_pending(
    &self,
    session: u64,
  ) -> Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)> {
    let mut map = self.session_map.borrow_mut();
    map
      .get_mut(&session)
      .map(|state| take(&mut state.pending))
      .unwrap_or_default()
  }
}
