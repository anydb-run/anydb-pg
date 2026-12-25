//! Slot lease renewal, fencing and PD GC barrier maintenance.
//!
//! A worker may only touch the shared PD barrier after its `SYS_REPL_SLOT`
//! compare-and-put won. A fenced worker therefore fails before it can move a
//! barrier another worker now owns, and the installed timestamp never regresses
//! below the last value this stream published.

use anydb_base::tso_physical_ms;
use anydb_cdc::SafePointRegistration;
use anydb_pg_proto::ReplMsg;
use hio::try_spawn_local;

use crate::{
  backend::{ReplConfig, ReplWrite},
  error::{Error, Result},
  lsn::LsnTsoCodec,
  sink::{PgReplSink, ReplBackend, now_ms},
  slot::{SlotIdentity, SlotState, safe_point},
  snapshot::snapshot_key,
};

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Renews the slot lease and PD safe point at most once per third of the TTL.
  ///
  /// The slot compare-and-put runs before the PD barrier update, so a worker
  /// whose lease was replaced can never redirect the shared safe point. The
  /// check itself is allocation- and RPC-free until the interval elapses, so an
  /// idle 10 ms poll loop no longer issues a TiKV `Get` per tick.
  pub async fn maintain(&mut self) -> Result<()> {
    let interval = (self.cfg.lease_ttl_ms / 3).max(1);
    let wall_ms = now_ms();
    if wall_ms.saturating_sub(self.last_maintain_ms) < interval {
      return Ok(());
    }
    let tso = self.backend.current_tso().await?;
    let ts_ms = tso_physical_ms(tso);
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    self.slot.check_lease(&persisted, ts_ms)?;
    let mut candidate = persisted;
    candidate.renew(self.slot.lease_epoch, ts_ms, self.cfg.lease_ttl_ms)?;
    let encoded = candidate.encode()?;
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      return self.fenced_error().await;
    }
    self.slot = candidate;
    self.last_maintain_ms = wall_ms;
    self.arm_safe_point().await
  }

  /// Installs the PD GC barrier for the confirmed position.
  ///
  /// `engine/cdc` namespaces every barrier by keyspace, engine and slot and
  /// pins the keyspace `txn_safe_point`; the identifier of this sink must match
  /// that scheme before it may write. The protected timestamp also advances
  /// monotonically, so a stale confirmed position can never move an already
  /// installed barrier backwards.
  async fn arm_safe_point(&mut self) -> Result<()> {
    if !SafePointRegistration::is_namespaced(self.backend.keyspace_id(), &self.service_id) {
      return Err(Error::Protocol(
        "PD safe point service id is not keyspace scoped".into(),
      ));
    }
    let requested = safe_point(self.slot.confirmed_commit_ts);
    if requested < self.safe_point_ts {
      return Err(Error::Protocol("PD safe point would move backwards".into()));
    }
    self
      .backend
      .update_service_safe_point(&self.service_id, requested, self.cfg.safe_point_ttl_s)
      .await?;
    self.safe_point_ts = requested;
    Ok(())
  }

  /// Builds a fencing error from the freshly persisted epoch.
  async fn fenced_error(&self) -> Result<()> {
    let persisted_epoch = match self.backend.get(&self.slot_key).await? {
      Some(raw) => SlotState::decode(&raw).map_or(0, |state| state.lease_epoch),
      None => 0,
    };
    Err(Error::LeaseFenced(
      self.slot.name.clone(),
      self.slot.lease_epoch,
      persisted_epoch,
    ))
  }

  /// Persists the slot and releases its lease, never overwriting a new owner.
  pub async fn persist_finish(&mut self) -> Result<()> {
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      self.release_lease();
      return Ok(());
    };
    let persisted = SlotState::decode(&raw)?;
    if persisted.creation_gen != self.slot.creation_gen
      || persisted.session_id != self.slot.session_id
      || persisted.temporary != self.slot.temporary
      || persisted.lease_epoch != self.slot.lease_epoch
      || persisted.lease_owner != self.slot.lease_owner
    {
      self.release_lease();
      return Ok(());
    }
    if self.slot.temporary {
      // A temporary slot never outlives its stream; remove both rows and the
      // PD GC barrier in one guarded transaction.
      let snapshot = snapshot_key(self.cfg.org_id.get(), self.cfg.db_id.get(), &self.slot.name);
      let write_li = [
        ReplWrite::Delete {
          key: self.slot_key.clone(),
        },
        ReplWrite::Delete { key: snapshot },
      ];
      let guard_li = [(self.slot_key.clone(), Some(raw))];
      if !self.backend.write_atomic(&guard_li, &write_li).await? {
        // A new owner replaced the lease between the read and the CAS; its PD
        // safe point must survive this fenced cleanup.
        self.release_lease();
        return self.fenced_error().await;
      }
      self.release_lease();
      self
        .backend
        .delete_service_safe_point(&self.service_id)
        .await?;
      return Ok(());
    }
    let mut released = persisted;
    released.release();
    let encoded = released.encode()?;
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      self.release_lease();
      return self.fenced_error().await;
    }
    self.slot = released;
    self.release_lease();
    Ok(())
  }

  /// Applies one subscriber feedback frame.
  pub async fn on_standby_status(&mut self, data: &[u8]) -> Result<()> {
    let message = ReplMsg::parse(data).map_err(|err| Error::Protocol(err.to_string()))?;
    match message {
      ReplMsg::StandbyStatusUpdate {
        flush_lsn,
        reply_requested,
        ..
      } => {
        self.confirm(flush_lsn).await?;
        if reply_requested {
          let wal_end = self.safe_wal_end()?;
          self.emit_keepalive(wal_end, true)?;
        }
        Ok(())
      }
      // Hot-standby feedback is meaningful only to a physical standby; consuming
      // it keeps a standard PostgreSQL 19 subscriber connected.
      ReplMsg::HotStandbyFeedback { .. } => Ok(()),
      _ => Err(Error::Protocol(
        "expected StandbyStatusUpdate or HotStandbyFeedback".into(),
      )),
    }
  }

  /// Persists a confirmed flush position and renews the PD safe point.
  pub(super) async fn confirm(&mut self, flush_lsn: u64) -> Result<()> {
    let flush_ts = LsnTsoCodec::lsn_to_commit_ts(flush_lsn)?;
    if flush_ts > self.last_commit_ts {
      return Err(Error::Protocol(
        "subscriber confirmed a position that was never sent".into(),
      ));
    }
    let interval = (self.cfg.lease_ttl_ms / 3).max(1);
    let wall_ms = now_ms();
    if flush_lsn <= self.slot.confirmed_flush_lsn
      && self.last_maintain_ms != 0
      && wall_ms.saturating_sub(self.last_maintain_ms) < interval
    {
      return Ok(());
    }
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    // Lease expiry must follow the globally monotonic PD clock, not this
    // node's wall clock, and is checked before any state progress is built.
    let tso = self.backend.current_tso().await?;
    let ts_ms = tso_physical_ms(tso);
    self.slot.check_lease(&persisted, ts_ms)?;
    let mut candidate = persisted;
    candidate.acknowledge(flush_lsn)?;
    candidate.renew(self.slot.lease_epoch, ts_ms, self.cfg.lease_ttl_ms)?;
    let encoded = candidate.encode()?;
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      return self.fenced_error().await;
    }
    self.slot = candidate;
    self.last_maintain_ms = wall_ms;
    self.arm_safe_point().await
  }
}

/// RAII ownership of one replication slot lease.
///
/// The guard releases the lease with the same fenced compare-and-put the
/// stream used before, so a cancelled `START_REPLICATION` can never leave the
/// slot owned until its TTL expires. `disarm` marks an explicit release so the
/// drop stays allocation- and RPC-free on the normal path.
pub(super) struct SlotLeaseGuard<B: ReplBackend + 'static> {
  backend: B,
  slot_key: Vec<u8>,
  identity: SlotIdentity,
  lease_epoch: u64,
  lease_owner: u64,
  service_id: String,
  snapshot: Option<Vec<u8>>,
  armed: bool,
}

impl<B: ReplBackend + 'static> SlotLeaseGuard<B> {
  /// Builds the guard only when this stream actually owns the lease.
  pub(super) fn new(
    backend: &B,
    cfg: &ReplConfig,
    slot: &SlotState,
    slot_key: &[u8],
    service_id: &str,
  ) -> Option<Self> {
    super::owns_lease(slot).then(|| Self {
      backend: backend.clone(),
      slot_key: slot_key.to_vec(),
      identity: SlotIdentity::of(slot),
      lease_epoch: slot.lease_epoch,
      lease_owner: slot.lease_owner,
      service_id: service_id.to_owned(),
      snapshot: slot
        .temporary
        .then(|| snapshot_key(cfg.org_id.get(), cfg.db_id.get(), &slot.name)),
      armed: true,
    })
  }

  /// Disarms the guard once the caller released the lease explicitly.
  pub(super) fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<B: ReplBackend + 'static> Drop for SlotLeaseGuard<B> {
  /// Releases the slot lease when the stream is dropped without `finish`.
  ///
  /// A cancelled `START_REPLICATION` can drop the stream between the lease
  /// compare-and-put and the first frame. The cleanup runs on the local
  /// executor because the backend is `!Send`; when no executor is active the
  /// lease simply expires with its TTL.
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let backend = self.backend.clone();
    let key = self.slot_key.clone();
    let identity = self.identity.clone();
    let lease_epoch = self.lease_epoch;
    let lease_owner = self.lease_owner;
    let service_id = self.service_id.clone();
    let snapshot = self.snapshot.clone();
    let _ = try_spawn_local(async move {
      let Ok(Some(raw)) = backend.get(&key).await else {
        return;
      };
      let Ok(persisted) = SlotState::decode(&raw) else {
        return;
      };
      if !identity.matches(&persisted)
        || persisted.lease_epoch != lease_epoch
        || persisted.lease_owner != lease_owner
      {
        return;
      }
      if let Some(snapshot) = snapshot {
        let write_li = [
          ReplWrite::Delete { key: key.clone() },
          ReplWrite::Delete { key: snapshot },
        ];
        let guard_li = [(key, Some(raw))];
        let Ok(true) = backend.write_atomic(&guard_li, &write_li).await else {
          return;
        };
        let _ = backend.delete_service_safe_point(&service_id).await;
      } else {
        // Release the freshest persisted row so a confirmed position advanced
        // by this stream is preserved instead of reverting to the stream start.
        let mut released = persisted;
        released.release();
        if let Ok(encoded) = released.encode() {
          let _ = backend.compare_and_put(&key, Some(&raw), &encoded).await;
        }
      }
    });
  }
}
