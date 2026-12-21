//! Subscription worker loop and initial copy replay.

use core::{
  cell::Cell,
  ops::{Deref, DerefMut},
};
use std::time::Instant;

use anydb_autoid::{SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{ExpBackoff, LeaseOwnerId, TimeoutBudget, UserId};
use anydb_catalog::{Catalog, SubLease};
use hio_sync::AbortSource;
use log::error;

use super::*;
use crate::{
  engine::{SubscriptionSyncState, subscription_state_key},
  sql::pinned,
};

/// Lifetime of one distributed subscription owner lease, in milliseconds.
const SUB_LEASE_TTL_MS: u64 = 30_000;
/// Renewal cadence of a live subscription owner lease.
const SUB_LEASE_RENEW_MS: u64 = SUB_LEASE_TTL_MS / 3;
/// Delay between attempts to acquire an owned subscription lease.
const SUB_LEASE_WAIT_MS: u64 = 200;

/// Why one lease-bound subscriber session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionEnd {
  /// The subscription was stopped, disabled, removed, or its engine dropped.
  Stop,
  /// The distributed owner lease was lost and must be reacquired.
  LeaseLost,
}

/// Local lease and directory gate bound to one subscription worker.
struct SubscriptionLeaseGuard {
  origin: Instant,
  expire_ms: Cell<u64>,
  valid: Cell<bool>,
  abort: AbortToken,
  lease_stop: AbortToken,
  dir: Rc<RefCell<OrgCatalog>>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
}

impl SubscriptionLeaseGuard {
  fn new(
    abort: AbortToken,
    lease_stop: AbortToken,
    dir: Rc<RefCell<OrgCatalog>>,
    org_id: OrgId,
    db_id: DatabaseId,
    pg_oid: u32,
    ttl_ms: u64,
  ) -> Self {
    Self {
      origin: Instant::now(),
      expire_ms: Cell::new(ttl_ms),
      valid: Cell::new(true),
      abort,
      lease_stop,
      dir,
      org_id,
      db_id,
      pg_oid,
    }
  }

  fn elapsed_ms(&self) -> u64 {
    u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
  }

  fn renew(&self, ttl_ms: u64) {
    if self.valid.get() {
      self.expire_ms.set(self.elapsed_ms().saturating_add(ttl_ms));
    }
  }

  fn invalidate(&self) {
    self.valid.set(false);
  }

  fn is_live(&self) -> bool {
    self.valid.get() && self.elapsed_ms() < self.expire_ms.get()
  }

  fn check(&self) -> ReplResult<()> {
    if self.abort.is_aborted() {
      return Err(ReplError::Hook(String::from(
        "subscription worker was stopped",
      )));
    }
    if self.lease_stop.is_aborted() || !self.is_live() {
      self.valid.set(false);
      return Err(ReplError::Hook(String::from(
        "subscription owner lease was lost",
      )));
    }
    if !self
      .dir
      .borrow()
      .subscription_enabled_by_oid(self.org_id, self.db_id, self.pg_oid)
    {
      return Err(ReplError::Hook(String::from(
        "subscription is no longer enabled in the local directory",
      )));
    }
    Ok(())
  }
}

/// Sink wrapper that fences every replicated write on live lease ownership.
struct LeaseGatedSink<'a, B: KvClient> {
  inner: &'a mut EmbedInboundSink<B>,
  guard: Rc<SubscriptionLeaseGuard>,
}

impl<'a, B: KvClient> Deref for LeaseGatedSink<'a, B> {
  type Target = EmbedInboundSink<B>;

  fn deref(&self) -> &Self::Target {
    self.inner
  }
}

impl<'a, B: KvClient> DerefMut for LeaseGatedSink<'a, B> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    self.inner
  }
}

impl<'a, B: KvClient> InboundSink for LeaseGatedSink<'a, B> {
  async fn begin(&mut self, txn_source: u64) -> ReplResult<()> {
    self.guard.check()?;
    self.inner.begin(txn_source).await
  }

  async fn commit(&mut self, end_lsn: u64) -> ReplResult<()> {
    self.guard.check()?;
    self.inner.commit(end_lsn).await
  }

  async fn abort(&mut self) -> ReplResult<()> {
    self.inner.abort().await
  }

  async fn relation(&mut self, relation: &InboundRelation) -> ReplResult<()> {
    self.inner.relation(relation).await
  }

  async fn insert(&mut self, relation: &InboundRelation, row: &InboundRow) -> ReplResult<()> {
    self.guard.check()?;
    self.inner.insert(relation, row).await
  }

  async fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> ReplResult<()> {
    self.guard.check()?;
    self.inner.update(relation, old, row).await
  }

  async fn delete(&mut self, relation: &InboundRelation, key: &InboundRow) -> ReplResult<()> {
    self.guard.check()?;
    self.inner.delete(relation, key).await
  }

  async fn truncate(&mut self, rel_id_li: &[u32], option: u8) -> ReplResult<()> {
    self.guard.check()?;
    self.inner.truncate(rel_id_li, option).await
  }

  async fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    self.guard.check()?;
    self.inner.read_row(relation, key).await
  }

  async fn set_session_replication_role(&mut self, replica: bool) -> ReplResult<()> {
    self.inner.set_session_replication_role(replica).await
  }
}

/// Spawns one local inbound replication worker task for an enabled subscription.
///
/// The task acquires the distributed KV lease keyed by `(org, db, pg_oid)` and
/// exits whenever its registration is aborted or its generation disappears.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_subscription<B: KvClient>(
  backend: B,
  catalog: Rc<Catalog<B>>,
  dir: Rc<RefCell<OrgCatalog>>,
  auto_id: Rc<AutoIdCache<B>>,
  sys_id: Rc<SysIdAllocator<TiKvAutoIdStore<B>>>,
  tier2: Tier2State<B>,
  owner_id: LeaseOwnerId,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: SubscriptionEntry,
  run_id: u64,
  abort: AbortToken,
  on_exit: Rc<dyn Fn(u64)>,
  engine_rc: Option<Rc<EngineCtx<B>>>,
  auth: Option<SessionIdentity>,
) {
  if !entry.enabled || entry.conninfo.trim().is_empty() {
    on_exit(run_id);
    return;
  }
  let conn_spec = match parse_conninfo(&entry.conninfo) {
    Ok(spec) => spec,
    Err(err) => {
      warn!("subscription `{}` has invalid conninfo: {err}", entry.name);
      on_exit(run_id);
      return;
    }
  };
  let mut sink = EmbedInboundSink::new(
    InboundSinkStorage {
      backend: backend.clone(),
    },
    Rc::clone(&dir),
    org_id,
    db_id,
    Rc::clone(&auto_id),
  )
  .with_tier2(tier2)
  .with_row_id_allocator(Rc::clone(&sys_id));
  if let Some(engine) = engine_rc.as_ref() {
    let meter_engine = Rc::clone(engine);
    sink = sink.with_usage_meter(Rc::new(move |org, db, hour, delta| {
      meter_engine.record_local_usage_delta(org, db, UserId::new(0), hour, delta);
    }));
  }
  if let (Some(engine_rc), Some(auth)) = (engine_rc, auth) {
    sink = sink.with_trigger_host(engine_rc, auth);
  }
  let sub_entry = entry.clone();
  let sync_key = subscription_state_key(org_id, db_id, entry.pg_oid);

  spawn_local(pinned(|| async move {
    match load_subscription_sync(&catalog, &sync_key, &abort).await {
      Ok(Some(sync_state)) => {
        sink = sink.with_subscription_sync(sync_key, sync_state);
        run_subscription_worker(
          catalog, dir, conn_spec, sub_entry, sink, abort, owner_id, org_id, db_id,
        )
        .await;
      }
      Ok(None) => {}
      Err(err) => {
        error!(
          "subscription `{}` (oid={}) sync row is corrupt (key={sync_key:02x?}): {err}; refusing to start",
          sub_entry.name, sub_entry.pg_oid
        );
      }
    }
    on_exit(run_id);
  }));
}

/// Loads the persisted subscription sync row, retrying transient storage errors.
///
/// Returns `Ok(None)` when the subscription was stopped before the row could be
/// read so the worker exits without touching storage. Returns `Err` when the
/// persisted row is corrupt so the caller fails closed without overwriting it.
async fn load_subscription_sync<B: KvClient>(
  catalog: &Catalog<B>,
  key: &[u8],
  abort: &AbortToken,
) -> Result<Option<SubscriptionSyncState>, &'static str> {
  loop {
    if abort.is_aborted() {
      return Ok(None);
    }
    match catalog.get_raw(key, TimeoutBudget::empty()).await {
      Ok(Some(raw)) => return SubscriptionSyncState::decode(&raw).map(Some),
      Ok(None) => return Ok(Some(SubscriptionSyncState::default())),
      Err(err) => {
        warn!("subscription sync row read failed: {err}");
        if wait_or_abort(abort, Duration::from_millis(200)).await {
          return Ok(None);
        }
      }
    }
  }
}

/// Runs one worker across acquired lease generations until stopped.
#[allow(clippy::too_many_arguments)]
async fn run_subscription_worker<B: KvClient>(
  catalog: Rc<Catalog<B>>,
  dir: Rc<RefCell<OrgCatalog>>,
  conn_spec: ConnInfoSpec,
  entry: SubscriptionEntry,
  mut sink: EmbedInboundSink<B>,
  abort: AbortToken,
  owner_id: LeaseOwnerId,
  org_id: OrgId,
  db_id: DatabaseId,
) {
  let slot_id = u64::from(entry.pg_oid);
  loop {
    if abort.is_aborted() {
      break;
    }
    if !dir
      .borrow()
      .subscription_enabled_by_oid(org_id, db_id, entry.pg_oid)
    {
      break;
    }
    let Some(lease) =
      acquire_subscription_lease(&catalog, org_id, db_id, owner_id, slot_id, &abort).await
    else {
      break;
    };
    let lease_stop = Rc::new(AbortSource::new());
    let lease_token = lease_stop.token();
    let guard = Rc::new(SubscriptionLeaseGuard::new(
      abort.clone(),
      lease_token.clone(),
      Rc::clone(&dir),
      org_id,
      db_id,
      entry.pg_oid,
      SUB_LEASE_TTL_MS,
    ));
    let renew_guard = Rc::clone(&guard);
    let renew_catalog = Rc::clone(&catalog);
    let renew_abort = abort.clone();
    let renew_lease_stop = Rc::clone(&lease_stop);
    let template = SubLease {
      owner_id,
      expire_ts_ms: lease.expire_ts_ms,
      slot_id,
    };
    spawn_local(pinned(|| async move {
      renew_subscription_lease(
        &renew_catalog,
        org_id,
        db_id,
        template,
        renew_abort,
        Rc::clone(&renew_lease_stop),
        renew_guard,
      )
      .await;
    }));
    let end = run_subscription_session(
      &conn_spec,
      &entry,
      &mut sink,
      &abort,
      &guard,
      &lease_token,
      &dir,
      org_id,
      db_id,
    )
    .await;
    lease_stop.abort();
    let _ = catalog
      .release_sub_lease(
        org_id.get(),
        db_id.get(),
        slot_id,
        owner_id,
        TimeoutBudget::empty(),
      )
      .await;
    if end == SessionEnd::Stop || abort.is_aborted() {
      break;
    }
    if wait_or_abort(&abort, Duration::from_millis(SUB_LEASE_WAIT_MS)).await {
      break;
    }
  }
}

/// Acquires or waits for the distributed owner lease of one subscription.
async fn acquire_subscription_lease<B: KvClient>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  owner_id: LeaseOwnerId,
  slot_id: u64,
  abort: &AbortToken,
) -> Option<SubLease> {
  let template = SubLease {
    owner_id,
    expire_ts_ms: 0,
    slot_id,
  };
  loop {
    if abort.is_aborted() {
      return None;
    }
    match catalog
      .acquire_sub_lease(
        org_id.get(),
        db_id.get(),
        template,
        SUB_LEASE_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await
    {
      Ok(Some(lease)) => return Some(lease),
      Ok(None) => {
        if wait_or_abort(abort, Duration::from_millis(SUB_LEASE_WAIT_MS)).await {
          return None;
        }
      }
      Err(err) => {
        warn!(
          "subscription lease acquire failed for org={} db={} oid={slot_id}: {err}",
          org_id.get(),
          db_id.get()
        );
        if wait_or_abort(abort, Duration::from_millis(SUB_LEASE_WAIT_MS)).await {
          return None;
        }
      }
    }
  }
}

/// Renews the owner lease until stopped, losing ownership, or expiry.
async fn renew_subscription_lease<B: KvClient>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  template: SubLease,
  abort: AbortToken,
  lease_stop: Rc<AbortSource>,
  guard: Rc<SubscriptionLeaseGuard>,
) {
  let lease_token = lease_stop.token();
  let interval = Duration::from_millis(SUB_LEASE_RENEW_MS.max(1));
  loop {
    if abort.is_aborted() || lease_stop.is_aborted() {
      return;
    }
    let slept = select(
      abort.aborted(),
      select(lease_stop.aborted(), sleep(interval)),
    )
    .await;
    if !matches!(slept, Either::Right(Either::Right(()))) {
      return;
    }
    match catalog
      .renew_sub_lease(
        org_id.get(),
        db_id.get(),
        template,
        SUB_LEASE_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await
    {
      Ok(Some(_lease)) => guard.renew(SUB_LEASE_TTL_MS),
      Ok(None) => {
        warn!(
          "subscription `{}` lost its distributed lease during renewal",
          template.slot_id
        );
        guard.invalidate();
        lease_stop.abort();
        return;
      }
      Err(err) => {
        warn!(
          "subscription lease renew failed for org={} db={} oid={}: {err}",
          org_id.get(),
          db_id.get(),
          template.slot_id
        );
        if !guard.is_live() || lease_token.is_aborted() {
          guard.invalidate();
          lease_stop.abort();
          return;
        }
      }
    }
  }
}

#[allow(clippy::too_many_arguments)]
async fn run_subscription_session<B: KvClient>(
  conn_spec: &ConnInfoSpec,
  entry: &SubscriptionEntry,
  sink: &mut EmbedInboundSink<B>,
  abort: &AbortToken,
  guard: &Rc<SubscriptionLeaseGuard>,
  lease_stop: &AbortToken,
  dir: &Rc<RefCell<OrgCatalog>>,
  org_id: OrgId,
  db_id: DatabaseId,
) -> SessionEnd {
  let mut sink = LeaseGatedSink {
    inner: sink,
    guard: Rc::clone(guard),
  };
  let mut cfg = SubscriberCfg::new(
    &conn_spec.host,
    conn_spec.port,
    &conn_spec.user,
    &conn_spec.database,
    &conn_spec.password,
    &entry.slot_name,
  );
  cfg.ssl_mode = conn_spec.ssl_mode;
  cfg.application_name = conn_spec.application_name.clone();
  cfg.proto_version = PgOutputVersion::V4;
  cfg.publication_li = entry.pub_li.clone();
  cfg.binary = entry.binary;

  let mut copy_pending = entry.copy_data;
  let mut create_slot_pending = entry.create_slot;
  let mut recreate_slot = false;
  let mut start_lsn: u64;
  let mut init_fail_cnt = 0_u32;
  let mut pending_err: Option<ReplError> = None;
  // Bounded jitter spreads reconnects of independent subscriptions instead of
  // waking every worker on the same fixed 200/250 ms edge.
  let mut retry_backoff = ExpBackoff::new(100_000, 5_000_000, 6).state();

  // The session runs only while this core owns the distributed subscription
  // lease and the local directory still contains the enabled generation.
  while !abort.is_aborted() && !lease_stop.is_aborted() && guard.is_live() {
    if !dir
      .borrow()
      .subscription_enabled_by_oid(org_id, db_id, entry.pg_oid)
    {
      break;
    }
    // Confirm any previously open inbound transaction has finished rolling back
    // before refreshing sync state, reconnecting, or starting replication.
    if let Err(abort_err) = sink.abort().await {
      if let Some(prev_err) = &pending_err {
        warn!(
          "subscription `{}` cleanup abort failed ({abort_err}) after ({prev_err}); deferring reconnect",
          entry.name
        );
      } else {
        warn!(
          "subscription `{}` cleanup abort failed ({abort_err}); deferring reconnect",
          entry.name
        );
      }
      if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }
    pending_err = None;
    if guard.check().is_err() {
      break;
    }
    // The durable sync row is the only source of truth for both the receive
    // cursor and the apply cursor. An unresolved commit yields `None` so the
    // worker neither requests a replay nor acknowledges new progress.
    match sink.refresh_subscription_sync().await {
      Ok(Some(lsn)) => start_lsn = lsn,
      Ok(None) => {
        if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
      Err(err) => {
        warn!(
          "subscription `{}` durable sync refresh failed: {err}",
          entry.name
        );
        if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
    }
    let mut sub = match select(
      abort.aborted(),
      select(lease_stop.aborted(), PgReplSubscriber::connect(cfg.clone())),
    )
    .await
    {
      Either::Left(()) => break,
      Either::Right(Either::Left(())) => break,
      Either::Right(Either::Right(Ok(sub))) => {
        if init_fail_cnt > 0 {
          debug!(
            "subscription `{}` reconnected after {init_fail_cnt} failed attempts",
            entry.name
          );
        }
        init_fail_cnt = 0;
        retry_backoff.reset();
        sub
      }
      Either::Right(Either::Right(Err(err))) => {
        init_fail_cnt = init_fail_cnt.saturating_add(1);
        debug!(
          "subscription `{}` connect error (attempt {init_fail_cnt}): {err}",
          entry.name
        );
        if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
    };

    if let Err(err) = sub.identify_system().await {
      warn!(
        "subscription `{}` IDENTIFY_SYSTEM failed: {err}",
        entry.name
      );
      if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }

    if let Err(err) = sub.load_remote_extension_type().await {
      warn!(
        "subscription `{}` extension type discovery failed: {err}",
        entry.name
      );
      if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }
    sink.set_oid_map(sub.oid_map().clone());

    let mut in_snapshot_txn = false;
    if create_slot_pending {
      if recreate_slot {
        let _ = sub.drop_replication_slot().await;
        recreate_slot = false;
      }
      // The slot's consistent point and every initial COPY must read the same
      // snapshot. Export the slot-creation snapshot and import that exact
      // snapshot into this transaction before any COPY starts.
      if let Err(err) = sub.begin_snapshot_txn().await {
        warn!(
          "subscription `{}` snapshot transaction failed: {err}",
          entry.name
        );
        if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
      match sub
        .create_exported_slot_use_snapshot(&entry.slot_name)
        .await
      {
        Ok(created) => {
          create_slot_pending = false;
          start_lsn = created.consistent_point;
          // A freshly created slot owns a new snapshot, so every table must
          // recopy against its consistent point instead of an older slot's
          // completed state. Partially applied rows and copy cursors from a
          // failed attempt are cleared in the same reset.
          if guard.check().is_err() {
            let _ = sub.abort_snapshot_txn().await;
            break;
          }
          if let Err(err) = sink.reset_initial_copy().await {
            warn!(
              "subscription `{}` initial copy reset after slot creation failed: {err}",
              entry.name
            );
            let _ = sub.abort_snapshot_txn().await;
            recreate_slot = true;
            create_slot_pending = true;
            if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
              break;
            }
            continue;
          }
          sink.set_applied_lsn(start_lsn);
          if guard.check().is_err() {
            let _ = sub.abort_snapshot_txn().await;
            break;
          }
          if let Err(err) = sink.persist_subscription_sync().await {
            warn!(
              "subscription `{}` sync state persist after slot creation failed: {err}",
              entry.name
            );
            let _ = sub.abort_snapshot_txn().await;
            recreate_slot = true;
            create_slot_pending = true;
            if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
              break;
            }
            continue;
          }
          in_snapshot_txn = true;
        }
        Err(err) => {
          let _ = sub.abort_snapshot_txn().await;
          if slot_conflict(&err, &entry.slot_name) {
            // The slot of this subscription already exists on the publisher,
            // so creation is done. Restart during initial copy must reuse the
            // slot snapshot or recreate the owned slot, never copy from a new
            // snapshot while keeping unordered stream offsets.
            create_slot_pending = false;
            if copy_pending && sink.initial_copy_needs_reset() {
              match reset_and_pin_slot_snapshot(
                &mut sub,
                &mut sink,
                &entry,
                &mut start_lsn,
              )
              .await
              {
                Ok(()) => in_snapshot_txn = true,
                Err(snap_err) => {
                  warn!(
                    "subscription `{}` could not reuse the existing slot snapshot: {snap_err}",
                    entry.name
                  );
                  let _ = sub.drop_replication_slot().await;
                  recreate_slot = false;
                  create_slot_pending = true;
                  if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
                    break;
                  }
                  continue;
                }
              }
            }
          } else {
            warn!("subscription `{}` slot creation failed: {err}", entry.name);
            // The remote slot may have been created before the snapshot import
            // or reply failed; drop it before the next create attempt.
            recreate_slot = true;
            if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
              break;
            }
            continue;
          }
        }
      }
    }

    if copy_pending {
      // A pre-created slot has no slot-creation transaction to reuse. Import
      // its exported snapshot and reset partial copy state before opening the
      // repeatable-read COPY snapshot.
      if !in_snapshot_txn {
        if sink.initial_copy_needs_reset() {
          match reset_and_pin_slot_snapshot(
            &mut sub,
            &mut sink,
            &entry,
            &mut start_lsn,
          )
          .await
          {
            Ok(()) => in_snapshot_txn = true,
            Err(err) => {
              warn!(
                "subscription `{}` initial copy snapshot alignment failed: {err}",
                entry.name
              );
              pending_err = Some(err);
              if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
                break;
              }
              continue;
            }
          }
        } else if let Err(err) = sub.begin_snapshot_txn().await {
          warn!(
            "subscription `{}` snapshot transaction failed: {err}",
            entry.name
          );
          if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
            break;
          }
          continue;
        } else {
          in_snapshot_txn = true;
        }
      }
      let copy_res = run_initial_copy(&mut sub, &mut sink, in_snapshot_txn).await;
      // `run_initial_copy` commits or aborts the snapshot transaction before
      // returning, so the next path starts without an open transaction.
      in_snapshot_txn = false;
      match copy_res {
        Ok(()) => {
          sink.set_oid_map(sub.oid_map().clone());
          copy_pending = false;
        }
        Err(err) => {
          warn!("subscription `{}` initial copy failed: {err}", entry.name);
          // Only a subscription that owns slot creation may reset its durable
          // phases, clear the consistent point and recreate the slot.
          if entry.create_slot && !create_slot_pending {
            recreate_slot = true;
            create_slot_pending = true;
            if !sink.has_active_txn() && guard.check().is_ok() {
              if let Err(reset_err) = sink.reset_initial_copy().await {
                warn!(
                  "subscription `{}` initial copy reset failed: {reset_err}",
                  entry.name
                );
              }
            }
          }
          pending_err = Some(err);
          if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
            break;
          }
          continue;
        }
      }
    }

    if in_snapshot_txn && let Err(err) = sub.commit_snapshot_txn().await {
      warn!(
        "subscription `{}` snapshot transaction commit failed: {err}",
        entry.name
      );
      if entry.create_slot {
        recreate_slot = true;
        create_slot_pending = true;
      }
      if guard.check().is_ok() && let Err(reset_err) = sink.reset_initial_copy().await {
        warn!(
          "subscription `{}` initial copy reset failed: {reset_err}",
          entry.name
        );
      }
      if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }

    sub.resume_from(start_lsn);
    if let Err(err) = sub.start_replication(start_lsn).await {
      warn!(
        "subscription `{}` START_REPLICATION failed: {err}",
        entry.name
      );
      if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }

    let stream_stop = Rc::new(AbortSource::new());
    let stream_token = stream_stop.token();
    let stream_source = Rc::clone(&stream_stop);
    let stream_abort = (*abort).clone();
    let stream_lease = (*lease_stop).clone();
    let stream_self = stream_token.clone();
    spawn_local(async move {
      let _ = select(
        stream_abort.aborted(),
        select(stream_lease.aborted(), stream_self.aborted()),
      )
      .await;
      stream_source.abort();
    });
    let res = sub.run(&mut sink, &stream_token).await;
    stream_stop.abort();
    if abort.is_aborted() {
      break;
    }
    if let Err(err) = res {
      warn!(
        "subscription `{}` stream ended with error: {err}",
        entry.name
      );
      pending_err = Some(err);
    }
    if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
      break;
    }
  }
  if abort.is_aborted() {
    SessionEnd::Stop
  } else if lease_stop.is_aborted() || !guard.is_live() {
    SessionEnd::LeaseLost
  } else {
    SessionEnd::Stop
  }
}

async fn run_initial_copy<B: KvClient>(
  sub: &mut PgReplSubscriber,
  sink: &mut LeaseGatedSink<'_, B>,
  snapshot_txn: bool,
) -> ReplResult<()> {
  sink.guard.check()?;
  let table_li = match sub.discover_publication_table_li().await {
    Ok(table_li) => table_li,
    Err(err) => {
      if snapshot_txn {
        let _ = sub.abort_snapshot_txn().await;
      }
      return Err(err);
    }
  };
  let mut target_li = Vec::new();
  for published in table_li {
    if !sink.has_local_table(&published.schema, &published.table) {
      if snapshot_txn {
        let _ = sub.abort_snapshot_txn().await;
      }
      return Err(ReplError::Hook(format!(
        "target table \"{}.{}\" not found in local database",
        published.schema, published.table
      )));
    }
    if !sink.is_table_copy_ready(&published.schema, &published.table) {
      target_li.push(published);
    }
  }
  if target_li.is_empty() {
    if snapshot_txn {
      sink.guard.check()?;
      sub.commit_snapshot_txn().await?;
    }
    return Ok(());
  }

  for published in &target_li {
    sink.guard.check()?;
    sink.begin_table_copy(&published.schema, &published.table);
    if let Err(err) = sub
      .copy_initial_table(
        &published.schema,
        &published.table,
        &published.row_filter,
        &mut *sink,
      )
      .await
    {
      if snapshot_txn {
        let _ = sub.abort_snapshot_txn().await;
      }
      return Err(err);
    }
    sink.guard.check()?;
    if let Err(err) = sink
      .finish_table_copy(&published.schema, &published.table)
      .await
    {
      if snapshot_txn {
        let _ = sub.abort_snapshot_txn().await;
      }
      return Err(err);
    }
  }

  if snapshot_txn {
    // A failed remote COMMIT must abort the copy so the caller resets the
    // durable phases instead of marking the tables complete.
    sink.guard.check()?;
    sub.commit_snapshot_txn().await.map_err(|err| {
      warn!("subscription snapshot transaction commit failed, aborting initial copy: {err}");
      err
    })?;
  }
  Ok(())
}

async fn reset_and_pin_slot_snapshot<B: KvClient>(
  sub: &mut PgReplSubscriber,
  sink: &mut LeaseGatedSink<'_, B>,
  entry: &SubscriptionEntry,
  start_lsn: &mut u64,
) -> ReplResult<()> {
  let (consistent_point, snapshot_opt) = sub.read_slot_snapshot(&entry.slot_name).await?;
  let Some(snapshot_name) = snapshot_opt else {
    return Err(ReplError::Protocol(format!(
      "replication slot \"{}\" has no reusable exported snapshot",
      entry.slot_name
    )));
  };
  sub.begin_imported_snapshot_txn(&snapshot_name).await?;
  let result: ReplResult<()> = async {
    sink.guard.check()?;
    sink.inner.reset_initial_copy().await?;
    sink.inner.set_applied_lsn(consistent_point);
    sink.inner.persist_subscription_sync().await?;
    Ok(())
  }
  .await;
  if let Err(err) = result {
    let _ = sub.abort_snapshot_txn().await;
    return Err(err);
  }
  *start_lsn = consistent_point;
  Ok(())
}

async fn wait_or_abort(abort: &AbortToken, dur: Duration) -> bool {
  if abort.is_aborted() {
    return true;
  }
  matches!(select(abort.aborted(), sleep(dur)).await, Either::Left(()))
}

async fn wait_lease_or_abort(abort: &AbortToken, lease: &AbortToken, dur: Duration) -> bool {
  if abort.is_aborted() || lease.is_aborted() {
    return true;
  }
  matches!(
    select(abort.aborted(), select(lease.aborted(), sleep(dur))).await,
    Either::Left(()) | Either::Right(Either::Left(()))
  )
}

/// Whether one slot-creation failure is the duplicate-object conflict
/// (`SQLSTATE 42710`).
///
/// The subscriber wire layer folds the remote `ErrorResponse` into its primary
/// message, so the conflict is recognized by the exact canonical text that
/// both anydb and stock PostgreSQL emit for a duplicate slot instead of a
/// loose substring probe that unrelated errors could satisfy.
fn slot_conflict(err: &ReplError, slot_name: &str) -> bool {
  match err {
    ReplError::SlotExists(_) => true,
    ReplError::Protocol(msg) => *msg == format!("replication slot \"{slot_name}\" already exists"),
    _ => false,
  }
}
