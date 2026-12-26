//! Subscription worker loop and initial copy replay.

use anydb_autoid::{KvAutoIdStore, SysIdAllocator};
use anydb_base::{LeaseOwnerId, TimeoutBudget, UserId};
use anydb_catalog::{Catalog, SubLease};
use hio_ctrl::ExpBackoff;
use hio_exec::cold_stack;
use hio_sync::AbortSource;
use log::error;

use super::*;
use crate::engine::{SubscriptionSyncState, subscription_state_key};

mod copy;
mod lease;

use self::{
  copy::{reset_and_pin_slot_snapshot, run_initial_copy},
  lease::{
    LeaseGatedSink, LeaseScope, RenewReq, SUB_LEASE_TTL_MS, SUB_LEASE_WAIT_MS, SessionEnd,
    SubscriptionLeaseGuard, acquire_subscription_lease, renew_subscription_lease,
    wait_lease_or_abort, wait_or_abort,
  },
};

type ExitHook = Rc<dyn Fn(u64)>;

/// Shared resources for spawning an inbound subscription worker.
pub(crate) struct SubscribeCtx<B: KvStore + Clone + 'static> {
  pub(crate) backend: B,
  pub(crate) catalog: Rc<Catalog<B>>,
  pub(crate) dir: Rc<RefCell<OrgCatalog>>,
  pub(crate) auto_id: Rc<AutoIdCache<B>>,
  pub(crate) sys_id: Rc<SysIdAllocator<KvAutoIdStore<B>>>,
  pub(crate) tier2: Tier2State<B>,
  pub(crate) engine_rc: Option<Rc<EngineCtx<B>>>,
  pub(crate) auth: Option<SessionIdentity>,
}

/// Per-run identity, entry and lifecycle hooks of one subscription worker.
pub(crate) struct SubscribeRun {
  pub(crate) owner_id: LeaseOwnerId,
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) entry: SubscriptionEntry,
  pub(crate) run_id: u64,
  pub(crate) abort: AbortToken,
  pub(crate) on_exit: ExitHook,
}

/// Runs the worker exit hook even when the task future is dropped on unwind.
struct ExitGuard {
  run_id: u64,
  on_exit: Option<ExitHook>,
}

impl Drop for ExitGuard {
  fn drop(&mut self) {
    if let Some(on_exit) = self.on_exit.take() {
      on_exit(self.run_id);
    }
  }
}

/// State owned by one running subscription worker across lease generations.
struct SubscriptionWorkerCtx<B: KvStore + Clone + 'static> {
  catalog: Rc<Catalog<B>>,
  dir: Rc<RefCell<OrgCatalog>>,
  conn_spec: ConnInfoSpec,
  entry: SubscriptionEntry,
  sink: EmbedInboundSink<B>,
  abort: AbortToken,
  owner_id: LeaseOwnerId,
  org_id: OrgId,
  db_id: DatabaseId,
}

/// Inputs for one lease-gated replication session attempt.
struct SubscriptionSessionCtx<'a, B: KvStore + Clone + 'static> {
  conn_spec: &'a ConnInfoSpec,
  entry: &'a SubscriptionEntry,
  sink: &'a mut EmbedInboundSink<B>,
  abort: &'a AbortToken,
  guard: &'a Rc<SubscriptionLeaseGuard>,
  lease_stop: &'a AbortToken,
  dir: &'a Rc<RefCell<OrgCatalog>>,
  org_id: OrgId,
  db_id: DatabaseId,
}

/// Spawns one local inbound replication worker task for an enabled subscription.
///
/// The task acquires the distributed KV lease keyed by `(org, db, pg_oid)` and
/// exits whenever its registration is aborted or its generation disappears.
pub(crate) fn spawn_subscription<B: KvStore + Clone + 'static>(
  ctx: SubscribeCtx<B>,
  run: SubscribeRun,
) {
  let SubscribeCtx {
    backend,
    catalog,
    dir,
    auto_id,
    sys_id,
    tier2,
    engine_rc,
    auth,
  } = ctx;
  let SubscribeRun {
    owner_id,
    org_id,
    db_id,
    entry,
    run_id,
    abort,
    on_exit,
  } = run;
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
  let exit_guard = ExitGuard {
    run_id,
    on_exit: Some(on_exit),
  };

  spawn_local(cold_stack(async move {
    let _exit_guard = exit_guard;
    match cold_stack(load_subscription_sync(&catalog, &sync_key, &abort)).await {
      Ok(Some(sync_state)) => {
        sink = sink.with_subscription_sync(sync_key, sync_state);
        cold_stack(run_subscription_worker(SubscriptionWorkerCtx {
          catalog,
          dir,
          conn_spec,
          entry: sub_entry,
          sink,
          abort,
          owner_id,
          org_id,
          db_id,
        }))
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
  }));
}

#[inline(never)]
async fn load_subscription_sync<B: KvStore + Clone + 'static>(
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
#[inline(never)]
async fn run_subscription_worker<B: KvStore + Clone + 'static>(ctx: SubscriptionWorkerCtx<B>) {
  let SubscriptionWorkerCtx {
    catalog,
    dir,
    conn_spec,
    entry,
    mut sink,
    abort,
    owner_id,
    org_id,
    db_id,
  } = ctx;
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
    let Some(lease) = cold_stack(acquire_subscription_lease(
      &catalog, org_id, db_id, owner_id, slot_id, &abort,
    ))
    .await
    else {
      break;
    };
    let lease_stop = Rc::new(AbortSource::new());
    let lease_token = lease_stop.token();
    let guard = Rc::new(SubscriptionLeaseGuard::new(
      abort.clone(),
      lease_token.clone(),
      Rc::clone(&dir),
      LeaseScope {
        org_id,
        db_id,
        pg_oid: entry.pg_oid,
        owner_id,
      },
      SUB_LEASE_TTL_MS,
    ));
    let renew_guard = Rc::clone(&guard);
    let renew_abort = abort.clone();
    let renew_lease_stop = Rc::clone(&lease_stop);
    let template = SubLease {
      owner_id,
      expire_ts_ms: lease.expire_ts_ms,
      slot_id,
    };
    let renew_req = RenewReq {
      catalog: Rc::clone(&catalog),
      org_id,
      db_id,
      template,
    };
    spawn_local(cold_stack(async move {
      renew_subscription_lease(
        renew_req,
        renew_abort,
        Rc::clone(&renew_lease_stop),
        renew_guard,
      )
      .await;
    }));
    let end = cold_stack(run_subscription_session(SubscriptionSessionCtx {
      conn_spec: &conn_spec,
      entry: &entry,
      sink: &mut sink,
      abort: &abort,
      guard: &guard,
      lease_stop: &lease_token,
      dir: &dir,
      org_id,
      db_id,
    }))
    .await;
    lease_stop.abort();
    let _ = cold_stack(catalog.release_sub_lease(
      org_id.get(),
      db_id.get(),
      slot_id,
      owner_id,
      TimeoutBudget::empty(),
    ))
    .await;
    if end == SessionEnd::Stop || abort.is_aborted() {
      break;
    }
    if wait_or_abort(&abort, Duration::from_millis(SUB_LEASE_WAIT_MS)).await {
      break;
    }
  }
}

#[inline(never)]
async fn run_subscription_session<B: KvStore + Clone + 'static>(
  ctx: SubscriptionSessionCtx<'_, B>,
) -> SessionEnd {
  let SubscriptionSessionCtx {
    conn_spec,
    entry,
    sink,
    abort,
    guard,
    lease_stop,
    dir,
    org_id,
    db_id,
  } = ctx;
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
    if let Err(abort_err) = cold_stack(sink.abort()).await {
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
    match cold_stack(sink.refresh_subscription_sync()).await {
      Ok(Some(lsn)) => {
        if let Err(err) = cold_stack(sink.settle_pending_commit_recovery()).await {
          warn!(
            "subscription `{}` pending recovery settle failed: {err}",
            entry.name
          );
          if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
            break;
          }
          continue;
        }
        start_lsn = lsn;
      }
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
      select(
        lease_stop.aborted(),
        cold_stack(PgReplSubscriber::connect(cfg.clone())),
      ),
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

    if let Err(err) = cold_stack(sub.identify_system()).await {
      warn!(
        "subscription `{}` IDENTIFY_SYSTEM failed: {err}",
        entry.name
      );
      if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }

    if let Err(err) = cold_stack(sub.load_remote_extension_type()).await {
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
        let _ = cold_stack(sub.drop_replication_slot()).await;
        recreate_slot = false;
      }
      // The slot's consistent point and every initial COPY must read the same
      // snapshot. Export the slot-creation snapshot and import that exact
      // snapshot into this transaction before any COPY starts.
      if let Err(err) = cold_stack(sub.begin_snapshot_txn()).await {
        warn!(
          "subscription `{}` snapshot transaction failed: {err}",
          entry.name
        );
        if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
      match cold_stack(sub.create_exported_slot_use_snapshot(&entry.slot_name)).await {
        Ok(created) => {
          create_slot_pending = false;
          start_lsn = created.consistent_point;
          // A freshly created slot owns a new snapshot, so every table must
          // recopy against its consistent point instead of an older slot's
          // completed state. Partially applied rows and copy cursors from a
          // failed attempt are cleared in the same reset.
          if guard.check().is_err() {
            let _ = cold_stack(sub.abort_snapshot_txn()).await;
            break;
          }
          if let Err(err) = cold_stack(sink.reset_initial_copy()).await {
            warn!(
              "subscription `{}` initial copy reset after slot creation failed: {err}",
              entry.name
            );
            let _ = cold_stack(sub.abort_snapshot_txn()).await;
            recreate_slot = true;
            create_slot_pending = true;
            if wait_lease_or_abort(abort, lease_stop, retry_backoff.next_delay()).await {
              break;
            }
            continue;
          }
          sink.set_applied_lsn(start_lsn);
          if guard.check().is_err() {
            let _ = cold_stack(sub.abort_snapshot_txn()).await;
            break;
          }
          if let Err(err) = cold_stack(sink.persist_subscription_sync()).await {
            warn!(
              "subscription `{}` sync state persist after slot creation failed: {err}",
              entry.name
            );
            let _ = cold_stack(sub.abort_snapshot_txn()).await;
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
          let _ = cold_stack(sub.abort_snapshot_txn()).await;
          if slot_conflict(&err, &entry.slot_name) {
            // The slot of this subscription already exists on the publisher,
            // so creation is done. Restart during initial copy must reuse the
            // slot snapshot or recreate the owned slot, never copy from a new
            // snapshot while keeping unordered stream offsets.
            create_slot_pending = false;
            if copy_pending && sink.initial_copy_needs_reset() {
              match cold_stack(reset_and_pin_slot_snapshot(
                &mut sub,
                &mut sink,
                entry,
                &mut start_lsn,
              ))
              .await
              {
                Ok(()) => in_snapshot_txn = true,
                Err(snap_err) => {
                  warn!(
                    "subscription `{}` could not reuse the existing slot snapshot: {snap_err}",
                    entry.name
                  );
                  let _ = cold_stack(sub.drop_replication_slot()).await;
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
          match cold_stack(reset_and_pin_slot_snapshot(
            &mut sub,
            &mut sink,
            entry,
            &mut start_lsn,
          ))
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
        } else if let Err(err) = cold_stack(sub.begin_snapshot_txn()).await {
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
      let copy_res = cold_stack(run_initial_copy(&mut sub, &mut sink, in_snapshot_txn)).await;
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
            if !sink.has_active_txn()
              && guard.check().is_ok()
              && let Err(reset_err) = cold_stack(sink.reset_initial_copy()).await
            {
              warn!(
                "subscription `{}` initial copy reset failed: {reset_err}",
                entry.name
              );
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

    if in_snapshot_txn && let Err(err) = cold_stack(sub.commit_snapshot_txn()).await {
      warn!(
        "subscription `{}` snapshot transaction commit failed: {err}",
        entry.name
      );
      if entry.create_slot {
        recreate_slot = true;
        create_slot_pending = true;
      }
      if guard.check().is_ok()
        && let Err(reset_err) = cold_stack(sink.reset_initial_copy()).await
      {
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
    if let Err(err) = cold_stack(sub.start_replication(start_lsn)).await {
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
    let res = cold_stack(sub.run(&mut sink, &stream_token)).await;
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
