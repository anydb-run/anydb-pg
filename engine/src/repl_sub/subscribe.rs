//! Subscription worker loop and initial copy replay.

use anydb_base::{ExpBackoff, TimeoutBudget};
use anydb_catalog::Catalog;
use log::error;

use super::*;
use crate::{
  engine::{SubscriptionSyncState, subscription_state_key},
  sql::pinned,
};

/// Spawns one local inbound replication worker task for an enabled subscription.
///
/// The task exits automatically when aborted via [`EngineCtx::stop_subscription`]
/// or when [`EngineCtx`] drops.
pub(crate) fn spawn_subscription<B: KvClient>(
  engine: &EngineCtx<B>,
  engine_rc: Option<Rc<EngineCtx<B>>>,
  auth: &SessionIdentity,
  entry: &SubscriptionEntry,
) {
  if !entry.enabled || entry.conninfo.trim().is_empty() {
    return;
  }
  let conn_spec = match parse_conninfo(&entry.conninfo) {
    Ok(spec) => spec,
    Err(err) => {
      warn!("subscription `{}` has invalid conninfo: {err}", entry.name);
      return;
    }
  };
  let (run_id, abort) = engine.register_subscription_abort(auth.org_id, auth.db_id, &entry.name);
  let mut sink = EmbedInboundSink::new(
    InboundSinkStorage {
      backend: engine.backend.clone(),
    },
    Rc::clone(&engine.catalog.dir),
    auth.org_id,
    auth.db_id,
    Rc::clone(&engine.catalog.auto_id),
  )
  .with_tier2(engine.tier2.clone_repl_handle())
  .with_row_id_allocator(Rc::clone(&engine.catalog.sys_id));
  if let Some(engine_rc) = engine_rc {
    sink = sink.with_trigger_host(engine_rc, auth.clone());
  }
  let sub_entry = entry.clone();
  let weak_sub = Rc::downgrade(&engine.cluster.sub_abort);
  let catalog = Rc::clone(&engine.catalog.kv);
  let sync_key = subscription_state_key(auth.org_id, auth.db_id, entry.pg_oid);

  spawn_local(pinned(|| async move {
    match load_subscription_sync(&catalog, &sync_key, &abort).await {
      Ok(Some(sync_state)) => {
        sink = sink.with_subscription_sync(sync_key, sync_state);
        run_subscription_loop(conn_spec, sub_entry, sink, abort).await;
      }
      Ok(None) => {}
      Err(err) => {
        error!(
          "subscription `{}` (oid={}) sync row is corrupt (key={sync_key:02x?}): {err}; refusing to start",
          sub_entry.name, sub_entry.pg_oid
        );
      }
    }
    if let Some(sub_map) = weak_sub.upgrade() {
      sub_map.borrow_mut().retain(|_, (id, _)| *id != run_id);
    }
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

async fn run_subscription_loop<B: KvClient>(
  conn_spec: ConnInfoSpec,
  entry: SubscriptionEntry,
  mut sink: EmbedInboundSink<B>,
  abort: AbortToken,
) {
  let mut cfg = SubscriberCfg::new(
    &conn_spec.host,
    conn_spec.port,
    &conn_spec.user,
    &conn_spec.database,
    &conn_spec.password,
    &entry.slot_name,
  );
  cfg.ssl_mode = conn_spec.ssl_mode;
  cfg.application_name = conn_spec.application_name;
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

  // The worker never gives up on its own: a publisher that is down for hours
  // must be resumed once it returns, so every wait races the subscription's
  // abort token and only that token can end the loop.
  while !abort.is_aborted() {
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
      if wait_or_abort(&abort, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }
    pending_err = None;
    // The durable sync row is the only source of truth for both the receive
    // cursor and the apply cursor. An unresolved commit yields `None` so the
    // worker neither requests a replay nor acknowledges new progress.
    match sink.refresh_subscription_sync().await {
      Ok(Some(lsn)) => start_lsn = lsn,
      Ok(None) => {
        if wait_or_abort(&abort, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
      Err(err) => {
        warn!(
          "subscription `{}` durable sync refresh failed: {err}",
          entry.name
        );
        if wait_or_abort(&abort, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
    }
    let mut sub = match select(abort.aborted(), PgReplSubscriber::connect(cfg.clone())).await {
      Either::Left(()) => break,
      Either::Right(Ok(sub)) => {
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
      Either::Right(Err(err)) => {
        init_fail_cnt = init_fail_cnt.saturating_add(1);
        debug!(
          "subscription `{}` connect error (attempt {init_fail_cnt}): {err}",
          entry.name
        );
        if wait_or_abort(&abort, retry_backoff.next_delay()).await {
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
      if wait_or_abort(&abort, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }

    if let Err(err) = sub.load_remote_extension_type().await {
      warn!(
        "subscription `{}` extension type discovery failed: {err}",
        entry.name
      );
      if wait_or_abort(&abort, retry_backoff.next_delay()).await {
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
      // snapshot. Opening the repeatable-read transaction first lets slot
      // creation reuse that transaction snapshot with `SNAPSHOT 'use'`,
      // instead of exporting a snapshot that the next command discards.
      if let Err(err) = sub.begin_snapshot_txn().await {
        warn!(
          "subscription `{}` snapshot transaction failed: {err}",
          entry.name
        );
        if wait_or_abort(&abort, retry_backoff.next_delay()).await {
          break;
        }
        continue;
      }
      match sub.create_exported_slot_use_snapshot(&entry.slot_name).await {
        Ok(created) => {
          create_slot_pending = false;
          start_lsn = created.consistent_point;
          // A freshly created slot owns a new snapshot, so every table must
          // recopy against its consistent point instead of an older slot's
          // completed state. Partially applied rows and copy cursors from a
          // failed attempt are cleared in the same reset.
          if let Err(err) = sink.reset_initial_copy().await {
            warn!(
              "subscription `{}` initial copy reset after slot creation failed: {err}",
              entry.name
            );
            let _ = sub.abort_snapshot_txn().await;
            recreate_slot = true;
            create_slot_pending = true;
            if wait_or_abort(&abort, retry_backoff.next_delay()).await {
              break;
            }
            continue;
          }
          sink.set_applied_lsn(start_lsn);
          if let Err(err) = sink.persist_subscription_sync().await {
            warn!(
              "subscription `{}` sync state persist after slot creation failed: {err}",
              entry.name
            );
            let _ = sub.abort_snapshot_txn().await;
            recreate_slot = true;
            create_slot_pending = true;
            if wait_or_abort(&abort, retry_backoff.next_delay()).await {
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
            // so creation is done and the stored start LSN applies.
            create_slot_pending = false;
          } else {
            warn!("subscription `{}` slot creation failed: {err}", entry.name);
            if wait_or_abort(&abort, retry_backoff.next_delay()).await {
              break;
            }
            continue;
          }
        }
      }
    }

    if copy_pending {
      // A pre-created slot has no slot-creation transaction to reuse, so open
      // one explicitly: the attribute metadata and every table COPY must read
      // one repeatable-read snapshot.
      if !in_snapshot_txn {
        if let Err(err) = sub.begin_snapshot_txn().await {
          warn!(
            "subscription `{}` snapshot transaction failed: {err}",
            entry.name
          );
          if wait_or_abort(&abort, retry_backoff.next_delay()).await {
            break;
          }
          continue;
        }
        in_snapshot_txn = true;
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
            if !sink.has_active_txn() {
              if let Err(reset_err) = sink.reset_initial_copy().await {
                warn!(
                  "subscription `{}` initial copy reset failed: {reset_err}",
                  entry.name
                );
              }
              if let Err(persist_err) = sink.persist_subscription_sync().await {
                warn!(
                  "subscription `{}` sync state reset failed: {persist_err}",
                  entry.name
                );
              }
            }
          }
          pending_err = Some(err);
          if wait_or_abort(&abort, retry_backoff.next_delay()).await {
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
        if let Err(reset_err) = sink.reset_initial_copy().await {
          warn!(
            "subscription `{}` initial copy reset failed: {reset_err}",
            entry.name
          );
        }
        if let Err(persist_err) = sink.persist_subscription_sync().await {
          warn!(
            "subscription `{}` sync state reset failed: {persist_err}",
            entry.name
          );
        }
      }
      if wait_or_abort(&abort, retry_backoff.next_delay()).await {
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
      if wait_or_abort(&abort, retry_backoff.next_delay()).await {
        break;
      }
      continue;
    }

    let res = sub.run(&mut sink, &abort).await;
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
    if wait_or_abort(&abort, retry_backoff.next_delay()).await {
      break;
    }
  }
}

async fn run_initial_copy<B: KvClient>(
  sub: &mut PgReplSubscriber,
  sink: &mut EmbedInboundSink<B>,
  snapshot_txn: bool,
) -> ReplResult<()> {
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
      sub.commit_snapshot_txn().await?;
    }
    return Ok(());
  }

  for published in &target_li {
    sink.begin_table_copy(&published.schema, &published.table);
    if let Err(err) = sub
      .copy_initial_table(
        &published.schema,
        &published.table,
        &published.row_filter,
        sink,
      )
      .await
    {
      if snapshot_txn {
        let _ = sub.abort_snapshot_txn().await;
      }
      return Err(err);
    }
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
    sub.commit_snapshot_txn().await.map_err(|err| {
      warn!("subscription snapshot transaction commit failed, aborting initial copy: {err}");
      err
    })?;
  }
  Ok(())
}

async fn wait_or_abort(abort: &AbortToken, dur: Duration) -> bool {
  if abort.is_aborted() {
    return true;
  }
  matches!(select(abort.aborted(), sleep(dur)).await, Either::Left(()))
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
