//! Initial copy replay and slot snapshot re-alignment for subscription sessions.

use log::warn;

use super::*;

#[inline(never)]
pub(super) async fn run_initial_copy<B: KvStore + Clone + 'static>(
  sub: &mut PgReplSubscriber,
  sink: &mut LeaseGatedSink<'_, B>,
  snapshot_txn: bool,
) -> ReplResult<()> {
  sink.guard.check()?;
  let table_li = match pinned(|| sub.discover_publication_table_li()).await {
    Ok(table_li) => table_li,
    Err(err) => {
      if snapshot_txn {
        let _ = pinned(|| sub.abort_snapshot_txn()).await;
      }
      return Err(err);
    }
  };
  let mut target_li = Vec::new();
  for published in table_li {
    if !sink.has_local_table(&published.schema, &published.table) {
      if snapshot_txn {
        let _ = pinned(|| sub.abort_snapshot_txn()).await;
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
      pinned(|| sub.commit_snapshot_txn()).await?;
    }
    return Ok(());
  }

  for published in &target_li {
    sink.guard.check()?;
    sink.begin_table_copy(&published.schema, &published.table);
    if let Err(err) = pinned(|| {
      sub.copy_initial_table(
        &published.schema,
        &published.table,
        &published.row_filter,
        &mut *sink,
      )
    })
    .await
    {
      if snapshot_txn {
        let _ = pinned(|| sub.abort_snapshot_txn()).await;
      }
      return Err(err);
    }
    sink.guard.check()?;
    if let Err(err) = pinned(|| sink.finish_table_copy(&published.schema, &published.table)).await {
      if snapshot_txn {
        let _ = pinned(|| sub.abort_snapshot_txn()).await;
      }
      return Err(err);
    }
  }

  if snapshot_txn {
    // A failed remote COMMIT must abort the copy so the caller resets the
    // durable phases instead of marking the tables complete.
    sink.guard.check()?;
    pinned(|| sub.commit_snapshot_txn()).await.map_err(|err| {
      warn!("subscription snapshot transaction commit failed, aborting initial copy: {err}");
      err
    })?;
  }
  Ok(())
}

#[inline(never)]
pub(super) async fn reset_and_pin_slot_snapshot<B: KvStore + Clone + 'static>(
  sub: &mut PgReplSubscriber,
  sink: &mut LeaseGatedSink<'_, B>,
  entry: &SubscriptionEntry,
  start_lsn: &mut u64,
) -> ReplResult<()> {
  let (consistent_point, snapshot_opt) =
    pinned(|| sub.read_slot_snapshot(&entry.slot_name)).await?;
  let Some(snapshot_name) = snapshot_opt else {
    return Err(ReplError::Protocol(format!(
      "replication slot \"{}\" has no reusable exported snapshot",
      entry.slot_name
    )));
  };
  pinned(|| sub.begin_imported_snapshot_txn(&snapshot_name)).await?;
  let result: ReplResult<()> = pinned(|| async {
    sink.guard.check()?;
    pinned(|| sink.reset_initial_copy()).await?;
    sink.inner.set_applied_lsn(consistent_point);
    pinned(|| sink.inner.persist_subscription_sync()).await?;
    Ok(())
  })
  .await;
  if let Err(err) = result {
    let _ = pinned(|| sub.abort_snapshot_txn()).await;
    return Err(err);
  }
  *start_lsn = consistent_point;
  Ok(())
}
