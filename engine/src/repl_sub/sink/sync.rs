//! Durable subscription sync state and initial-copy cursor management.

use core::result::Result as StdResult;

use anydb_base::LeaseOwnerId;
use anydb_catalog::TableMeta;
use anydb_spi_kv::KvStore;
use anydb_store::TableStore;

use super::{
  EmbedInboundSink, GinOp, InboundRelation, PendingCommit, ReplError, ReplResult,
  pending::PendingResolution, pending_commit_key,
};
use crate::{
  engine::{SubTablePhase, SubscriptionSyncState},
  sql::{
    dml_host::{HnswRowStage, scan::TablePageCursor},
    exec_bridge::handle_col,
  },
};

/// Maximum deleted rows staged inside one initial-copy reset transaction.
pub(crate) const RESET_COPY_BATCH_ROWS: usize = 512;

/// Key suffix of one table's durable initial-copy batch cursor.
const COPY_CURSOR_SUFFIX: &[u8] = b"copy";
/// Key suffix storing the last committed inbound transaction `start_ts`.
const PENDING_ACK_SUFFIX: &[u8] = b"pack";

/// Durable state of one initial `COPY` table stream.
pub(super) struct CopyCtx {
  /// Publisher schema name.
  pub(super) schema: String,
  /// Publisher table name.
  pub(super) table: String,
  /// Rows durably committed by completed batches of this table copy.
  pub(super) committed: u64,
  /// Rows inserted by the currently open transaction.
  pub(super) pending: u64,
  /// Whether the durable cursor was already loaded or settled for this stream.
  pub(super) cursor_loaded: bool,
  /// Number of leading rows to skip when replaying a partially copied table.
  pub(super) skip_left: u64,
}

/// Durable subscription cursor and table phases bound to one inbound sink.
pub(super) struct SubSyncCtx {
  /// Raw key of the persisted subscription sync row.
  pub(super) key: Vec<u8>,
  /// Pending state advanced by the open transaction.
  pub(super) state: SubscriptionSyncState,
  /// State already committed to storage.
  pub(super) committed: SubscriptionSyncState,
}

/// Raw key of one table's committed initial-copy row cursor.
pub(super) fn copy_cursor_key(sync_key: &[u8], schema: &str, table: &str) -> Vec<u8> {
  let mut key =
    Vec::with_capacity(sync_key.len() + COPY_CURSOR_SUFFIX.len() + 8 + schema.len() + table.len());
  key.extend_from_slice(sync_key);
  key.extend_from_slice(COPY_CURSOR_SUFFIX);
  key.extend_from_slice(&(schema.len() as u32).to_be_bytes());
  key.extend_from_slice(schema.as_bytes());
  key.extend_from_slice(&(table.len() as u32).to_be_bytes());
  key.extend_from_slice(table.as_bytes());
  key
}

/// Decodes one persisted initial-copy row cursor.
pub(super) fn decode_copy_cursor(raw: &[u8]) -> StdResult<u64, &'static str> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| "corrupt initial-copy cursor: invalid payload length")?;
  Ok(u64::from_be_bytes(bytes))
}

/// Raw key storing the `start_ts` of the latest committed inbound transaction.
pub(super) fn pending_ack_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(sync_key.len() + PENDING_ACK_SUFFIX.len());
  key.extend_from_slice(sync_key);
  key.extend_from_slice(PENDING_ACK_SUFFIX);
  key
}

/// Decodes the `start_ts` stored under [`pending_ack_key`].
pub(super) fn decode_pending_ack(raw: &[u8]) -> Option<u64> {
  let bytes: [u8; 8] = raw.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  /// Binds durable subscription synchronization state to this sink.
  ///
  /// Every subsequent inbound commit persists `state` in the same TiKV
  /// transaction as the replicated rows, so a committed apply can never lose
  /// its subscription cursor or table phase.
  #[must_use]
  pub fn with_subscription_sync(mut self, key: Vec<u8>, state: SubscriptionSyncState) -> Self {
    self.sub_sync = Some(SubSyncCtx {
      key,
      committed: state.clone(),
      state,
    });
    self
  }

  /// Current subscription sync state bound to this sink.
  #[must_use]
  pub fn subscription_sync(&self) -> Option<&SubscriptionSyncState> {
    self.sub_sync.as_ref().map(|ctx| &ctx.state)
  }

  /// Whether initial copy already persisted partial copy progress or a slot
  /// consistent point without finishing every table, requiring a slot-snapshot
  /// alignment and reset before another snapshot copy can run.
  #[must_use]
  pub fn initial_copy_needs_reset(&self) -> bool {
    if self.copy_ctx.as_ref().is_some_and(|ctx| ctx.committed > 0) {
      return true;
    }
    self.sub_sync.as_ref().is_some_and(|ctx| {
      (ctx.committed.table_li.is_empty() && ctx.committed.applied_lsn != 0)
        || ctx
          .committed
          .table_li
          .iter()
          .any(|entry| entry.phase != SubTablePhase::Ready)
    })
  }

  /// Whether one table already completed its initial snapshot copy.
  #[must_use]
  pub fn is_table_copy_ready(&self, schema: &str, table: &str) -> bool {
    self
      .sub_sync
      .as_ref()
      .is_some_and(|ctx| ctx.state.is_table_ready(schema, table))
  }

  /// Marks one table as `DATA_COPY` before its snapshot copy starts.
  pub fn begin_table_copy(&mut self, schema: &str, table: &str) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx
        .state
        .set_table_phase(schema, table, SubTablePhase::DataCopy);
    }
    self.copy_ctx = Some(CopyCtx {
      schema: schema.to_owned(),
      table: table.to_owned(),
      committed: 0,
      pending: 0,
      cursor_loaded: false,
      skip_left: 0,
    });
  }

  /// Persists one table as `READY` after its snapshot copy completes.
  ///
  /// # Errors
  ///
  /// Returns the storage failure when the state row cannot be committed; the
  /// in-memory state then reverts to the last committed snapshot.
  pub async fn finish_table_copy(&mut self, schema: &str, table: &str) -> ReplResult<()> {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx
        .state
        .set_table_phase(schema, table, SubTablePhase::Ready);
    }
    let res = self.persist_subscription_sync().await;
    if res.is_ok() {
      self.copy_ctx = None;
    }
    res
  }

  /// Advances the applied publisher LSN, never moving it backwards.
  pub fn set_applied_lsn(&mut self, lsn: u64) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state.applied_lsn = ctx.state.applied_lsn.max(lsn);
    }
  }

  /// Clears table phases and the cursor before a new slot snapshot starts.
  pub fn reset_subscription_sync(&mut self) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state.applied_lsn = 0;
      ctx.state.reset_phases();
    }
    self.copy_ctx = None;
  }

  /// Persists the current subscription sync state in its own transaction.
  ///
  /// # Errors
  ///
  /// Returns the storage failure when the state row cannot be committed.
  pub async fn persist_subscription_sync(&mut self) -> ReplResult<()> {
    let Some((key, encoded)) = self
      .sub_sync
      .as_ref()
      .map(|ctx| (ctx.key.clone(), ctx.state.encode()))
    else {
      return Ok(());
    };
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.put(&key, &encoded) {
      let _ = txn.rollback().await;
      self.restore_sync_state();
      return Err(ReplError::Backend(err.to_string()));
    }
    match txn.commit().await {
      Ok(_) => {
        if let Some(ctx) = self.sub_sync.as_mut() {
          ctx.committed = ctx.state.clone();
        }
        Ok(())
      }
      Err(err) => {
        self.restore_sync_state();
        Err(ReplError::Backend(err.to_string()))
      }
    }
  }

  /// Drops uncommitted sync advances back to the last committed snapshot.
  pub(super) fn restore_sync_state(&mut self) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state = ctx.committed.clone();
    }
  }

  /// Raw key of the bound subscription sync row, if any.
  pub(super) fn sync_key(&self) -> Option<Vec<u8>> {
    self.sub_sync.as_ref().map(|ctx| ctx.key.clone())
  }

  /// Reloads durable subscription progress and clears a settled pending commit.
  ///
  /// Returns `Ok(None)` while an undetermined commit still cannot be proven,
  /// so the caller stops requesting and applying new work instead of replaying
  /// from a stale in-memory cursor.
  pub async fn refresh_subscription_sync(&mut self) -> ReplResult<Option<u64>> {
    let Some(sync_key) = self.sync_key() else {
      return Ok(Some(0));
    };
    self.pending_checked = true;
    let pending_key = pending_commit_key(&sync_key);
    let raw_li = self.leader_get_li(&[sync_key.clone(), pending_key]).await?;
    let sync_raw = raw_li.first().cloned().flatten();
    if self.pending_commit.is_none()
      && let Some(raw) = raw_li.get(1).cloned().flatten()
    {
      self.pending_commit = Some(
        PendingCommit::decode(&raw)
          .map_err(|msg| ReplError::Hook(format!("corrupt pending commit row: {msg}")))?,
      );
    }
    if self.pending_commit.is_some() {
      if self.resolve_pending_with_sync(sync_raw.as_deref()).await?
        == PendingResolution::Undetermined
      {
        return Ok(None);
      }
      return Ok(Some(
        self
          .sub_sync
          .as_ref()
          .map_or(0, |ctx| ctx.committed.applied_lsn),
      ));
    }
    let state = match sync_raw.as_deref() {
      Some(raw) => SubscriptionSyncState::decode(raw)
        .map_err(|msg| ReplError::Hook(format!("subscription sync row is corrupt: {msg}")))?,
      None => SubscriptionSyncState::default(),
    };
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state = state.clone();
      ctx.committed = state;
    }
    Ok(Some(
      self
        .sub_sync
        .as_ref()
        .map_or(0, |ctx| ctx.committed.applied_lsn),
    ))
  }

  /// Hydrates `committed` and `skip_left` from the durable `COPY` cursor once per copy stream.
  pub(super) async fn hydrate_copy_cursor(&mut self) -> ReplResult<()> {
    let Some((schema, table)) = self
      .copy_ctx
      .as_ref()
      .filter(|ctx| !ctx.cursor_loaded)
      .map(|ctx| (ctx.schema.clone(), ctx.table.clone()))
    else {
      return Ok(());
    };
    let durable = if let Some(sync_key) = self.sync_key() {
      let cursor_key = copy_cursor_key(&sync_key, &schema, &table);
      let raw = self
        .leader_get_li(&[cursor_key])
        .await?
        .into_iter()
        .next()
        .flatten();
      match raw.as_deref() {
        Some(bytes) => decode_copy_cursor(bytes).map_err(|msg| ReplError::Hook(msg.to_owned()))?,
        None => 0,
      }
    } else {
      0
    };
    if let Some(ctx) = self.copy_ctx.as_mut()
      && !ctx.cursor_loaded
      && ctx.schema == schema
      && ctx.table == table
    {
      ctx.committed = ctx.committed.max(durable);
      ctx.skip_left = ctx.skip_left.max(durable);
      ctx.cursor_loaded = true;
    }
    Ok(())
  }

  /// Consumes one already-committed row from a resumed `COPY` stream.
  pub(super) fn consume_copy_skip(&mut self, relation: &InboundRelation) -> bool {
    if let Some(ctx) = self.copy_ctx.as_mut()
      && ctx.schema == relation.nspname
      && ctx.table == relation.relname
      && ctx.skip_left > 0
    {
      ctx.skip_left = ctx.skip_left.saturating_sub(1);
      return true;
    }
    false
  }

  /// Counts one applied initial-copy row in the open batch.
  pub(super) fn note_copy_row(&mut self, relation: &InboundRelation) {
    if let Some(ctx) = self.copy_ctx.as_mut()
      && ctx.schema == relation.nspname
      && ctx.table == relation.relname
    {
      ctx.pending = ctx.pending.saturating_add(1);
    }
  }

  /// Resolves target physical stores (`leaf_table_li` if partitioned, else single store).
  pub(super) fn target_store_li(
    &self,
    meta: &TableMeta,
  ) -> ReplResult<Vec<(TableMeta, TableStore)>> {
    if self
      .tier2
      .is_partitioned(self.org_id, self.db_id, meta.table_id)
    {
      self.leaf_table_li(meta.table_id)
    } else {
      let store = TableStore::new(meta.clone(), handle_col(meta))
        .map_err(|err| ReplError::Hook(err.to_string()))?;
      Ok(vec![(meta.clone(), store)])
    }
  }

  /// Deletes one scanned page of `store` inside the active inbound transaction
  /// and stages matching HNSW/GIN delete mutations, returning deleted row count.
  pub(super) async fn delete_next_store_page(
    &mut self,
    store: &TableStore,
    parent_table_id: u64,
    cursor: &mut TablePageCursor,
  ) -> ReplResult<Option<usize>> {
    let txn_rc = self.ensure_txn_rc().await?;
    let handle_li = {
      let mut txn = txn_rc.lock().await;
      let Some(page) = cursor
        .next_page(&mut *txn, store, &[])
        .await
        .map_err(|err| ReplError::Hook(err.message.to_string()))?
      else {
        return Ok(None);
      };
      let mut handle_li = Vec::with_capacity(page.len());
      for (handle, _) in page {
        store
          .delete(&mut *txn, &handle)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        handle_li.push(handle);
      }
      handle_li
    };
    let deleted = handle_li.len();
    for handle in &handle_li {
      self.stage_hnsw(HnswRowStage {
        table_id: parent_table_id,
        handle,
        old_handle: None,
      });
    }
    let op_li: Vec<GinOp> = handle_li
      .iter()
      .filter_map(|handle| self.tier2.gin_op_delete(parent_table_id, handle))
      .collect();
    self.apply_gin_op_li(op_li).await?;
    Ok(Some(deleted))
  }

  /// Clears every partially copied table, its indexes and its durable cursor
  /// in bounded transactions before recopy.
  ///
  /// Intermediate batches preserve the durable sync state so any crash or
  /// lease loss mid-reset leaves `initial_copy_needs_reset()` true; only the
  /// final batch removes the copy cursors and resets the sync metadata.
  pub async fn reset_initial_copy(&mut self) -> ReplResult<()> {
    self.reset_initial_copy_with_fence(None, || Ok(())).await
  }

  /// Bounded initial-copy reset fenced by a distributed subscription owner lease.
  pub(in crate::repl_sub) async fn reset_initial_copy_with_fence(
    &mut self,
    fence: Option<(u64, LeaseOwnerId)>,
    mut check_guard: impl FnMut() -> ReplResult<()>,
  ) -> ReplResult<()> {
    let mut target_li: Vec<(String, String)> = self
      .sub_sync
      .as_ref()
      .map(|ctx| {
        ctx
          .committed
          .table_li
          .iter()
          .map(|entry| (entry.schema.clone(), entry.table.clone()))
          .collect()
      })
      .unwrap_or_default();
    if let Some(copy) = &self.copy_ctx
      && !target_li
        .iter()
        .any(|(schema, table)| schema == &copy.schema && table == &copy.table)
    {
      target_li.push((copy.schema.clone(), copy.table.clone()));
    }
    let mut target_meta_li = Vec::with_capacity(target_li.len());
    for (schema, table) in &target_li {
      let meta = {
        let dir = self.dir.borrow();
        let Some(schema_entry) = dir.schema(self.org_id, self.db_id, schema) else {
          target_meta_li.push((None, schema.clone(), table.clone()));
          continue;
        };
        dir
          .table_in(self.org_id, self.db_id, schema_entry.schema_id, table)
          .map(|entry| entry.meta.clone())
      };
      target_meta_li.push((meta, schema.clone(), table.clone()));
    }
    let sync_key = self.sync_key();
    check_guard()?;
    self.begin_inbound(self.txn_source).await?;
    let outcome: ReplResult<()> = async {
      let mut batch_rows = 0_usize;
      for (meta, ..) in &target_meta_li {
        let Some(meta) = meta else {
          continue;
        };
        let parent_table_id = meta.table_id.get();
        let store_li = self.target_store_li(meta)?;
        for (_, store) in store_li {
          let mut cursor = TablePageCursor::new();
          while let Some(deleted) = self
            .delete_next_store_page(&store, parent_table_id, &mut cursor)
            .await?
          {
            batch_rows = batch_rows.saturating_add(deleted);
            if batch_rows >= RESET_COPY_BATCH_ROWS {
              check_guard()?;
              if let Some((slot_id, owner_id)) = fence {
                self.fence_subscription_commit(slot_id, owner_id).await?;
              }
              self.commit_inbound(0).await?;
              batch_rows = 0;
              check_guard()?;
              self.begin_inbound(self.txn_source).await?;
            }
          }
        }
      }
      if let Some(key) = &sync_key {
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        for (_, schema, table) in &target_meta_li {
          let cursor_key = copy_cursor_key(key, schema, table);
          txn
            .delete(&cursor_key)
            .map_err(|err| ReplError::Backend(err.to_string()))?;
        }
      }
      self.reset_subscription_sync();
      check_guard()?;
      if let Some((slot_id, owner_id)) = fence {
        self.fence_subscription_commit(slot_id, owner_id).await?;
      }
      self.commit_inbound(0).await?;
      Ok(())
    }
    .await;
    if outcome.is_err() {
      let _ = self.abort_inbound().await;
    }
    outcome
  }

  /// Drops pending initial-copy rows when their batch rolls back.
  pub(super) fn clear_copy_pending(&mut self) {
    if let Some(ctx) = self.copy_ctx.as_mut() {
      ctx.pending = 0;
    }
  }
}
