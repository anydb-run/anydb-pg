//! Durable subscription sync state and initial-copy cursor management.

use core::result::Result as StdResult;

use anydb_kv::KvClient;
use anydb_store::TableStore;

use super::{
  EmbedInboundSink, InboundRelation, PendingCommit, ReplError, ReplResult, pending_commit_key,
};
use super::pending::PendingResolution;
use crate::{
  engine::{SubTablePhase, SubscriptionSyncState},
  sql::{
    dml_host::scan::TablePageCursor,
    exec_bridge::handle_col,
  },
};

/// Key suffix of one table's durable initial-copy batch cursor.
const COPY_CURSOR_SUFFIX: &[u8] = b"copy";

/// Durable state of one initial `COPY` table stream.
pub(super) struct CopyCtx {
  /// Publisher schema name.
  pub(super) schema: String,
  /// Publisher table name.
  pub(super) table: String,
  /// Whether the committed cursor must be loaded from storage.
  pub(super) loaded: bool,
  /// Rows consumed from the current `COPY` stream, 1-based.
  pub(super) stream_pos: u64,
  /// Rows durably committed by completed batches of this table copy.
  pub(super) committed: u64,
  /// Rows inserted by the currently open transaction.
  pub(super) pending: u64,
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
  let mut key = Vec::with_capacity(
    sync_key.len() + COPY_CURSOR_SUFFIX.len() + 8 + schema.len() + table.len(),
  );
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

impl<B: KvClient> EmbedInboundSink<B> {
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
    let resume = self.sub_sync.as_ref().is_some_and(|ctx| {
      ctx.committed.table_phase(schema, table) == Some(SubTablePhase::DataCopy)
    });
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx
        .state
        .set_table_phase(schema, table, SubTablePhase::DataCopy);
    }
    self.copy_ctx = Some(CopyCtx {
      schema: schema.to_owned(),
      table: table.to_owned(),
      loaded: !resume,
      stream_pos: 0,
      committed: 0,
      pending: 0,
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
    let raw_li = self
      .leader_get_li(&[sync_key.clone(), pending_key])
      .await?;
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

  /// Loads the committed batch cursor of the active initial-copy table once.
  async fn load_copy_cursor(&mut self) -> ReplResult<()> {
    let need_load = self.copy_ctx.as_ref().is_some_and(|ctx| !ctx.loaded);
    if !need_load {
      return Ok(());
    }
    let key = {
      let Some(ctx) = self.copy_ctx.as_ref() else {
        return Ok(());
      };
      let Some(sub) = self.sub_sync.as_ref() else {
        if let Some(ctx) = self.copy_ctx.as_mut() {
          ctx.loaded = true;
        }
        return Ok(());
      };
      copy_cursor_key(&sub.key, &ctx.schema, &ctx.table)
    };
    let txn_rc = self.ensure_txn_rc().await?;
    let raw = {
      let mut txn = txn_rc.lock().await;
      txn
        .get(&key)
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?
    };
    let committed = match raw {
      Some(bytes) => {
        decode_copy_cursor(&bytes).map_err(|msg| ReplError::Hook(msg.to_owned()))?
      }
      None => 0,
    };
    if let Some(ctx) = self.copy_ctx.as_mut() {
      ctx.committed = committed;
      ctx.loaded = true;
    }
    Ok(())
  }

  /// Advances the initial-copy cursor and reports whether this row belongs to
  /// an already committed batch that must not be applied again.
  pub(super) async fn copy_row_committed(&mut self, relation: &InboundRelation) -> ReplResult<bool> {
    let matches = self.copy_ctx.as_ref().is_some_and(|ctx| {
      ctx.schema == relation.nspname && ctx.table == relation.relname
    });
    if !matches {
      return Ok(false);
    }
    self.load_copy_cursor().await?;
    let Some(ctx) = self.copy_ctx.as_mut() else {
      return Ok(false);
    };
    ctx.stream_pos = ctx.stream_pos.saturating_add(1);
    Ok(ctx.stream_pos <= ctx.committed)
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

  /// Clears every partially copied table and its durable cursor before recopy.
  ///
  /// A failed initial copy may have committed earlier batches durably. Recreating
  /// the slot without removing those rows makes the retry collide on primary
  /// keys, so the reset and the cursor deletion commit in one transaction.
  pub async fn reset_initial_copy(&mut self) -> ReplResult<()> {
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
    let sync_key = self.sync_key();
    let mut txn = self.begin_txn(self.txn_source).await?;
    let outcome: ReplResult<()> = async {
      for (schema, table) in &target_li {
        if let Some(key) = &sync_key {
          let cursor_key = copy_cursor_key(key, schema, table);
          txn
            .delete(&cursor_key)
            .map_err(|err| ReplError::Backend(err.to_string()))?;
        }
        let meta = {
          let dir = self.dir.borrow();
          let Some(schema_entry) = dir.schema(self.org_id, self.db_id, schema) else {
            continue;
          };
          dir
            .table_in(self.org_id, self.db_id, schema_entry.schema_id, table)
            .map(|entry| entry.meta.clone())
        };
        let Some(meta) = meta else {
          continue;
        };
        let store = TableStore::new(meta.clone(), handle_col(&meta))
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        let mut cursor = TablePageCursor::new();
        loop {
          let Some(page) = cursor
            .next_page(&mut txn, &store, &[])
            .await
            .map_err(|err| ReplError::Hook(err.message.to_string()))?
          else {
            break;
          };
          for (handle, _) in page {
            store
              .delete(&mut txn, &handle)
              .await
              .map_err(|err| ReplError::Hook(err.to_string()))?;
          }
        }
      }
      Ok(())
    }
    .await;
    if let Err(err) = outcome {
      let _ = txn.rollback().await;
      return Err(err);
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    self.reset_subscription_sync();
    Ok(())
  }

  /// Drops pending initial-copy rows when their batch rolls back.
  pub(super) fn clear_copy_pending(&mut self) {
    if let Some(ctx) = self.copy_ctx.as_mut() {
      ctx.pending = 0;
    }
  }
}
