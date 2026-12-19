//! Inbound apply sink backed by one core TiKV client.

use anydb_autoid::{SysIdAllocator, TiKvAutoIdStore};
use core::{result::Result as StdResult, str::from_utf8};
use anydb_base::{TableId, TimeoutBudget, UserId, now_ms};
use anydb_kv::{GetReq, KvClient, KvError, ReadMode};
use anydb_store::Error as StoreError;
use anydb_trigger::{Action, Event, RowImage, Timing};
use hio::sync::Mutex;
use row::image_of_pairs;
use std::time::Instant;

use super::*;
use crate::{
  engine::{SubTablePhase, SubscriptionSyncState},
  sql::dml_host::{
    HnswBuffer, HnswRowStage, HnswUsageCtx, ReplTriggerRunner, flush_hnsw,
  },
};

mod apply;
mod row;

/// Savepoint name covering one replicated row's staged index mutations.
const ROW_SAVEPOINT: &str = "repl_row";
/// Key suffix of one table's durable initial-copy batch cursor.
const COPY_CURSOR_SUFFIX: &[u8] = b"copy";
/// Key suffix of one subscription's durable undetermined-commit record.
const PENDING_COMMIT_SUFFIX: &[u8] = b"pend";
/// Wire version of the undetermined-commit record.
const PENDING_COMMIT_WIRE_VER: u8 = 1;

/// One table-copy batch that the undetermined commit may have advanced.
#[derive(Debug, Clone)]
struct CopyCommitTarget {
  /// Publisher schema name.
  schema: String,
  /// Publisher table name.
  table: String,
  /// Row cursor value written by the transaction.
  next: u64,
}

/// Identity and durable evidence of an inbound commit whose outcome is unknown.
#[derive(Debug, Clone)]
struct PendingCommit {
  /// Transaction start timestamp used to identify the commit attempt.
  start_ts: u64,
  /// Persisted applied LSN before the transaction.
  before_lsn: u64,
  /// Applied LSN the transaction wrote into the sync row.
  expected_lsn: u64,
  /// Raw sync row before the transaction.
  before_raw: Option<Vec<u8>>,
  /// Encoded sync row the transaction wrote.
  expected_raw: Vec<u8>,
  /// Initial-copy batch cursor the transaction may have advanced.
  copy: Option<CopyCommitTarget>,
  /// Whether the pending record is already durable in storage.
  persisted: bool,
}

impl PendingCommit {
  /// Whether the durable sync row proves that the transaction committed.
  fn sync_confirmed(&self, raw: Option<&[u8]>) -> StdResult<bool, &'static str> {
    let changed = raw != self.before_raw.as_deref();
    if raw == Some(self.expected_raw.as_slice()) && changed {
      return Ok(true);
    }
    match raw {
      Some(bytes) => {
        let state = SubscriptionSyncState::decode(bytes)?;
        Ok(self.expected_lsn > self.before_lsn && state.applied_lsn >= self.expected_lsn)
      }
      None => Ok(false),
    }
  }

  /// Serializes the pending commit record.
  fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(49 + self.expected_raw.len());
    out.push(PENDING_COMMIT_WIRE_VER);
    out.extend_from_slice(&self.start_ts.to_be_bytes());
    out.extend_from_slice(&self.before_lsn.to_be_bytes());
    out.extend_from_slice(&self.expected_lsn.to_be_bytes());
    match &self.before_raw {
      Some(raw) => {
        out.push(1);
        out.extend_from_slice(&(raw.len() as u32).to_be_bytes());
        out.extend_from_slice(raw);
      }
      None => out.push(0),
    }
    out.extend_from_slice(&(self.expected_raw.len() as u32).to_be_bytes());
    out.extend_from_slice(&self.expected_raw);
    match &self.copy {
      Some(copy) => {
        out.push(1);
        for text in [copy.schema.as_str(), copy.table.as_str()] {
          out.extend_from_slice(&(text.len() as u32).to_be_bytes());
          out.extend_from_slice(text.as_bytes());
        }
        out.extend_from_slice(&copy.next.to_be_bytes());
      }
      None => out.push(0),
    }
    out
  }

  /// Decodes a pending commit record, rejecting truncated or trailing bytes.
  fn decode(raw: &[u8]) -> StdResult<Self, &'static str> {
    let mut pos = 0_usize;
    if next_pending_u8(raw, &mut pos)? != PENDING_COMMIT_WIRE_VER {
      return Err("unsupported pending commit version");
    }
    let start_ts = next_pending_u64(raw, &mut pos)?;
    let before_lsn = next_pending_u64(raw, &mut pos)?;
    let expected_lsn = next_pending_u64(raw, &mut pos)?;
    let before_raw = match next_pending_u8(raw, &mut pos)? {
      0 => None,
      1 => Some(next_pending_bytes(raw, &mut pos)?.to_vec()),
      _ => return Err("invalid pending commit marker"),
    };
    let expected_raw = next_pending_bytes(raw, &mut pos)?.to_vec();
    let copy = match next_pending_u8(raw, &mut pos)? {
      0 => None,
      1 => {
        let schema = from_utf8(next_pending_bytes(raw, &mut pos)?)
          .map_err(|_| "pending commit schema is not UTF-8")?
          .to_owned();
        let table = from_utf8(next_pending_bytes(raw, &mut pos)?)
          .map_err(|_| "pending commit table is not UTF-8")?
          .to_owned();
        let next = next_pending_u64(raw, &mut pos)?;
        Some(CopyCommitTarget {
          schema,
          table,
          next,
        })
      }
      _ => return Err("invalid pending copy marker"),
    };
    if pos != raw.len() {
      return Err("trailing bytes in pending commit payload");
    }
    Ok(Self {
      start_ts,
      before_lsn,
      expected_lsn,
      before_raw,
      expected_raw,
      copy,
      persisted: true,
    })
  }
}

fn next_pending_u8(raw: &[u8], pos: &mut usize) -> StdResult<u8, &'static str> {
  let byte = raw
    .get(*pos)
    .copied()
    .ok_or("truncated pending commit payload")?;
  *pos += 1;
  Ok(byte)
}

fn next_pending_u32(raw: &[u8], pos: &mut usize) -> StdResult<u32, &'static str> {
  let end = pos.checked_add(4).ok_or("pending commit length overflow")?;
  let bytes = raw
    .get(*pos..end)
    .ok_or("truncated pending commit payload")?;
  *pos = end;
  Ok(u32::from_be_bytes([
    bytes[0], bytes[1], bytes[2], bytes[3],
  ]))
}

fn next_pending_u64(raw: &[u8], pos: &mut usize) -> StdResult<u64, &'static str> {
  let end = pos.checked_add(8).ok_or("pending commit length overflow")?;
  let bytes = raw
    .get(*pos..end)
    .ok_or("truncated pending commit payload")?;
  *pos = end;
  Ok(u64::from_be_bytes([
    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
  ]))
}

fn next_pending_bytes<'a>(
  raw: &'a [u8],
  pos: &mut usize,
) -> StdResult<&'a [u8], &'static str> {
  let len = next_pending_u32(raw, pos)? as usize;
  let end = pos.checked_add(len).ok_or("pending commit length overflow")?;
  let bytes = raw
    .get(*pos..end)
    .ok_or("truncated pending commit payload")?;
  *pos = end;
  Ok(bytes)
}

/// Durable state of one initial `COPY` table stream.
struct CopyCtx {
  /// Publisher schema name.
  schema: String,
  /// Publisher table name.
  table: String,
  /// Whether the committed cursor must be loaded from storage.
  loaded: bool,
  /// Rows consumed from the current `COPY` stream, 1-based.
  stream_pos: u64,
  /// Rows durably committed by completed batches of this table copy.
  committed: u64,
  /// Rows inserted by the currently open transaction.
  pending: u64,
}

/// Raw key of one table's committed initial-copy row cursor.
fn copy_cursor_key(sync_key: &[u8], schema: &str, table: &str) -> Vec<u8> {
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

/// Raw key of one subscription's durable undetermined-commit record.
fn pending_commit_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(sync_key.len() + PENDING_COMMIT_SUFFIX.len());
  key.extend_from_slice(sync_key);
  key.extend_from_slice(PENDING_COMMIT_SUFFIX);
  key
}

/// Decodes one persisted initial-copy row cursor.
fn decode_copy_cursor(raw: &[u8]) -> StdResult<u64, &'static str> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| "corrupt initial-copy cursor: invalid payload length")?;
  Ok(u64::from_be_bytes(bytes))
}

/// Persistent trigger capability attached to one inbound sink.
struct TriggerCfg<B: KvClient> {
  engine: Rc<EngineCtx<B>>,
  auth: SessionIdentity,
  session_id: u64,
}

/// Storage binding of one inbound replication sink.
pub struct InboundSinkStorage<B: KvClient = TiKvClient> {
  /// Storage backend of the target database.
  pub backend: B,
}

/// Durable subscription cursor and table phases bound to one inbound sink.
struct SubSyncCtx {
  /// Raw key of the persisted subscription sync row.
  key: Vec<u8>,
  /// Pending state advanced by the open transaction.
  state: SubscriptionSyncState,
  /// State already committed to storage.
  committed: SubscriptionSyncState,
}

/// Applies replicated changes from a remote publisher straight into local
/// [`TableStore`] with `txn_source = REPL_INBOUND_SOURCE` for loop avoidance.
pub struct EmbedInboundSink<B: KvClient = TiKvClient> {
  backend: B,
  dir: Rc<RefCell<OrgCatalog>>,
  org_id: OrgId,
  db_id: DatabaseId,
  active_txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  txn_source: u64,
  oid_map: DynamicOidMap,
  rel_table: HashMap<u32, InboundRelation>,
  tier2: Tier2State<B>,
  auto_id: Rc<AutoIdCache<B>>,
  /// Cluster-global allocator for synthetic row handles of primary-key-less tables.
  row_id_alloc: Option<Rc<SysIdAllocator<TiKvAutoIdStore<B>>>>,
  /// HNSW graph mutations staged until the inbound transaction commits.
  hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Replication-role filter applied to inbound trigger firing.
  repl_role: ReplRole,
  /// Trigger-capable engine binding, when row triggers must fire.
  trigger_cfg: Option<TriggerCfg<B>>,
  /// Trigger host of the active inbound transaction.
  trigger: Option<ReplTriggerRunner<B>>,
  /// Durable subscription sync state updated atomically with inbound commits.
  sub_sync: Option<SubSyncCtx>,
  /// Active initial-copy table stream and its committed batch cursor.
  copy_ctx: Option<CopyCtx>,
  /// Inbound commit whose durable decision has not been confirmed yet.
  pending_commit: Option<PendingCommit>,
  /// Whether the durable pending record was checked by this sink.
  pending_checked: bool,
}

impl<B: KvClient> Drop for EmbedInboundSink<B> {
  fn drop(&mut self) {
    if let Some(cfg) = &self.trigger_cfg {
      cfg.engine.tier2.drop_session(cfg.session_id);
    }
  }
}

impl<B: KvClient> EmbedInboundSink<B> {
  /// Creates an inbound sink targeting one `(org_id, db_id)` database.
  #[must_use]
  pub fn new(
    storage: InboundSinkStorage<B>,
    dir: Rc<RefCell<OrgCatalog>>,
    org_id: OrgId,
    db_id: DatabaseId,
    auto_id: Rc<AutoIdCache<B>>,
  ) -> Self {
    Self {
      backend: storage.backend,
      dir,
      org_id,
      db_id,
      active_txn: None,
      txn_source: REPL_INBOUND_SOURCE,
      oid_map: DynamicOidMap::new(),
      rel_table: HashMap::default(),
      tier2: Tier2State::new(),
      auto_id,
      row_id_alloc: None,
      hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
      repl_role: ReplRole::Origin,
      trigger_cfg: None,
      trigger: None,
      sub_sync: None,
      copy_ctx: None,
      pending_commit: None,
      pending_checked: false,
    }
  }

  /// Installs the cluster-global row handle allocator for primary-key-less targets.
  #[must_use]
  pub fn with_row_id_allocator(
    mut self,
    alloc: Rc<SysIdAllocator<TiKvAutoIdStore<B>>>,
  ) -> Self {
    self.row_id_alloc = Some(alloc);
    self
  }

  /// Enables `ENABLE REPLICA`/`ENABLE ALWAYS`/`ENABLE ORIGIN` row triggers through
  /// the shared engine trigger pipeline.
  #[must_use]
  pub fn with_trigger_host(mut self, engine: Rc<EngineCtx<B>>, auth: SessionIdentity) -> Self {
    let session_id = engine.tier2.new_session();
    self.trigger_cfg = Some(TriggerCfg {
      engine,
      auth,
      session_id,
    });
    self
  }

  /// Attaches shared `Tier2State` so inbound writes route partitions and update GIN indexes.
  #[must_use]
  pub fn with_tier2(mut self, tier2: Tier2State<B>) -> Self {
    self.tier2 = tier2;
    self
  }

  /// Replaces the dynamic extension OID lookup table (seeded from `pg_type`).
  pub fn set_oid_map(&mut self, oid_map: DynamicOidMap) {
    self.oid_map = oid_map;
  }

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
  fn restore_sync_state(&mut self) {
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state = ctx.committed.clone();
    }
  }

  /// Advances the persisted subscription cursor without an open transaction.
  async fn persist_applied_lsn(&mut self, lsn: u64) -> ReplResult<()> {
    let changed = if let Some(ctx) = self.sub_sync.as_mut() {
      let next = ctx.state.applied_lsn.max(lsn);
      if next == ctx.state.applied_lsn {
        false
      } else {
        ctx.state.applied_lsn = next;
        true
      }
    } else {
      false
    };
    if changed {
      self.persist_subscription_sync().await?;
    }
    Ok(())
  }

  /// Raw key of the bound subscription sync row, if any.
  fn sync_key(&self) -> Option<Vec<u8>> {
    self.sub_sync.as_ref().map(|ctx| ctx.key.clone())
  }

  /// Reads logical keys from the region leader at a fresh snapshot.
  async fn leader_get_li(&self, key_li: &[Vec<u8>]) -> ReplResult<Vec<Option<Vec<u8>>>> {
    let ts = self
      .backend
      .tso()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    self
      .backend
      .get(GetReq {
        key_li: key_li.to_vec(),
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: Some("repl_sync".into()),
      })
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))
  }

  /// Persists an unresolved commit identity so a restart can resume checking.
  async fn persist_pending_commit(&mut self) -> ReplResult<()> {
    let Some(pending) = self.pending_commit.as_ref().cloned() else {
      return Ok(());
    };
    let Some(sync_key) = self.sync_key() else {
      return Ok(());
    };
    let key = pending_commit_key(&sync_key);
    let raw = pending.encode();
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.put(&key, &raw) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    if let Some(ctx) = self.pending_commit.as_mut() {
      ctx.persisted = true;
    }
    Ok(())
  }

  /// Removes the durable unresolved-commit record once it is settled.
  async fn clear_pending_commit_row(&self, sync_key: &[u8]) -> ReplResult<()> {
    let key = pending_commit_key(sync_key);
    let mut txn = self.begin_txn(self.txn_source).await?;
    if let Err(err) = txn.delete(&key) {
      let _ = txn.rollback().await;
      return Err(ReplError::Backend(err.to_string()));
    }
    txn
      .commit()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    Ok(())
  }

  /// Loads a durable pending commit record left by an earlier worker.
  async fn ensure_pending_loaded(&mut self) -> ReplResult<()> {
    if self.pending_checked {
      return Ok(());
    }
    self.pending_checked = true;
    if self.pending_commit.is_some() {
      return Ok(());
    }
    let Some(sync_key) = self.sync_key() else {
      return Ok(());
    };
    let key = pending_commit_key(&sync_key);
    let raw = self
      .leader_get_li(&[key])
      .await?
      .into_iter()
      .next()
      .flatten();
    if let Some(raw) = raw {
      let pending = PendingCommit::decode(&raw)
        .map_err(|msg| ReplError::Hook(format!("corrupt pending commit row: {msg}")))?;
      self.pending_commit = Some(pending);
    }
    Ok(())
  }

  /// Resolves one pending commit using a strongly consistent sync row read.
  ///
  /// Returns `Ok(true)` once the persisted sync row proves the commit landed
  /// and the in-memory cursors are updated from that durable state.
  async fn resolve_pending_with_sync(&mut self, sync_raw: Option<&[u8]>) -> ReplResult<bool> {
    let Some(pending) = self.pending_commit.clone() else {
      return Ok(true);
    };
    let Some(sync_key) = self.sync_key() else {
      return Ok(true);
    };
    let sync_confirmed = pending
      .sync_confirmed(sync_raw)
      .map_err(|msg| ReplError::Hook(msg.to_owned()))?;
    let mut copy_cursor = None;
    // A copy cursor reaching `next` proves the transaction committed: the
    // cursor advances atomically with the rows, while later copy batches
    // leave the sync row bytes unchanged because `commit(0)` keeps the LSN.
    let confirmed = if let Some(copy) = &pending.copy {
      let cursor_key = copy_cursor_key(&sync_key, &copy.schema, &copy.table);
      let raw = self
        .leader_get_li(&[cursor_key])
        .await?
        .into_iter()
        .next()
        .flatten();
      let cursor = match raw.as_deref() {
        Some(bytes) => {
          decode_copy_cursor(bytes).map_err(|msg| ReplError::Hook(msg.to_owned()))?
        }
        None => 0,
      };
      if cursor >= copy.next {
        copy_cursor = Some(cursor);
        true
      } else {
        false
      }
    } else {
      sync_confirmed
    };
    if !confirmed {
      return Ok(false);
    }
    let state = match sync_raw {
      Some(raw) => SubscriptionSyncState::decode(raw)
        .map_err(|msg| ReplError::Hook(format!("subscription sync row is corrupt: {msg}")))?,
      None => SubscriptionSyncState::default(),
    };
    if let Some(ctx) = self.sub_sync.as_mut() {
      ctx.state = state.clone();
      ctx.committed = state;
    }
    if let Some(copy) = &pending.copy
      && let Some(cursor) = copy_cursor
      && let Some(ctx) = self.copy_ctx.as_mut()
      && ctx.schema == copy.schema
      && ctx.table == copy.table
    {
      ctx.committed = ctx.committed.max(cursor);
      ctx.pending = 0;
    }
    // The durable sync row in this transaction proved the commit landed, so
    // the undetermined transaction identity is no longer needed.
    self.active_txn = None;
    self.pending_commit = None;
    if pending.persisted
      && let Err(err) = self.clear_pending_commit_row(&sync_key).await
    {
      warn!("failed to clear pending subscription commit row: {err}");
    }
    Ok(true)
  }

  /// Attempts to resolve a pending commit without trusting an in-memory lsn.
  async fn try_resolve_pending_commit(&mut self) -> ReplResult<bool> {
    let Some(sync_key) = self.sync_key() else {
      return Ok(true);
    };
    let raw = self
      .leader_get_li(&[sync_key])
      .await?
      .into_iter()
      .next()
      .flatten();
    self.resolve_pending_with_sync(raw.as_deref()).await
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
      if !self.resolve_pending_with_sync(sync_raw.as_deref()).await? {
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

  pub(crate) fn has_local_table(&self, schema: &str, table: &str) -> bool {
    let dir = self.dir.borrow();
    let Some(schema) = dir.schema(self.org_id, self.db_id, schema) else {
      return false;
    };
    dir
      .table_in(self.org_id, self.db_id, schema.schema_id, table)
      .is_some()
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
  async fn copy_row_committed(&mut self, relation: &InboundRelation) -> ReplResult<bool> {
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
  fn note_copy_row(&mut self, relation: &InboundRelation) {
    if let Some(ctx) = self.copy_ctx.as_mut()
      && ctx.schema == relation.nspname
      && ctx.table == relation.relname
    {
      ctx.pending = ctx.pending.saturating_add(1);
    }
  }

  /// Drops pending initial-copy rows when their batch rolls back.
  fn clear_copy_pending(&mut self) {
    if let Some(ctx) = self.copy_ctx.as_mut() {
      ctx.pending = 0;
    }
  }

  /// HNSW registry consulted for staged row mutations.
  fn hnsw_tier2(&self) -> &Tier2State<B> {
    match &self.trigger_cfg {
      Some(cfg) => &cfg.engine.tier2,
      None => &self.tier2,
    }
  }

  /// Session holder charged for inbound HNSW sidecar rows.
  fn hnsw_owner(&self) -> Option<u64> {
    self
      .trigger_cfg
      .as_ref()
      .and_then(|cfg| cfg.auth.user_id.map(UserId::get))
  }

  /// Stages one row's HNSW mutations in the active inbound transaction buffer.
  pub(super) fn stage_hnsw(&self, stage: HnswRowStage<'_>) {
    let buffer = Rc::clone(&self.hnsw_pending);
    buffer.borrow_mut().stage_row(self.hnsw_tier2(), stage);
  }

  async fn begin_txn(&self, txn_source: u64) -> ReplResult<SqlTxn<B>> {
    // The inbound transaction stays open for the whole source transaction, so
    // a statement-scale deadline would abort a healthy apply that simply
    // carried more work than the default allows. The subscriber apply loop owns
    // progress and cancellation; the storage transaction itself gets no
    // synthetic deadline.
    let cfg = SqlTxnCfg::new()
      .with_txn_source(txn_source)
      .with_budget(TimeoutBudget::empty());
    SqlTxn::begin(self.backend.clone(), cfg)
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))
  }

  async fn start_trigger_runner(&mut self, txn: Rc<Mutex<SqlTxn<B>>>) -> ReplResult<()> {
    let Some(cfg) = self.trigger_cfg.as_ref() else {
      self.trigger = None;
      return Ok(());
    };
    let engine = Rc::clone(&cfg.engine);
    let auth = cfg.auth.clone();
    let session_id = cfg.session_id;
    let runner = ReplTriggerRunner::new(engine, auth, txn, self.repl_role, session_id)
      .await
      .map_err(ReplError::Hook)?;
    self.trigger = Some(runner);
    Ok(())
  }

  async fn ensure_txn_rc(&mut self) -> ReplResult<Rc<Mutex<SqlTxn<B>>>> {
    if self.active_txn.is_none() {
      let txn = Rc::new(Mutex::new(self.begin_txn(self.txn_source).await?));
      self.active_txn = Some(Rc::clone(&txn));
      if let Err(err) = self.start_trigger_runner(Rc::clone(&txn)).await {
        self.active_txn = None;
        let _ = txn.lock().await.rollback().await;
        return Err(err);
      }
    }
    self
      .active_txn
      .as_ref()
      .map(Rc::clone)
      .ok_or_else(|| ReplError::Hook(String::from("missing inbound transaction")))
  }

  /// Applies one staged GIN mutation to the active inbound transaction.
  async fn apply_gin_op(&mut self, op: Option<GinOp>) -> ReplResult<()> {
    let Some(op) = op else {
      return Ok(());
    };
    self.apply_gin_op_li(vec![op]).await
  }

  /// Applies a batch of staged GIN mutations to the active inbound transaction.
  async fn apply_gin_op_li(&mut self, op_li: Vec<GinOp>) -> ReplResult<()> {
    if op_li.is_empty() {
      return Ok(());
    }
    let txn_rc = self.ensure_txn_rc().await?;
    let ts = self
      .backend
      .tso()
      .await
      .map_err(|err| ReplError::Backend(err.to_string()))?;
    let mut table_id_li = Vec::new();
    for op in &op_li {
      let table_id = match op {
        GinOp::Upsert { table_id, .. } | GinOp::Delete { table_id, .. } => *table_id,
      };
      if !table_id_li.contains(&table_id) {
        table_id_li.push(table_id);
      }
    }
    let mut txn = txn_rc.lock().await;
    if let Some(cfg) = &self.trigger_cfg {
      for table_id in table_id_li {
        cfg.engine.track_gin_sidecars(&mut txn, table_id);
      }
    }
    let Self {
      tier2,
      auto_id,
      org_id,
      db_id,
      ..
    } = self;
    let budget = txn.budget();
    let mut store = TiKvGinStore::new(&mut *txn);
    let alloc = GinDocAllocator::new(auto_id.as_ref());
    let ctx = GinWriteCtx {
      org_id: *org_id,
      db_id: *db_id,
      tso_ms: tso_physical_ms(ts),
      budget,
    };
    tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
      .await
      .map_err(ReplError::Hook)
  }

  /// Allocates one synthetic physical row handle for a primary-key-less insert.
  pub(super) async fn alloc_row_id(&self) -> ReplResult<Handle> {
    let budget = TimeoutBudget::empty();
    let id = if let Some(alloc) = &self.row_id_alloc {
      alloc
        .next_row_id(self.org_id, self.db_id, now_ms(), budget)
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?
    } else if let Some(cfg) = &self.trigger_cfg {
      cfg
        .engine
        .alloc_row_id(self.org_id, self.db_id, budget)
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?
    } else {
      return Err(ReplError::Hook(String::from(
        "inbound sink has no synthetic row id allocator",
      )));
    };
    Ok(Handle::Int(id))
  }

  async fn stored_image(
    &mut self,
    parent: &TableMeta,
    store: &TableStore,
    handle: &Handle,
  ) -> ReplResult<Option<RowImage>> {
    let txn_rc = self.ensure_txn_rc().await?;
    let mut txn = txn_rc.lock().await;
    let stored = store
      .get(&mut *txn, handle, &store.full_projection())
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok(stored.map(|pairs| image_of_pairs(parent, &pairs)))
  }

  async fn push_row_savepoint(
    &mut self,
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<bool> {
    self.hnsw_pending.borrow_mut().savepoint(ROW_SAVEPOINT);
    let Some(runner) = runner.as_mut() else {
      return Ok(false);
    };
    if let Err(err) = runner.push_row_savepoint().await {
      let mut pending = self.hnsw_pending.borrow_mut();
      pending.rollback_to(ROW_SAVEPOINT);
      pending.release(ROW_SAVEPOINT);
      return Err(ReplError::Hook(err));
    }
    Ok(true)
  }

  async fn finish_row_savepoint(
    &mut self,
    runner: &mut Option<ReplTriggerRunner<B>>,
    saved: bool,
    outcome: ReplResult<()>,
  ) -> ReplResult<()> {
    {
      let mut pending = self.hnsw_pending.borrow_mut();
      match &outcome {
        Ok(()) => pending.release(ROW_SAVEPOINT),
        Err(_) => {
          pending.rollback_to(ROW_SAVEPOINT);
          pending.release(ROW_SAVEPOINT);
        }
      }
    }
    if let Some(runner) = runner.as_mut()
      && saved
    {
      match &outcome {
        Ok(()) => {
          runner
            .release_row_savepoint()
            .await
            .map_err(ReplError::Hook)?;
        }
        Err(_) => {
          let _ = runner.rollback_row_savepoint().await;
        }
      }
    }
    outcome
  }
}

impl<B: KvClient> InboundSink for EmbedInboundSink<B> {
  async fn begin(&mut self, txn_source: u64) -> ReplResult<()> {
    self.ensure_pending_loaded().await?;
    if self.pending_commit.is_some() {
      if self.try_resolve_pending_commit().await? {
        // The durable sync row proved the previous commit landed.
      } else {
        return Err(ReplError::Protocol(
          "previous inbound commit is undetermined".into(),
        ));
      }
    }
    if self.active_txn.is_some() {
      return Err(ReplError::Protocol(
        "inbound transaction started before the previous one committed".into(),
      ));
    }
    self.txn_source = txn_source;
    self.trigger = None;
    self.hnsw_pending.borrow_mut().clear();
    self.clear_copy_pending();
    let txn = Rc::new(Mutex::new(self.begin_txn(txn_source).await?));
    self.active_txn = Some(Rc::clone(&txn));
    if let Err(err) = self.start_trigger_runner(Rc::clone(&txn)).await {
      self.active_txn = None;
      let _ = txn.lock().await.rollback().await;
      self.restore_sync_state();
      return Err(err);
    }
    Ok(())
  }

  async fn commit(&mut self, end_lsn: u64) -> ReplResult<()> {
    if let Some(mut runner) = self.trigger.take() {
      runner.fire_deferred().await.map_err(ReplError::Hook)?;
      let gin_li = runner.take_gin_pending();
      if !gin_li.is_empty() {
        self.apply_gin_op_li(gin_li).await?;
      }
    }
    let txn_rc = match self.active_txn.take() {
      Some(txn_rc) => txn_rc,
      None => {
        self.hnsw_pending.borrow_mut().clear();
        return Err(ReplError::Protocol(
          "commit without an open inbound transaction".into(),
        ));
      }
    };
    {
      let mut txn = txn_rc.lock().await;
      let start_ts = txn.start_ts();
      let sync_before = self
        .sub_sync
        .as_ref()
        .map(|ctx| (ctx.committed.applied_lsn, ctx.committed.encode()));
      let put_res = if let Some(ctx) = self.sub_sync.as_mut() {
        ctx.state.applied_lsn = ctx.state.applied_lsn.max(end_lsn);
        let key = ctx.key.clone();
        let encoded = ctx.state.encode();
        txn.put(&key, &encoded)
      } else {
        Ok(())
      };
      let mut copy_commit = None;
      let mut copy_target = None;
      let copy_put_res = if let Some(ctx) = self.copy_ctx.as_ref()
        && ctx.pending > 0
      {
        let next = ctx.committed.saturating_add(ctx.pending);
        copy_commit = Some(next);
        copy_target = Some(CopyCommitTarget {
          schema: ctx.schema.clone(),
          table: ctx.table.clone(),
          next,
        });
        match self.sub_sync.as_ref() {
          Some(sub) => {
            let key = copy_cursor_key(&sub.key, &ctx.schema, &ctx.table);
            txn.put(&key, &next.to_be_bytes())
          }
          None => Ok(()),
        }
      } else {
        Ok(())
      };
      if let Err(err) = put_res.and(copy_put_res) {
        let _ = txn.rollback().await;
        drop(txn);
        self.hnsw_pending.borrow_mut().clear();
        self.restore_sync_state();
        self.clear_copy_pending();
        return Err(ReplError::Backend(err.to_string()));
      }
      let hnsw_stage = {
        let pending = self.hnsw_pending.borrow();
        if pending.is_empty() {
          Ok(())
        } else {
          pending.stage_intent_li(&mut txn, self.org_id, self.db_id, start_ts)
        }
      };
      if let Err(err) = hnsw_stage {
        let _ = txn.rollback().await;
        drop(txn);
        self.hnsw_pending.borrow_mut().clear();
        self.restore_sync_state();
        self.clear_copy_pending();
        return Err(ReplError::Backend(err.to_string()));
      }
      let commit_res = txn.commit().await;
      let outcome = match commit_res {
        Ok(outcome) => {
          drop(txn);
          if let Some(ctx) = self.sub_sync.as_mut() {
            ctx.committed = ctx.state.clone();
          }
          if let Some(next) = copy_commit
            && let Some(ctx) = self.copy_ctx.as_mut()
          {
            ctx.committed = next;
            ctx.pending = 0;
          }
          outcome
        }
        Err(err) => {
          let undetermined = matches!(
            txn.commit().await,
            Err(StoreError::Kv(KvError::RegionError(_)))
          );
          if undetermined {
            let (before_lsn, before_raw) = match sync_before {
              Some((lsn, raw)) => (lsn, Some(raw)),
              None => (end_lsn, None),
            };
            let (expected_lsn, expected_raw) = match self.sub_sync.as_ref() {
              Some(ctx) => (ctx.state.applied_lsn, ctx.state.encode()),
              None => (end_lsn, SubscriptionSyncState::default().encode()),
            };
            drop(txn);
            self.hnsw_pending.borrow_mut().clear();
            self.restore_sync_state();
            self.clear_copy_pending();
            self.pending_commit = Some(PendingCommit {
              start_ts,
              before_lsn,
              expected_lsn,
              before_raw,
              expected_raw,
              copy: copy_target,
              persisted: false,
            });
            // Keep the transaction handle so the undetermined identity stays
            // pinned until the durable sync row proves its decision.
            self.active_txn = Some(Rc::clone(&txn_rc));
            drop(txn_rc);
            match self.try_resolve_pending_commit().await {
              Ok(true) => return Ok(()),
              Ok(false) => {
                if let Err(persist_err) = self.persist_pending_commit().await {
                  warn!("subscription pending commit persist failed: {persist_err}");
                }
                return Err(ReplError::Backend(err.to_string()));
              }
              Err(resolve_err) => {
                if let Err(persist_err) = self.persist_pending_commit().await {
                  warn!("subscription pending commit persist failed: {persist_err}");
                }
                return Err(ReplError::Backend(resolve_err.to_string()));
              }
            }
          }
          // A failed commit may already have staged pessimistic row locks;
          // roll back explicitly so a retry can acquire them again.
          let _ = txn.rollback().await;
          drop(txn);
          self.hnsw_pending.borrow_mut().clear();
          self.restore_sync_state();
          self.clear_copy_pending();
          return Err(ReplError::Backend(err.to_string()));
        }
      };
      if let Some(cfg) = &self.trigger_cfg {
        cfg
          .engine
          .record_txn_usage(&outcome.usage, &cfg.auth, outcome.commit_ts);
        let usage = HnswUsageCtx {
          org_id: cfg.auth.org_id,
          db_id: cfg.auth.db_id,
          owner: cfg.auth.user_id.map(UserId::get),
          commit_ts: outcome.commit_ts,
        };
        let flush_res = flush_hnsw(
          cfg.engine.as_ref(),
          &self.hnsw_pending,
          usage,
          Some(start_ts),
          TimeoutBudget::empty(),
        )
        .await;
        self.hnsw_pending.borrow_mut().clear();
        flush_res.map_err(|err| ReplError::Hook(err.message.to_string()))?;
      } else {
        self.hnsw_pending.borrow_mut().clear();
      }
    }
    Ok(())
  }

  async fn abort(&mut self) -> ReplResult<()> {
    self.trigger = None;
    self.hnsw_pending.borrow_mut().clear();
    if self.pending_commit.is_some() {
      // Never roll back an undetermined transaction: its primary may already
      // have committed and rolling back secondaries would tear it apart.
      self.restore_sync_state();
      self.clear_copy_pending();
      return Ok(());
    }
    let rollback_res = if let Some(txn_rc) = self.active_txn.take() {
      txn_rc
        .lock()
        .await
        .rollback()
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))
    } else {
      Ok(())
    };
    self.restore_sync_state();
    self.clear_copy_pending();
    rollback_res
  }

  async fn commit_prepared(&mut self, _xid: u32, _gid: &str, end_lsn: u64) -> ReplResult<()> {
    if self.active_txn.is_some() {
      self.commit(end_lsn).await
    } else {
      self.persist_applied_lsn(end_lsn).await
    }
  }

  async fn rollback_prepared(&mut self, _xid: u32, _gid: &str, end_lsn: u64) -> ReplResult<()> {
    self.abort().await?;
    self.persist_applied_lsn(end_lsn).await
  }

  async fn relation(&mut self, relation: &InboundRelation) -> ReplResult<()> {
    self.rel_table.insert(relation.rel_id, relation.clone());
    Ok(())
  }

  async fn insert(&mut self, relation: &InboundRelation, row: &InboundRow) -> ReplResult<()> {
    if self.copy_row_committed(relation).await? {
      return Ok(());
    }
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.insert_inner(relation, row, &mut runner).await;
    self.trigger = runner;
    if res.is_ok() {
      self.note_copy_row(relation);
    }
    res
  }

  async fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.update_inner(relation, old, row, &mut runner).await;
    self.trigger = runner;
    res
  }

  async fn delete(&mut self, relation: &InboundRelation, key: &InboundRow) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.delete_inner(relation, key, &mut runner).await;
    self.trigger = runner;
    res
  }

  async fn truncate(&mut self, rel_id_li: &[u32], option: u8) -> ReplResult<()> {
    if option & !(TRUNCATE_CASCADE | TRUNCATE_RESTART_IDENTITY) != 0 {
      return Err(ReplError::Protocol(format!(
        "unknown TRUNCATE option bits {option:#04x}"
      )));
    }
    if option & TRUNCATE_CASCADE != 0 {
      return Err(ReplError::Unsupported(
        "replicated TRUNCATE ... CASCADE",
      ));
    }
    if option & TRUNCATE_RESTART_IDENTITY != 0 {
      return Err(ReplError::Unsupported(
        "replicated TRUNCATE ... RESTART IDENTITY",
      ));
    }
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = self.ensure_txn_rc().await?;
    }
    let mut runner = self.trigger.take();
    let res = self.truncate_inner(rel_id_li, &mut runner).await;
    self.trigger = runner;
    res
  }

  async fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    let (meta, store) = self.target_table(relation)?;
    let has_pk = pk_col_li(&meta).is_some();
    if self
      .tier2
      .is_partitioned(self.org_id, self.db_id, meta.table_id)
    {
      let leaf_li = self.leaf_table_li(meta.table_id)?;
      let txn_rc = self.ensure_txn_rc().await?;
      let mut txn = txn_rc.lock().await;
      if !has_pk {
        for (leaf_meta, leaf_store) in &leaf_li {
          if let Some((_, pairs)) = self
            .find_identity_row(relation, key, leaf_meta, leaf_store, &mut txn)
            .await?
          {
            return Ok(Some(Self::encode_inbound_row(
              relation, leaf_meta, &pairs,
            )?));
          }
        }
        return Ok(None);
      }
      let handle_li: Vec<Handle> = leaf_li
        .iter()
        .map(|(leaf_meta, _)| self.extract_handle_from_row(relation, key, leaf_meta))
        .collect::<ReplResult<_>>()?;
      for ((leaf_meta, leaf_store), leaf_handle) in leaf_li.iter().zip(handle_li) {
        let proj = leaf_store.full_projection();
        if let Some(stored) = leaf_store
          .get(&mut *txn, &leaf_handle, &proj)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          return Ok(Some(Self::encode_inbound_row(
            relation, leaf_meta, &stored,
          )?));
        }
      }
      return Ok(None);
    }
    if !has_pk {
      let txn_rc = self.ensure_txn_rc().await?;
      let mut txn = txn_rc.lock().await;
      let Some((_, pairs)) = self
        .find_identity_row(relation, key, &meta, &store, &mut txn)
        .await?
      else {
        return Ok(None);
      };
      return Ok(Some(Self::encode_inbound_row(relation, &meta, &pairs)?));
    }
    let handle = self.extract_handle_from_row(relation, key, &meta)?;
    let proj = store.full_projection();
    let txn_rc = self.ensure_txn_rc().await?;
    let mut txn = txn_rc.lock().await;
    let Some(stored) = store
      .get(&mut *txn, &handle, &proj)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?
    else {
      return Ok(None);
    };
    Ok(Some(Self::encode_inbound_row(relation, &meta, &stored)?))
  }

  async fn set_session_replication_role(&mut self, replica: bool) -> ReplResult<()> {
    let role = if replica {
      ReplRole::Replica
    } else {
      ReplRole::Origin
    };
    self.repl_role = role;
    if let Some(runner) = self.trigger.as_mut() {
      runner.set_role(role);
    }
    Ok(())
  }
}
