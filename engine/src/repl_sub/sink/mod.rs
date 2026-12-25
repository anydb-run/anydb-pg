//! Inbound apply sink backed by one core KV store.

use anydb_autoid::{KvAutoIdStore, SysIdAllocator};
use anydb_base::{RawUsageDelta, TableId};
use anydb_catalog::TxIdAllocator;
use anydb_spi_kv::KvStore;
use anydb_trigger::RowImage;
use hio_sync::Mutex;

use super::*;
use crate::sql::{
  dml_host::{HnswBuffer, ReplTriggerRunner},
  pinned,
};

mod apply;
mod lock;
mod pending;
mod resolve;
mod row;
mod sync;
mod txn;

use pending::{CopyCommitTarget, PendingCommit, pending_commit_key};
use sync::{
  CopyCtx, SubSyncCtx, copy_cursor_key, decode_copy_cursor, decode_pending_ack, pending_ack_key,
};
use txn::TriggerCfg;

/// Callback folding one committed inbound transaction's raw deltas into the
/// local usage map without touching storage.
pub(crate) type InboundUsageMeter = Rc<dyn Fn(OrgId, DatabaseId, u64, RawUsageDelta)>;

/// Storage binding of one inbound replication sink.
pub struct InboundSinkStorage<B: KvStore + Clone + 'static> {
  /// Storage backend of the target database.
  pub backend: B,
}

/// Applies replicated changes from a remote publisher straight into local
/// [`TableStore`] with `txn_source = REPL_INBOUND_SOURCE` for loop avoidance.
pub struct EmbedInboundSink<B: KvStore + Clone + 'static> {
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
  row_id_alloc: Option<Rc<SysIdAllocator<KvAutoIdStore<B>>>>,
  /// Per-database durable write transaction-id allocator.
  txid_alloc: Rc<TxIdAllocator<B>>,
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
  /// Cached source-to-target column ordinal mappings keyed by `(relation OID, target table id)`.
  col_map_cache: HashMap<(u32, TableId), Rc<row::RelationColMap>>,
  /// Updatability proofs keyed by `(relation OID, target table id)`.
  identity_proof_map: HashMap<(u32, TableId), Rc<row::IdentityProof>>,
  /// Lightweight raw usage callback invoked once per committed inbound txn.
  usage_meter: Option<InboundUsageMeter>,
}

impl<B: KvStore + Clone + 'static> Drop for EmbedInboundSink<B> {
  fn drop(&mut self) {
    if let Some(cfg) = &self.trigger_cfg {
      cfg.engine.tier2.drop_session(cfg.session_id);
    }
  }
}

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  /// Creates an inbound sink targeting one `(org_id, db_id)` database.
  #[must_use]
  pub fn new(
    storage: InboundSinkStorage<B>,
    dir: Rc<RefCell<OrgCatalog>>,
    org_id: OrgId,
    db_id: DatabaseId,
    auto_id: Rc<AutoIdCache<B>>,
  ) -> Self {
    let txid_alloc = Rc::new(TxIdAllocator::new(
      storage.backend.clone(),
      org_id.get(),
      db_id.get(),
    ));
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
      txid_alloc,
      hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
      repl_role: ReplRole::Origin,
      trigger_cfg: None,
      trigger: None,
      sub_sync: None,
      copy_ctx: None,
      pending_commit: None,
      pending_checked: false,
      col_map_cache: HashMap::default(),
      identity_proof_map: HashMap::default(),
      usage_meter: None,
    }
  }

  /// Installs the cluster-global row handle allocator for primary-key-less targets.
  #[must_use]
  pub fn with_row_id_allocator(mut self, alloc: Rc<SysIdAllocator<KvAutoIdStore<B>>>) -> Self {
    self.row_id_alloc = Some(alloc);
    self
  }

  /// Installs the raw usage callback for committed inbound transactions.
  #[must_use]
  pub(crate) fn with_usage_meter(mut self, meter: InboundUsageMeter) -> Self {
    self.usage_meter = Some(meter);
    self
  }

  /// Enables `ENABLE REPLICA`/`ENABLE ALWAYS`/`ENABLE ORIGIN` row triggers through
  /// the shared engine trigger pipeline.
  #[must_use]
  pub fn with_trigger_host(mut self, engine: Rc<EngineCtx<B>>, auth: SessionIdentity) -> Self {
    let session_id = engine.tier2.new_session();
    self.txid_alloc = engine.txid_allocator(self.org_id, self.db_id);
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

  /// Whether an uncommitted or unconfirmed inbound transaction handle is held.
  #[must_use]
  pub const fn has_active_txn(&self) -> bool {
    self.active_txn.is_some()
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
}

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  #[inline(never)]
  async fn read_row_inner(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    let (meta, store) = self.target_table(relation)?;
    let proof = self.identity_proof(relation, &meta)?;
    if self
      .tier2
      .is_partitioned(self.org_id, self.db_id, meta.table_id)
    {
      let leaf_li = self.leaf_table_li(meta.table_id)?;
      let mut leaf_proof_li = Vec::with_capacity(leaf_li.len());
      for (leaf_meta, _) in &leaf_li {
        leaf_proof_li.push(self.identity_proof(relation, leaf_meta)?);
      }
      let txn_rc = pinned(|| self.ensure_txn_rc()).await?;
      let mut txn = txn_rc.lock().await;
      for ((leaf_meta, leaf_store), leaf_proof) in leaf_li.iter().zip(&leaf_proof_li) {
        if !leaf_proof.has_pk() {
          if let Some((_, pair_li)) =
            pinned(|| self.find_identity_row(relation, key, leaf_meta, leaf_store, &mut txn))
              .await?
          {
            drop(txn);
            return Ok(Some(
              self.encode_inbound_row(relation, leaf_meta, &pair_li)?,
            ));
          }
          continue;
        }
        let leaf_handle = self.identity_handle(relation, key, leaf_meta, leaf_proof)?;
        let proj = leaf_store.full_projection();
        if let Some(stored) = pinned(|| leaf_store.get(&mut *txn, &leaf_handle, &proj))
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          drop(txn);
          return Ok(Some(self.encode_inbound_row(relation, leaf_meta, &stored)?));
        }
      }
      return Ok(None);
    }
    if !proof.has_pk() {
      let txn_rc = pinned(|| self.ensure_txn_rc()).await?;
      let mut txn = txn_rc.lock().await;
      let Some((_, pair_li)) =
        pinned(|| self.find_identity_row(relation, key, &meta, &store, &mut txn)).await?
      else {
        return Ok(None);
      };
      drop(txn);
      return Ok(Some(self.encode_inbound_row(relation, &meta, &pair_li)?));
    }
    let handle = self.identity_handle(relation, key, &meta, &proof)?;
    let proj = store.full_projection();
    let txn_rc = pinned(|| self.ensure_txn_rc()).await?;
    let mut txn = txn_rc.lock().await;
    let Some(stored) = pinned(|| store.get(&mut *txn, &handle, &proj))
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?
    else {
      return Ok(None);
    };
    drop(txn);
    Ok(Some(self.encode_inbound_row(relation, &meta, &stored)?))
  }
}

impl<B: KvStore + Clone + 'static> InboundSink for EmbedInboundSink<B> {
  #[inline(never)]
  async fn begin(&mut self, txn_source: u64) -> ReplResult<()> {
    pinned(|| self.begin_inbound(txn_source)).await
  }

  #[inline(never)]
  async fn commit(&mut self, end_lsn: u64) -> ReplResult<()> {
    pinned(|| self.commit_inbound(end_lsn)).await
  }

  #[inline(never)]
  async fn abort(&mut self) -> ReplResult<()> {
    pinned(|| self.abort_inbound()).await
  }

  async fn relation(&mut self, relation: &InboundRelation) -> ReplResult<()> {
    self.rel_table.insert(relation.rel_id, relation.clone());
    self
      .col_map_cache
      .retain(|(rel_id, _), _| *rel_id != relation.rel_id);
    self
      .identity_proof_map
      .retain(|(rel_id, _), _| *rel_id != relation.rel_id);
    Ok(())
  }

  #[inline(never)]
  async fn insert(&mut self, relation: &InboundRelation, row: &InboundRow) -> ReplResult<()> {
    if self.consume_copy_skip(relation) {
      return Ok(());
    }
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = pinned(|| self.ensure_txn_rc()).await?;
    }
    let mut runner = self.trigger.take();
    let res = pinned(|| self.insert_inner(relation, row, &mut runner)).await;
    self.trigger = runner;
    if res.is_ok() {
      self.note_copy_row(relation);
    }
    res
  }

  #[inline(never)]
  async fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = pinned(|| self.ensure_txn_rc()).await?;
    }
    let mut runner = self.trigger.take();
    let res = pinned(|| self.update_inner(relation, old, row, &mut runner)).await;
    self.trigger = runner;
    res
  }

  #[inline(never)]
  async fn delete(&mut self, relation: &InboundRelation, key: &InboundRow) -> ReplResult<()> {
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = pinned(|| self.ensure_txn_rc()).await?;
    }
    let mut runner = self.trigger.take();
    let res = pinned(|| self.delete_inner(relation, key, &mut runner)).await;
    self.trigger = runner;
    res
  }

  #[inline(never)]
  async fn truncate(&mut self, rel_id_li: &[u32], option: u8) -> ReplResult<()> {
    if option & !(TRUNCATE_CASCADE | TRUNCATE_RESTART_IDENTITY) != 0 {
      return Err(ReplError::Protocol(format!(
        "unknown TRUNCATE option bits {option:#04x}"
      )));
    }
    if option & TRUNCATE_CASCADE != 0 {
      return Err(ReplError::Unsupported("replicated TRUNCATE ... CASCADE"));
    }
    if option & TRUNCATE_RESTART_IDENTITY != 0 {
      return Err(ReplError::Unsupported(
        "replicated TRUNCATE ... RESTART IDENTITY",
      ));
    }
    if self.trigger_cfg.is_some() && self.active_txn.is_none() {
      let _ = pinned(|| self.ensure_txn_rc()).await?;
    }
    let mut runner = self.trigger.take();
    let res = pinned(|| self.truncate_inner(rel_id_li, &mut runner)).await;
    self.trigger = runner;
    res
  }

  #[inline(never)]
  async fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    pinned(|| self.read_row_inner(relation, key)).await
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
