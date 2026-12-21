//! `anydb_ddl::MatViewHost` implementation backed by `EngineCtx` and TiKV.

use std::{
  cell::Cell,
  time::{Duration, Instant},
};

use anydb_base::{
  DatabaseId, EngineKind, IndexId, KeyspaceSlot, LeaseOwnerId, LockStrength, LockWait, OrgId,
  SchemaId, TimeoutBudget, Tso, UserId, strinc,
};
use anydb_catalog::{
  Error, MetaKind, TableKey, TableMeta, commit_mutation_li_at, gc_task_open_key, meta_object_key,
};
use anydb_cdc::SafePointRegistration;
use anydb_ddl::{
  DiffOutcome, DiffReq, Error as DdlError, GcQueue, GcTask, MatViewHost, Result as DdlResult,
  SnapshotPage, SnapshotPageReq, SnapshotRow, SwapPhysReq, physical_range_li,
};
use anydb_engine_spi::{DestroyHost, SessionIdentity};
use anydb_index::{Handle, IndexEntry, IndexSpec, index_prefix};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_runtime::Error as EmbedError;
use anydb_store::{TableStore, decode_canonical_row, encode_canonical_row};
use hipstr::LocalHipStr;

use super::context::KeyPair;
use super::compile_index_spec;
use crate::{
  catalog_store,
  engine::{EngineCtx, MATVIEW_REFRESH_RENEW_MS, ViewEntry},
  sql::exec_bridge::handle_col,
};

/// GC safe-point TTL pinning history while a concurrent refresh scans.
const MATVIEW_GC_BARRIER_TTL_S: i64 = 600;
/// Age at which a long-running concurrent refresh renews its GC barrier.
const MATVIEW_GC_BARRIER_RENEW_SEC: u64 = 300;
/// PD GC barrier protecting the snapshot timestamps of one refresh.
struct RefreshGcBarrier {
  reg: SafePointRegistration,
  ts: Tso,
  last: Cell<Instant>,
}
impl RefreshGcBarrier {
  async fn arm<B: KvClient>(engine: &EngineCtx<B>, ts: u64, view: u32) -> DdlResult<Self> {
    let reg = SafePointRegistration::new(
      engine.kv_backend().keyspace(), KeyspaceSlot::Engine(EngineKind::Pg),
      u64::from(view), ts,
    );
    let pd = engine.index_pd();
    reg
      .arm(&pd, Tso::new(ts), MATVIEW_GC_BARRIER_TTL_S)
      .await
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    Ok(Self {
      reg,
      ts: Tso::new(ts),
      last: Cell::new(Instant::now()),
    })
  }

  async fn renew_if_due<B: KvClient>(&self, engine: &EngineCtx<B>) -> DdlResult<()> {
    if self.last.get().elapsed() < Duration::from_secs(MATVIEW_GC_BARRIER_RENEW_SEC) {
      return Ok(());
    }
    let pd = engine.index_pd();
    self
      .reg
      .arm(&pd, self.ts, MATVIEW_GC_BARRIER_TTL_S)
      .await
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    self.last.set(Instant::now());
    Ok(())
  }
  async fn release<B: KvClient>(self, engine: &EngineCtx<B>) -> DdlResult<()> {
    let pd = engine.index_pd();
    self
      .reg
      .release(&pd)
      .await
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    Ok(())
  }
}

/// Maps an embedded engine error into a DDL host error, preserving CAS races.
fn embed_to_ddl(err: EmbedError, view_id: u64, expected_epoch: u64) -> DdlError {
  match err {
    EmbedError::Kv(kv) => DdlError::Kv(*kv),
    EmbedError::Catalog(cat) => {
      if matches!(
        cat.as_ref(),
        Error::InvalidTable { .. } | Error::SchemaFence { .. }
      ) {
        DdlError::RefreshEpochChanged {
          view_id,
          expected: expected_epoch,
        }
      } else {
        DdlError::Catalog(cat)
      }
    }
    EmbedError::Store(st) => DdlError::Store(st),
    EmbedError::AutoId(id) => DdlError::AutoId(*id),
    // A nested DDL failure already carries a precise diagnostic and SQLSTATE.
    EmbedError::Ddl(ddl) => *ddl,
    // Everything else has no typed counterpart but still carries a meaningful
    // message; keep it instead of collapsing to a fixed generic string.
    other => DdlError::HostMsg(other.to_string()),
  }
}

/// Embedded materialized-view refresh host bound to one view and engine core.
pub(super) struct EmbedMatViewHost<'a, B: KvClient> {
  engine: &'a EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  view_id: u32,
  view_name: String,
  backing_meta: TableMeta,
  unique_index_id: Option<IndexId>,
  fence: Option<catalog_store::ViewRefreshFence>,
  barrier: Option<RefreshGcBarrier>,
  last_renew: Cell<Instant>,
  auth: SessionIdentity,
}

impl<'a, B: KvClient> EmbedMatViewHost<'a, B> {
  pub(super) fn new(
    engine: &'a EngineCtx<B>,
    entry: &ViewEntry,
    backing_meta: TableMeta,
    unique_index_id: Option<IndexId>,
    fence: Option<catalog_store::ViewRefreshFence>,
    auth: &SessionIdentity,
  ) -> Self {
    Self {
      engine,
      org_id: backing_meta.org_id,
      db_id: backing_meta.db_id,
      schema_id: entry.meta.schema_id,
      view_id: entry.meta.view_id,
      view_name: entry.meta.name.to_string(),
      backing_meta,
      unique_index_id,
      fence,
      barrier: None,
      last_renew: Cell::new(Instant::now()),
      auth: auth.clone(),
    }
  }

  /// Backing descriptor after the most recent swap (including its new
  /// physical table id and version).
  pub(super) fn backing_meta(&self) -> &TableMeta {
    &self.backing_meta
  }

  fn refresh_fence(
    &self,
    expected_epoch: u64,
    owner_id: LeaseOwnerId,
    fence_token: u64,
  ) -> catalog_store::ViewRefreshFence {
    catalog_store::ViewRefreshFence {
      org_id: self.org_id,
      db_id: self.db_id,
      schema_id: self.schema_id,
      view_id: self.view_id,
      expected_epoch,
      owner_id,
      fence_token,
    }
  }

  fn current_fence(&self) -> DdlResult<catalog_store::ViewRefreshFence> {
    self.fence.ok_or(DdlError::RefreshEpochChanged {
      view_id: u64::from(self.view_id),
      expected: 0,
    })
  }

  /// Renews the refresh lease once a third of its TTL elapses.
  async fn renew_if_due(&self, budget: TimeoutBudget) -> DdlResult<()> {
    let Some(fence) = self.fence else {
      return Ok(());
    };
    if self.last_renew.get().elapsed() < Duration::from_millis(MATVIEW_REFRESH_RENEW_MS) {
      return Ok(());
    }
    if fence
      .renew(&self.engine.catalog.kv, budget)
      .await
      .map_err(|err| embed_to_ddl(err, u64::from(self.view_id), fence.expected_epoch))?
      .is_none()
    {
      return Err(DdlError::RefreshEpochChanged {
        view_id: u64::from(self.view_id),
        expected: fence.expected_epoch,
      });
    }
    self.last_renew.set(Instant::now());
    Ok(())
  }
  async fn renew_barrier_if_due(&self) -> DdlResult<()> {
    if let Some(barrier) = &self.barrier {
      barrier.renew_if_due(self.engine).await?;
    }
    Ok(())
  }

  async fn release_barrier(&mut self) {
    let Some(barrier) = self.barrier.take() else { return };
    if let Err(err) = barrier.release(self.engine).await {
      log::warn!("matview refresh GC barrier stayed registered until TTL: {err}");
    }
  }

  fn unique_spec_for(&self, meta: &TableMeta, index_id: i64) -> DdlResult<IndexSpec> {
    let target_id =
      u64::try_from(index_id).map_err(|_| DdlError::InvalidMatView("negative index id"))?;
    let idx_meta = meta
      .index(IndexId::new(target_id))
      .ok_or(DdlError::Host("concurrent unique index disappeared"))?;
    compile_index_spec(meta, idx_meta).map_err(|err| DdlError::HostMsg(err.message.to_string()))
  }

  fn active_unique_index_id(&self) -> DdlResult<IndexId> {
    self
      .unique_index_id
      .ok_or(DdlError::Host("missing unique index for concurrent diff"))
  }

  async fn enqueue_and_finalise_ranges(
    &self,
    phys_table_id: i64,
    range_li: Vec<KeyPair>,
    budget: TimeoutBudget,
  ) -> DdlResult<u64> {
    if range_li.is_empty() {
      return Ok(0);
    }
    let backend = self.engine.kv_backend();
    let task_id = self.engine.store.tso.tso().await?;
    let start_ts = self.engine.store.tso.tso().await?;
    let mut task = GcTask::new(
      task_id,
      self.org_id.get(),
      start_ts,
      phys_table_id,
      None,
      range_li,
    );
    task.stamp_keyspace(backend.keyspace(), KeyspaceSlot::Engine(EngineKind::Pg));
    let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
    let mutation_li =
      vec![MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist)];
    let commit_ts = commit_mutation_li_at(
      &backend,
      start_ts,
      mutation_li,
      &gc_key,
      budget,
      "internal_ddl",
    )
    .await?;
    task.drop_ts = commit_ts;
    if let Err(err) = GcQueue::new().finalise(&backend, &task, budget).await {
      log::warn!(
        "GC task {} stayed open after matview cleanup committed: {err}",
        task.task_id
      );
    }
    Ok(commit_ts)
  }
}

impl<B: KvClient> DestroyHost for EmbedMatViewHost<'_, B> {
  type Error = DdlError;

  async fn enqueue_destroy(&mut self, phys_table_id: i64, budget: TimeoutBudget) -> DdlResult<()> {
    let range_li = physical_range_li(phys_table_id);
    let commit_ts = self
      .enqueue_and_finalise_ranges(phys_table_id, range_li, budget)
      .await?;
    let mut meta = self.backing_meta.clone();
    meta.phys_table_id = phys_table_id;
    meta.scope_id = None;
    self
      .engine
      .delete_table_storage_usage(&meta, &self.auth, commit_ts, budget)
      .await
      .map_err(|err| DdlError::HostMsg(err.to_string()))
  }
}

impl<B: KvClient> MatViewHost for EmbedMatViewHost<'_, B> {
  async fn swap_phys_table(&mut self, req: SwapPhysReq, budget: TimeoutBudget) -> DdlResult<()> {
    self.renew_if_due(budget).await?;
    let entry = self
      .engine
      .catalog
      .dir
      .borrow()
      .view_in(self.org_id, self.db_id, self.schema_id, &self.view_name)
      .cloned()
      .ok_or(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: 0,
      })?;
    if self.backing_meta.phys_table_id != req.old_phys_table_id {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: entry.refresh_epoch,
      });
    }
    let mut next_meta = self.backing_meta.clone();
    let old_meta = self.backing_meta.clone();
    next_meta.phys_table_id = req.new_phys_table_id;
    next_meta.scope_id = None;
    next_meta.table_version = next_meta.table_version.saturating_add(1);

    let mut range_li = Vec::new();
    for phys_id in &req.destroy_phys_li {
      range_li.extend(physical_range_li(*phys_id));
    }
    let mut task_li = Vec::new();
    if !range_li.is_empty() {
      let task_id = self.engine.store.tso.tso().await?;
      task_li.push(GcTask::new(
        task_id,
        self.org_id.get(),
        0,
        req.old_phys_table_id,
        None,
        range_li,
      ));
    }
    // The descriptor and the view row must move together: a crash between two
    // transactions could publish a view pointing at a table whose metadata was
    // never committed, or vice versa.
    let embed = self
      .engine
      .catalog
      .dir
      .borrow()
      .table_by_id(self.org_id, self.db_id, next_meta.table_id)
      .cloned()
      .ok_or(DdlError::HostMsg(String::from(
        "materialized-view backing table disappeared before swap",
      )))?;
    let part_entry =
      self
        .engine
        .tier2
        .part_snapshot_for_table(self.org_id, self.db_id, next_meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      embed.temp_owner,
      part_entry.as_ref(),
    );
    let catalog_epoch = self.engine.db_epoch(self.org_id, self.db_id);
    let fence = self.current_fence()?;
    let Some(outcome) = catalog_store::swap_matview_atomic(
      &self.engine.catalog.kv,
      catalog_store::SwapMatViewReq {
        fence,
        next_meta: &next_meta,
        expected_table_version: self.backing_meta.table_version,
        catalog_epoch,
        ext_li: &ext_li,
        task_li,
      },
      budget,
    )
    .await
    .map_err(|err| embed_to_ddl(err, req.view_id, fence.expected_epoch))?
    else {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: fence.expected_epoch,
      });
    };
    self
      .engine
      .delete_table_storage_usage(&old_meta, &self.auth, outcome.commit_ts, budget)
      .await
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    // The swap may have adopted an epoch a peer advanced, so this core raises
    // its local floor before its next descriptor rewrite.
    self
      .engine
      .advance_db_epoch(self.org_id, self.db_id, outcome.catalog_epoch);
    {
      let backend = self.engine.kv_backend();
      let queue = GcQueue::new();
      for task in &outcome.task_li {
        if let Err(err) = queue.finalise(&backend, task, budget).await {
          log::warn!(
            "GC task {} stayed open after matview swap: {err}",
            task.task_id
          );
        }
      }
    }
    self.engine.catalog.kv.cache().remove(TableKey::new(
      self.org_id,
      self.db_id,
      next_meta.schema_id,
      next_meta.table_id,
    ));
    self
      .engine
      .catalog
      .table_store
      .borrow_mut()
      .remove(&next_meta.table_id);

    {
      let mut dir = self.engine.catalog.dir.borrow_mut();
      if let Some(slot) = dir.table_mut_in(
        self.org_id,
        self.db_id,
        next_meta.schema_id,
        next_meta.name.as_str(),
      ) {
        slot.meta = next_meta.clone();
      }
      dir.insert_view(self.org_id, self.db_id, outcome.view);
    }
    self.backing_meta = next_meta;
    Ok(())
  }

  async fn read_ts(&self, _budget: TimeoutBudget) -> DdlResult<u64> {
    self.engine.store.tso.tso().await.map_err(DdlError::Kv)
  }

  async fn scan_page(
    &self,
    req: SnapshotPageReq,
    budget: TimeoutBudget,
  ) -> DdlResult<SnapshotPage> {
    self.renew_if_due(budget).await?;
    self.renew_barrier_if_due().await?;
    let backend = self.engine.kv_backend();
    let mut snap_meta = self.backing_meta.clone();
    snap_meta.phys_table_id = req.phys_table_id;
    snap_meta.scope_id = None;

    let spec = self.unique_spec_for(&snap_meta, req.index.index_id)?;
    let store = TableStore::new(snap_meta.clone(), handle_col(&snap_meta))?;
    let idx_prefix = index_prefix(req.phys_table_id, spec.index_id(), None)?;
    let idx_end = strinc(&idx_prefix).unwrap_or_default();
    let mut begin = Vec::with_capacity(idx_prefix.len() + req.cursor.len());
    begin.extend_from_slice(&idx_prefix);
    begin.extend_from_slice(&req.cursor);

    let pair_li = backend
      .scan(ScanReq {
        begin,
        end: idx_end,
        limit: req.limit,
        ts: req.read_ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::borrowed("internal_ddl"),
        budget,
        now: Instant::now(),
      })
      .await?;
    let exhausted = pair_li.len() < req.limit as usize;
    if pair_li.is_empty() {
      return Ok(SnapshotPage {
        row_li: Vec::new(),
        exhausted: true,
      });
    }

    let mut suffix_li = Vec::with_capacity(pair_li.len());
    let mut row_key_li = Vec::with_capacity(pair_li.len());
    for (raw_idx_key, raw_idx_val) in pair_li {
      let suffix = raw_idx_key
        .strip_prefix(idx_prefix.as_slice())
        .ok_or(DdlError::Host("matview snapshot key escaped index prefix"))?
        .to_vec();
      let decoded = spec.decode(&IndexEntry {
        key: raw_idx_key,
        value: raw_idx_val,
      })?;
      row_key_li.push(store.row_key(&decoded.handle));
      suffix_li.push(suffix);
    }

    let keyspace_id = backend.keyspace().id();
    let raw_row_li = backend
      .get(GetReq {
        key_li: row_key_li.clone(),
        ts: req.read_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::borrowed("internal_ddl")),
      })
      .await?;
    let full_proj = store.full_projection();
    let mut row_li = Vec::with_capacity(suffix_li.len());
    for ((key, row_key), raw_opt) in suffix_li.into_iter().zip(&row_key_li).zip(raw_row_li) {
      let raw = raw_opt.ok_or(DdlError::Host(
        "matview base row missing during snapshot scan",
      ))?;
      let val_li = store.decode(
        &raw,
        &full_proj,
        anydb_store::RowKeyAad::new(keyspace_id, row_key),
      )?;
      // Canonical tail-less encoding omits the trailer and `xmin`, so identical
      // payloads across the live table and fresh staging table compare byte-equal.
      let value = encode_canonical_row(&val_li)?;
      row_li.push(SnapshotRow { key, value });
    }
    Ok(SnapshotPage { row_li, exhausted })
  }

  async fn apply_diff(&mut self, req: DiffReq, budget: TimeoutBudget) -> DdlResult<DiffOutcome> {
    self.renew_if_due(budget).await?;
    self.renew_barrier_if_due().await?;
    if self.backing_meta.phys_table_id != req.expected_phys_table_id {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: req.expected_refresh_epoch,
      });
    }
    let fence = self.current_fence()?;
    if fence.expected_epoch != req.expected_refresh_epoch {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: req.expected_refresh_epoch,
      });
    }
    let valid = catalog_store::verify_view_refresh_fence(&self.engine.catalog.kv, fence, budget)
      .await
      .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?;
    if !valid {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: req.expected_refresh_epoch,
      });
    }

    let index_id = self.active_unique_index_id()?;
    let index_id_i64 =
      i64::try_from(index_id.get()).map_err(|_| DdlError::InvalidMatView("index id overflow"))?;
    let spec = self.unique_spec_for(&self.backing_meta, index_id_i64)?;
    let store = TableStore::new(self.backing_meta.clone(), handle_col(&self.backing_meta))?;
    let full_proj = store.full_projection();
    let idx_prefix = index_prefix(self.backing_meta.phys_table_id, spec.index_id(), None)?;

    let mut deleted = 0_u64;
    let mut updated = 0_u64;
    let mut inserted = 0_u64;

    if !req.delete_key_li.is_empty() || !req.update_li.is_empty() || !req.insert_li.is_empty() {
      let mut txn = self
        .engine
        .begin_aux_txn_for_db(
          self.org_id,
          self.db_id,
          budget,
          self.auth.user_id.map(UserId::get),
        )
        .await
        .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?;
      // Lock the view row in this write transaction and re-verify the fence
      // under the lock so a stale chunk cannot overwrite a new owner.
      let view_key = meta_object_key(
        MetaKind::View.table_id(), self.org_id.get(), self.db_id.get(),
        self.schema_id.get(), u64::from(self.view_id),
      );
      let locked = txn
        .get_for_update_row(&view_key, LockStrength::Update, LockWait::Block)
        .await?;
      let valid = if locked.is_some() {
        match catalog_store::verify_view_refresh_fence(&self.engine.catalog.kv, fence, budget)
          .await
        {
          Ok(valid) => valid,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(embed_to_ddl(err, req.view_id, req.expected_refresh_epoch));
          }
        }
      } else {
        false
      };
      if !valid {
        let _ = txn.rollback().await;
        return Err(DdlError::RefreshEpochChanged {
          view_id: req.view_id,
          expected: req.expected_refresh_epoch,
        });
      }
      for key_suffix in &req.delete_key_li {
        let mut full_key = Vec::with_capacity(idx_prefix.len() + key_suffix.len());
        full_key.extend_from_slice(&idx_prefix);
        full_key.extend_from_slice(key_suffix);
        if let Some(idx_val) = txn.get(&full_key).await? {
          let decoded = spec.decode(&IndexEntry {
            key: full_key,
            value: idx_val,
          })?;
          if store.delete(&mut txn, &decoded.handle).await? {
            deleted = deleted.saturating_add(1);
          }
        }
      }
      for row in &req.update_li {
        let mut full_key = Vec::with_capacity(idx_prefix.len() + row.key.len());
        full_key.extend_from_slice(&idx_prefix);
        full_key.extend_from_slice(&row.key);
        let idx_val = txn
          .get(&full_key)
          .await?
          .ok_or(DdlError::RefreshEpochChanged {
            view_id: req.view_id,
            expected: req.expected_refresh_epoch,
          })?;
        let decoded = spec.decode(&IndexEntry {
          key: full_key,
          value: idx_val,
        })?;
        let val_li = decode_canonical_row(&row.value, &full_proj, store.meta())?;
        if store.update(&mut txn, &decoded.handle, &val_li).await? {
          updated = updated.saturating_add(1);
        }
      }
      for row in &req.insert_li {
        let row_id = self
          .engine
          .alloc_row_id(self.org_id, self.db_id, budget)
          .await
          .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?;
        let handle = Handle::Int(row_id);
        let val_li = decode_canonical_row(&row.value, &full_proj, store.meta())?;
        store.insert(&mut txn, &handle, &val_li)?;
        inserted = inserted.saturating_add(1);
      }
      let outcome = txn.commit().await?;
      self
        .engine
        .record_txn_usage(&outcome.usage, &self.auth, outcome.commit_ts);
    }

    let mut refresh_epoch = req.expected_refresh_epoch;
    if req.final_chunk {
      let mut destroy_ranges = Vec::new();
      for phys_id in &req.destroy_phys_li {
        destroy_ranges.extend(physical_range_li(*phys_id));
      }
      let mut task_li = Vec::new();
      if !destroy_ranges.is_empty() {
        let task_id = self.engine.store.tso.tso().await?;
        let task_phys = req
          .destroy_phys_li
          .first()
          .copied()
          .unwrap_or(req.expected_phys_table_id);
        task_li.push(GcTask::new(
          task_id,
          self.org_id.get(),
          0,
          task_phys,
          None,
          destroy_ranges,
        ));
      }
      let Some((next_entry, committed_tasks, commit_ts)) =
        catalog_store::finish_view_refresh(&self.engine.catalog.kv, fence, task_li, budget)
          .await
          .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?
      else {
        return Err(DdlError::RefreshEpochChanged {
          view_id: req.view_id,
          expected: req.expected_refresh_epoch,
        });
      };
      {
        let backend = self.engine.kv_backend();
        let queue = GcQueue::new();
        for task in &committed_tasks {
          if let Err(err) = queue.finalise(&backend, task, budget).await {
            log::warn!(
              "GC task {} stayed open after concurrent matview refresh: {err}",
              task.task_id
            );
          }
        }
      }
      for &phys_id in &req.destroy_phys_li {
        let mut destroyed_meta = self.backing_meta.clone();
        destroyed_meta.phys_table_id = phys_id;
        destroyed_meta.scope_id = None;
        self
          .engine
          .delete_table_storage_usage(&destroyed_meta, &self.auth, commit_ts, budget)
          .await
          .map_err(|err| DdlError::HostMsg(err.to_string()))?;
      }
      refresh_epoch = next_entry.refresh_epoch;
      self
        .engine
        .catalog
        .dir
        .borrow_mut()
        .insert_view(self.org_id, self.db_id, next_entry);
      self.release_barrier().await;
    }

    Ok(DiffOutcome {
      deleted,
      updated,
      inserted,
      refresh_epoch,
    })
  }

  async fn begin_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    budget: TimeoutBudget,
  ) -> DdlResult<()> {
    let token = self.engine.store.tso.tso().await?;
    let owner_id = LeaseOwnerId::new(self.engine.node_owner_raw());
    let fence = self.refresh_fence(expected_refresh_epoch, owner_id, token);
    let Some(claimed) = catalog_store::claim_view_refresh(&self.engine.catalog.kv, fence, budget)
      .await
      .map_err(|err| embed_to_ddl(err, view_id, expected_refresh_epoch))?
    else {
      return Err(DdlError::RefreshEpochChanged {
        view_id,
        expected: expected_refresh_epoch,
      });
    };
    // Pin the snapshot timestamp from before the first read until the final
    // chunk commits so GC cannot retire history under a long refresh.
    let barrier = match RefreshGcBarrier::arm(self.engine, token, self.view_id).await {
      Ok(barrier) => barrier,
      Err(err) => {
        if let Err(abort) = catalog_store::abort_view_refresh(
          &self.engine.catalog.kv, fence, false, budget,
        ).await {
          log::warn!("failed to release matview refresh fence: {abort}");
        }
        return Err(err);
      }
    };
    self.fence = Some(fence);
    self.barrier = Some(barrier);
    self.last_renew.set(Instant::now());
    self
      .engine
      .catalog
      .dir
      .borrow_mut()
      .insert_view(self.org_id, self.db_id, claimed);
    Ok(())
  }

  async fn abort_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    published_chunk: bool,
    budget: TimeoutBudget,
  ) -> DdlResult<()> {
    let Some(fence) = self.fence.take() else {
      self.release_barrier().await;
      return Ok(());
    };
    let result = if fence.expected_epoch != expected_refresh_epoch {
      Err(DdlError::RefreshEpochChanged { view_id, expected: expected_refresh_epoch })
    } else {
      catalog_store::abort_view_refresh(
        &self.engine.catalog.kv, fence, published_chunk, budget,
      ).await.map(|updated| {
        if let Some(updated) = updated {
          self.engine.catalog.dir.borrow_mut().insert_view(self.org_id, self.db_id, updated);
        }
      }).map_err(|err| embed_to_ddl(err, view_id, expected_refresh_epoch))
    };
    self.release_barrier().await;
    result
  }
}
