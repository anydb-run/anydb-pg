//! Materialized-view refresh fence and epoch persistence over `SYS_META_VIEW`.

use std::time::Instant;

use anydb_base::{
  DatabaseId, LeaseOwnerId, OrgId, SchemaId, TimeoutBudget, tso_physical_ms,
};
use anydb_spi_type::KeyspaceCodec;
use anydb_catalog::{
  Catalog, CatalogMutation, Error as CatalogError, MetaKind, MetaObject, ObjHeader, SchemaDiffKind,
  SchemaPublishReq, SchemaVerState, TableExtList, TableMeta, commit_txn_mutations, db_key,
  hlc_to_tso_u64, is_cas_conflict, meta_object_key, obj_key, oid_key, oid_value,
  schema_publish_li, schema_ver_key,
};
use anydb_ddl::GcTask;
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use crate::Result;

use super::{
  MetaKey,
  codec::{decode_view_entry, encode_view_payload},
  meta_obj,
  txn::push_open_task,
};
use crate::engine::{MATVIEW_REFRESH_LEASE_TTL_MS, ViewEntry, ViewRefreshLease};

/// Target view and fencing parameters for one CAS refresh state transition.
#[derive(Clone, Copy)]
pub(crate) struct ViewRefreshFence {
  pub org_id: OrgId,
  pub db_id: DatabaseId,
  pub schema_id: SchemaId,
  pub view_id: u32,
  pub expected_epoch: u64,
  pub owner_id: LeaseOwnerId,
  pub fence_token: u64,
}

impl ViewRefreshFence {
  fn object_key(self) -> Vec<u8> {
    meta_object_key(
      MetaKind::View.table_id(),
      self.org_id.get(),
      self.db_id.get(),
      self.schema_id.get(),
      u64::from(self.view_id),
    )
  }

  fn meta_obj(self, entry: &ViewEntry) -> MetaObject {
    meta_obj(
      MetaKey {
        org_id: self.org_id,
        db_id: self.db_id,
        schema_id: self.schema_id,
        object_id: u64::from(self.view_id),
      },
      entry.meta.name.as_str(),
      self.view_id,
      encode_view_payload(entry),
    )
  }

  /// Whether `live` still holds this exact fence token for this owner.
  fn matches(self, live: &ViewEntry) -> bool {
    live.refresh_epoch == self.expected_epoch
      && live.refresh_fence.is_some_and(|lease| {
        lease.owner_id == self.owner_id && lease.fence_token == self.fence_token
      })
  }

  /// Whether `live` still holds this fence and its lease is live at `now_ms`.
  fn matches_live(self, live: &ViewEntry, now_ms: u64) -> bool {
    self.matches(live)
      && live
        .refresh_fence
        .is_some_and(|lease| lease.expire_ms > now_ms)
  }

  /// Renews this fence lease for another full TTL.
  ///
  /// The CAS only succeeds while the persisted row still carries this owner,
  /// token and epoch and the lease has not expired, so a paused or restarted
  /// owner can never resurrect authority after a takeover.
  pub(crate) async fn renew<B: KvStore + Clone + 'static>(
    self,
    catalog: &Catalog<B>,
    budget: TimeoutBudget,
  ) -> Result<Option<ViewEntry>> {
    let backend = catalog.backend();
    let deadline = budget.effective_deadline_ms(Instant::now())?;
    let txn = backend.begin(deadline).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts())?;
    let now_ms = tso_physical_ms(start_ts);
    let view_key = self.object_key();
    let Some((_, mut live)) = read_live_view_in_txn(&txn, &view_key, budget).await? else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    if !self.matches_live(&live, now_ms) {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    let Some(lease) = live.refresh_fence else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    live.refresh_fence = Some(ViewRefreshLease {
      expire_ms: now_ms.saturating_add(MATVIEW_REFRESH_LEASE_TTL_MS),
      ..lease
    });
    let next_obj = self.meta_obj(&live);
    let mutation_li =
      vec![CatalogMutation::put(&view_key, &next_obj.encode()?).with_cond(WriteCond::IfPresent)];
    match commit_txn_mutations(backend, txn, mutation_li, budget).await {
      Ok(_) => Ok(Some(live)),
      Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }
}

/// Reads the live persisted `SYS_META_VIEW` entry inside an active transaction.
async fn read_live_view_in_txn<T: KvTxn>(
  txn: &T,
  key: &[u8],
  budget: TimeoutBudget,
) -> Result<Option<(MetaObject, ViewEntry)>> {
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let Some(raw) = txn.get(key, deadline).await?
  else {
    return Ok(None);
  };
  let obj = MetaObject::decode(&raw)?;
  let entry = decode_view_entry(&obj)?;
  Ok(Some((obj, entry)))
}

/// Atomically claims the exclusive per-view refresh fence at `expected_epoch`.
pub(crate) async fn claim_view_refresh<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  fence: ViewRefreshFence,
  budget: TimeoutBudget,
) -> Result<Option<ViewEntry>> {
  let backend = catalog.backend();
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let txn = backend.begin(deadline).await?;
  let start_ts = hlc_to_tso_u64(txn.start_ts())?;
  let now_ms = tso_physical_ms(start_ts);
  let view_key = fence.object_key();
  let Some((_, mut live)) = read_live_view_in_txn(&txn, &view_key, budget).await? else {
    let _ = txn.rollback().await;
    return Ok(None);
  };
  if live.refresh_epoch != fence.expected_epoch
    || live
      .refresh_fence
      .is_some_and(|lease| lease.expire_ms > now_ms)
  {
    let _ = txn.rollback().await;
    return Ok(None);
  }
  live.refresh_fence = Some(ViewRefreshLease {
    owner_id: fence.owner_id,
    expire_ms: now_ms.saturating_add(MATVIEW_REFRESH_LEASE_TTL_MS),
    fence_token: fence.fence_token,
  });
  let next_obj = fence.meta_obj(&live);
  let mutation_li =
    vec![CatalogMutation::put(&view_key, &next_obj.encode()?).with_cond(WriteCond::IfPresent)];
  match commit_txn_mutations(backend, txn, mutation_li, budget).await {
    Ok(_) => Ok(Some(live)),
    Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => Ok(None),
    Err(err) => Err(err.into()),
  }
}

/// Checks whether the live catalog still holds `(expected_epoch, fence_token)`.
pub(crate) async fn verify_view_refresh_fence<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  fence: ViewRefreshFence,
  budget: TimeoutBudget,
) -> Result<bool> {
  let backend = catalog.backend();
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let txn = backend.begin(deadline).await?;
  let start_ts = hlc_to_tso_u64(txn.start_ts())?;
  let now_ms = tso_physical_ms(start_ts);
  let view_key = fence.object_key();
  let res = read_live_view_in_txn(&txn, &view_key, budget).await;
  let _ = txn.rollback().await;
  let Some((_, live)) = res? else {
    return Ok(false);
  };
  Ok(fence.matches_live(&live, now_ms))
}

/// Atomically verifies the refresh fence, advances `refresh_epoch`, clears the
/// fence, sets `populated`, and records open `GcTask`s.
pub(crate) async fn finish_view_refresh<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  keyspace: &KeyspaceCodec,
  fence: ViewRefreshFence,
  populated: bool,
  mut task_li: Vec<GcTask>,
  budget: TimeoutBudget,
) -> Result<Option<(ViewEntry, Vec<GcTask>, u64)>> {
  let backend = catalog.backend();
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let txn = backend.begin(deadline).await?;
  let start_ts = hlc_to_tso_u64(txn.start_ts())?;
  let now_ms = tso_physical_ms(start_ts);
  let view_key = fence.object_key();
  let Some((_, mut live)) = read_live_view_in_txn(&txn, &view_key, budget).await? else {
    let _ = txn.rollback().await;
    return Ok(None);
  };
  if !fence.matches_live(&live, now_ms) {
    let _ = txn.rollback().await;
    return Ok(None);
  }
  live.refresh_epoch = live.refresh_epoch.saturating_add(1);
  live.refresh_fence = None;
  live.populated = populated;
  let next_obj = fence.meta_obj(&live);
  let mut mutation_li = Vec::with_capacity(1 + task_li.len());
  mutation_li
    .push(CatalogMutation::put(&view_key, &next_obj.encode()?).with_cond(WriteCond::IfPresent));
  for task in &mut task_li {
    task.drop_start_ts = start_ts;
    push_open_task(&mut mutation_li, keyspace, task)?;
  }
  match commit_txn_mutations(backend, txn, mutation_li, budget).await {
    Ok(commit_ts) => {
      for task in &mut task_li {
        task.drop_ts = commit_ts;
      }
      Ok(Some((live, task_li, commit_ts)))
    }
    Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => Ok(None),
    Err(err) => Err(err.into()),
  }
}

/// Releases a failed concurrent refresh fence, marking `populated = false` if
/// any diff chunk had already been published.
pub(crate) async fn abort_view_refresh<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  fence: ViewRefreshFence,
  published_chunk: bool,
  budget: TimeoutBudget,
) -> Result<Option<ViewEntry>> {
  let backend = catalog.backend();
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let txn = backend.begin(deadline).await?;
  let view_key = fence.object_key();
  let Some((_, mut live)) = read_live_view_in_txn(&txn, &view_key, budget).await? else {
    let _ = txn.rollback().await;
    return Ok(None);
  };
  if !fence.matches(&live) {
    let _ = txn.rollback().await;
    return Ok(None);
  }
  live.refresh_fence = None;
  if published_chunk {
    live.populated = false;
  }
  let next_obj = fence.meta_obj(&live);
  let mutation_li =
    vec![CatalogMutation::put(&view_key, &next_obj.encode()?).with_cond(WriteCond::IfPresent)];
  match commit_txn_mutations(backend, txn, mutation_li, budget).await {
    Ok(_) => Ok(Some(live)),
    Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => Ok(None),
    Err(err) => Err(err.into()),
  }
}

/// Inputs of one atomic materialized-view swap.
pub(crate) struct SwapMatViewReq<'a> {
  /// Claimed refresh fence the swap must still own.
  pub fence: ViewRefreshFence,
  /// Backing descriptor carrying the new physical table id.
  pub next_meta: &'a TableMeta,
  /// Descriptor version the swap replaces.
  pub expected_table_version: u64,
  /// Catalog epoch of the owning database.
  pub catalog_epoch: u64,
  /// Encoded extension payload of the backing table.
  pub ext_li: &'a TableExtList,
  /// Retired ranges to queue for GC.
  pub task_li: Vec<GcTask>,
}

/// Committed result of one materialized-view backing-table swap.
pub(crate) struct MatviewSwapOutcome {
  /// View entry after the swap advanced its refresh epoch.
  pub view: ViewEntry,
  /// Retired ranges queued for GC with the swap.
  pub task_li: Vec<GcTask>,
  /// Epoch the backing descriptor actually carries.
  ///
  /// A peer or a previous process incarnation may have advanced it beyond the
  /// caller's floor, so the owning core raises its local epoch to this value.
  pub catalog_epoch: u64,
  /// Commit timestamp of the atomic backing-table swap.
  pub commit_ts: u64,
}

/// Publishes a materialized-view backing-table swap in one transaction.
///
/// The transaction verifies the backing descriptor still carries
/// `expected_table_version`, verifies the view still owns the caller's refresh
/// fence, advances the refresh epoch, clears the fence, marks the view
/// populated, and queues the retired ranges for GC. A lost race leaves every
/// row untouched and returns `None`.
pub(crate) async fn swap_matview_atomic<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  keyspace: &KeyspaceCodec,
  req: SwapMatViewReq<'_>,
  budget: TimeoutBudget,
) -> Result<Option<MatviewSwapOutcome>> {
  let SwapMatViewReq {
    fence,
    next_meta,
    expected_table_version,
    catalog_epoch,
    ext_li,
    mut task_li,
  } = req;
  let backend = catalog.backend();
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let txn = backend.begin(deadline).await?;
  let start_ts = hlc_to_tso_u64(txn.start_ts())?;
  let now_ms = tso_physical_ms(start_ts);
  let view_key = fence.object_key();
  let db_row_key = db_key(next_meta.org_id.get(), next_meta.db_id.get());
  let table_key = obj_key(
    next_meta.org_id.get(),
    next_meta.db_id.get(),
    next_meta.schema_id.get(),
    next_meta.table_id.get(),
  );
  let ver_key = schema_ver_key(next_meta.org_id.get(), next_meta.db_id.get());
  let raw_li = txn
    .batch_get(
      &[
        db_row_key.as_slice(),
        table_key.as_slice(),
        view_key.as_slice(),
        ver_key.as_slice(),
      ],
      deadline,
    )
    .await?;
  let mut raw_iter = raw_li.into_iter();
  let db_raw = raw_iter.next().flatten();
  let table_raw = raw_iter.next().flatten();
  let view_raw = raw_iter.next().flatten();
  let ver_raw = raw_iter.next().flatten();

  // A dropped database removes its row before sweeping dependent objects; a
  // swap that observes it missing must not resurrect catalog rows.
  if db_raw.is_none() {
    let _ = txn.rollback().await;
    return Ok(None);
  }
  let Some(header) = table_raw.as_deref().map(ObjHeader::decode).transpose()? else {
    let _ = txn.rollback().await;
    return Ok(None);
  };
  if header.table_version != expected_table_version
    || next_meta.table_version <= expected_table_version
  {
    let _ = txn.rollback().await;
    return Ok(None);
  }
  // A restarted or newly attached core seeds its epoch from the load, but a
  // peer may have advanced the persisted value since; the surviving epoch is
  // the floor of this rewrite so the swap can never regress it.
  let next_epoch = catalog_epoch.max(header.catalog_epoch).max(1);
  let Some(view_raw) = view_raw else {
    let _ = txn.rollback().await;
    return Ok(None);
  };
  let view_obj = MetaObject::decode(&view_raw)?;
  let mut live = decode_view_entry(&view_obj)?;
  if !fence.matches_live(&live, now_ms) {
    let _ = txn.rollback().await;
    return Ok(None);
  }
  live.refresh_epoch = live.refresh_epoch.saturating_add(1);
  live.refresh_fence = None;
  live.populated = true;
  let next_view_obj = fence.meta_obj(&live);

  let encoded_ext = next_meta.encode_with_ext(next_epoch, ext_li)?;
  let mut mutation_li = vec![
    CatalogMutation::lock(&db_row_key),
    CatalogMutation::put(&table_key, &encoded_ext).with_cond(WriteCond::IfPresent),
  ];
  if next_meta.pg_oid != 0 {
    mutation_li.push(CatalogMutation::put(
      &oid_key(
        next_meta.org_id.get(),
        next_meta.db_id.get(),
        next_meta.pg_oid,
      ),
      &oid_value(
        next_meta.org_id.get(),
        next_meta.db_id.get(),
        next_meta.schema_id.get(),
        next_meta.table_id.get(),
      ),
    ));
  }
  // The publish entry plans the per-database version and the diff in one
  // CAS-arbitrated batch, so the swap can never reuse a version another writer
  // already took.
  let state = SchemaVerState::decode(ver_raw.as_deref())?;
  let publish = schema_publish_li(SchemaPublishReq {
    org_id: next_meta.org_id,
    db_id: next_meta.db_id,
    schema_id: next_meta.schema_id,
    table_id: next_meta.table_id,
    kind: SchemaDiffKind::Alter,
    start_ts,
    state,
  })?;
  mutation_li.extend(publish.mutation_li);
  for task in &mut task_li {
    task.drop_start_ts = start_ts;
    push_open_task(&mut mutation_li, keyspace, task)?;
  }
  mutation_li
    .push(CatalogMutation::put(&view_key, &next_view_obj.encode()?).with_cond(WriteCond::IfPresent));

  match commit_txn_mutations(backend, txn, mutation_li, budget).await {
    Ok(commit_ts) => {
      for task in &mut task_li {
        task.drop_ts = commit_ts;
      }
      Ok(Some(MatviewSwapOutcome {
        view: live,
        task_li,
        catalog_epoch: next_epoch,
        commit_ts,
      }))
    }
    Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => Ok(None),
    Err(err) => Err(err.into()),
  }
}
