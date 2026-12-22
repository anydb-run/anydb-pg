//! Partition host over the embedded catalog and KV backend.
//!
//! `anydb_partition` owns the routing algebra and the detached-range
//! lifecycle; this module supplies the two host seams it needs. Every durable
//! transition is a single catalog transaction: the root descriptor (including
//! its `TableExt::Partition` tree) and the open `GcTask` rows for any retired
//! physical table commit together, so a crash never leaves a detached range
//! without a recoverable task.

use std::time::Instant;

use anydb_base::{
  ColId, DatabaseId, EngineKind, Error as BaseError, KeyBound, KeyspaceSlot, OrgId, TableId,
  TimeoutBudget, TimeoutKind,
};
use anydb_catalog::{TableMeta, tso_to_hlc_u64};
use anydb_ddl::{Error as DdlError, GcQueue, GcTask, SchemaEpoch, physical_range_li};
use anydb_engine_spi::DestroyHost;
use anydb_kv_spi::{KeyRange, KvErr, KvStore};
use anydb_partition::{
  Error as AnydbPartitionError, PartBound, PartitionCatalogReq, PartitionHost, PartitionState,
  ScanPartOutcome, ScanReq, ScanRow,
};
use anydb_runtime::{Error, Result};
use anydb_store::{Error as StoreError, TableStore};
use hio_sync::{AbortSource, AbortToken};

use crate::{
  engine::{EngineCtx, PendingKvStore},
  sql::exec_bridge::handle_col,
  tier2::datum_to_part_value,
};

/// Bounded page size when scanning a default partition during attach validation.
const MATCH_SCAN_PAGE: u32 = 1_024;

/// Host implementation bound to one root table of one embedded engine.
pub struct EmbedPartitionHost<'a, B: KvStore + Clone + 'static = PendingKvStore> {
  engine: &'a EngineCtx<B>,
  org_id: u64,
  db_id: u64,
  root_table_id: u64,
  abort: Option<AbortToken>,
}

impl<'a, B: KvStore + Clone + 'static> EmbedPartitionHost<'a, B> {
  /// Binds the host to one logical root table.
  pub fn new(engine: &'a EngineCtx<B>, org_id: u64, db_id: u64, root_table_id: u64) -> Self {
    Self {
      engine,
      org_id,
      db_id,
      root_table_id,
      abort: None,
    }
  }

  /// Binds a statement cancellation token to this host.
  pub fn with_abort(mut self, abort: AbortToken) -> Self {
    self.abort = Some(abort);
    self
  }

  /// Current descriptor of the root table.
  fn root_meta(&self) -> Result<TableMeta> {
    self
      .engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(self.org_id),
        DatabaseId::new(self.db_id),
        TableId::new(self.root_table_id),
      )
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| Error::Session(Box::new(String::from("partition root table disappeared"))))
  }

  /// Physical table descriptor owning `phys_table_id`.
  fn table_by_phys(&self, phys_table_id: i64) -> Option<TableMeta> {
    self
      .engine
      .catalog
      .dir
      .borrow()
      .table_li(OrgId::new(self.org_id), DatabaseId::new(self.db_id))
      .map(|(_, embed)| embed.meta.clone())
      .find(|meta| meta.phys_table_id == phys_table_id)
  }

  /// Partition parent descriptor and key columns of the scheme owning `phys_table_id`.
  fn key_col_li_of(&self, phys_table_id: i64) -> Option<(TableMeta, Vec<ColId>)> {
    let org = OrgId::new(self.org_id);
    let db = DatabaseId::new(self.db_id);
    let mut stack = vec![self.root_table_id];
    let mut steps = 0_usize;
    while let Some(table_id) = stack.pop() {
      steps = steps.saturating_add(1);
      if steps > 1_024 {
        break;
      }
      let Some(snapshot) = self.engine.tier2.part_snapshot_for_table(org, db, table_id) else {
        continue;
      };
      if snapshot.root_phys_table_id == phys_table_id
        || snapshot
          .child_li
          .iter()
          .any(|(_, meta, _)| meta.phys_table_id == phys_table_id)
      {
        let parent_meta = self
          .engine
          .catalog
          .dir
          .borrow()
          .table_by_id(org, db, TableId::new(snapshot.root_table_id))
          .map(|embed| embed.meta.clone())?;
        return Some((parent_meta, snapshot.key_col_li));
      }
      for (_, meta, _) in snapshot.child_li {
        stack.push(meta.table_id);
      }
    }
    None
  }

  /// Applies one durable destroy request outside a catalog transition.
  async fn enqueue_destroy_inner(
    &mut self,
    phys_table_id: i64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let backend = self.engine.kv_backend();
    let task_id = self.engine.store.tso.tso().await?;
    let mut task = GcTask::new(
      task_id,
      self.org_id,
      0,
      phys_table_id,
      physical_range_li(phys_table_id),
    );
    task.stamp_keyspace(&self.engine.store.keyspace, KeyspaceSlot::Engine(EngineKind::Pg));
    // The queue is stateless; a local instance avoids holding the engine's
    // `RefCell` borrow across the storage round trip.
    let queue = GcQueue::new();
    queue
      .persist(&self.engine.store.keyspace, &backend, &task, budget)
      .await?;
    let finalised = GcTask {
      drop_ts: self.engine.store.tso.tso().await?,
      ..task
    };
    queue.finalise(&backend, &finalised, budget).await?;
    Ok(())
  }

  /// Runs one bounded window of raw physical scans.
  async fn scan_window_inner(
    &self,
    req_li: Vec<ScanReq>,
    _budget: TimeoutBudget,
  ) -> Result<Vec<ScanPartOutcome>> {
    let backend = self.engine.kv_backend();
    // Every partition of one fan-out observes the same snapshot timestamp, so
    // a concurrent commit cannot make the sibling scans disagree on row
    // visibility. Sibling scans run as independent core-local tasks so the
    // fan-out latency is the slowest partition instead of their sum.
    let ts = self.engine.store.tso.tso().await?;
    let read_ts = tso_to_hlc_u64(ts);
    let mut handle_li = Vec::with_capacity(req_li.len());
    for req in req_li {
      let backend = backend.clone();
      handle_li.push(hio::spawn_local(async move {
        req.budget.check(Instant::now()).map_err(|kind| {
          if matches!(kind, BaseError::Timeout(TimeoutKind::Lock)) {
            KvErr::LockTimeout
          } else {
            KvErr::Unavailable("partition scan deadline expired".into())
          }
        })?;
        let (begin, end) = scan_bound(&req);
        let limit = req.limit.unwrap_or(u32::MAX);
        let pair_li = backend
          .scan(
            &KeyRange::forward(begin, end, limit as usize),
            Some(read_ts),
            req.budget.effective_deadline(),
          )
          .await?;
        let exhausted = pair_li.len() < limit as usize;
        Ok::<_, KvErr>(ScanPartOutcome {
          phys_table_id: req.phys_table_id,
          row_li: pair_li
            .into_iter()
            .map(|pair| ScanRow {
              key: pair.key,
              value: pair.val,
            })
            .collect(),
          exhausted,
        })
      }));
    }
    let mut out = Vec::with_capacity(handle_li.len());
    for handle in handle_li {
      out.push(
        handle
          .await
          .map_err(|err| Error::Session(Box::new(err.to_string())))??,
      );
    }
    Ok(out)
  }

  /// Counts rows of a default partition captured by any of `bound_li`.
  async fn scan_matching_any_inner(
    &self,
    phys_table_id: i64,
    bound_li: &[PartBound],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(meta) = self.table_by_phys(phys_table_id) else {
      return Err(Error::Session(Box::new(format!(
        "default partition physical table {phys_table_id} disappeared"
      ))));
    };
    let Some((parent_meta, parent_key_col_li)) = self.key_col_li_of(phys_table_id) else {
      return Err(Error::Session(Box::new(format!(
        "default partition physical table {phys_table_id} has no partition key metadata"
      ))));
    };
    if parent_key_col_li.is_empty() {
      return Err(Error::Session(Box::new(format!(
        "default partition physical table {phys_table_id} has an empty partition key"
      ))));
    }
    // Parent and attached child descriptors keep independent ColId spaces, and
    // ATTACH allows a different column order, so resolve every key column by
    // name before decoding child rows.
    let mut key_col_li = Vec::with_capacity(parent_key_col_li.len());
    for parent_col_id in parent_key_col_li {
      let parent_col = parent_meta.column(parent_col_id).ok_or_else(|| {
        Error::Session(Box::new(format!(
          "partition key column {parent_col_id:?} is missing from parent table"
        )))
      })?;
      let child_col = meta
        .column_li
        .iter()
        .find(|column| {
          !column.dropped
            && column
              .name
              .as_str()
              .eq_ignore_ascii_case(parent_col.name.as_str())
        })
        .ok_or_else(|| {
          Error::Session(Box::new(format!(
            "default partition \"{}\" is missing partition key column \"{}\"",
            meta.name.as_str(),
            parent_col.name.as_str()
          )))
        })?;
      key_col_li.push(child_col.col_id);
    }
    let store = TableStore::new(meta.clone(), handle_col(&meta))?;
    let mut txn = self.engine.begin_aux_txn(budget).await?;
    let (mut cursor, stop) = store.row_span(None, None);
    let mut matched = 0_u64;
    loop {
      let pair_li = txn
        .scan_scoped(meta.phys_table_id, (&cursor, &stop), MATCH_SCAN_PAGE, false)
        .await?;
      let page_len = pair_li.len();
      let Some(mut last_key) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      for (key, raw) in pair_li {
        let val_li = store.decode(
          &raw,
          &key_col_li,
          anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key),
        )?;
        let mut tuple = Vec::with_capacity(key_col_li.len());
        let mut complete = true;
        for col_id in &key_col_li {
          let Some((_, datum)) = val_li.iter().find(|(id, _)| id == col_id) else {
            complete = false;
            break;
          };
          let Some(value) = datum_to_part_value(datum) else {
            complete = false;
            break;
          };
          tuple.push(value);
        }
        if complete && bound_li.iter().any(|bound| bound.matches(&tuple)) {
          matched = matched.saturating_add(1);
        }
      }
      if page_len < MATCH_SCAN_PAGE as usize {
        break;
      }
      last_key.push(0);
      if !stop.is_empty() && last_key >= stop {
        break;
      }
      cursor = last_key;
    }
    Ok(matched)
  }

  /// Waits until every live node applied `schema_ver`.
  ///
  /// The pending-detach transition was committed by this node, so the local
  /// core may prove that exact fence without raising the node's consumed
  /// control watermark. Peer nodes must still report a consumed watermark at or
  /// above the fence through their durable leases; a lagging node only keeps
  /// the barrier alive until its lease expires.
  async fn schema_barrier_inner(&self, schema_ver: u64, budget: TimeoutBudget) -> Result<u64> {
    let executor = self
      .engine
      .ddl_executor()
      .map_err(|err| Error::Ddl(Box::new(err)))?;
    let fence = SchemaEpoch {
      org_id: OrgId::new(self.org_id),
      db_id: DatabaseId::new(self.db_id),
      epoch: schema_ver,
    };
    let detached = AbortSource::new().token();
    let abort = self.abort.as_ref().unwrap_or(&detached);
    executor
      .schema_barrier_with_local_commit(fence, budget, abort)
      .await
      .map_err(|err| Error::Ddl(Box::new(err)))?;
    Ok(0)
  }

  /// Persists one partition catalogue transition.
  async fn commit_catalog_inner(
    &mut self,
    req: PartitionCatalogReq<'_>,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    if req.org_id != self.org_id || req.db_id != self.db_id {
      return Err(AnydbPartitionError::Host(
        "partition transition escaped its database",
      ));
    }
    let org = OrgId::new(self.org_id);
    let db = DatabaseId::new(self.db_id);
    let mut snapshot = self
      .engine
      .tier2
      .part_snapshot_for_table(org, db, self.root_table_id)
      .ok_or(AnydbPartitionError::Host("partition scheme disappeared"))?;
    if snapshot.schema_epoch != req.expected_schema_epoch {
      return Err(AnydbPartitionError::CatalogEpochChanged {
        expected: req.expected_schema_epoch,
        actual: snapshot.schema_epoch,
      });
    }
    snapshot.schema_epoch = req.schema_epoch;
    match req.state {
      PartitionState::Attached | PartitionState::PendingDetach { .. } => {
        let Some(mut meta) = req.partition_meta else {
          return Err(AnydbPartitionError::InvalidBound(
            "partition transition is missing its descriptor",
          ));
        };
        meta.state = req.state;
        let name = meta.name.to_string();
        if let Some(slot) = snapshot
          .child_li
          .iter_mut()
          .find(|(child, ..)| child.eq_ignore_ascii_case(&name))
        {
          slot.1 = meta;
        } else {
          let Some(bound) = req.bound.clone() else {
            return Err(AnydbPartitionError::InvalidBound(
              "partition transition is missing its routing bound",
            ));
          };
          snapshot.child_li.push((name, meta, bound));
        }
      }
      PartitionState::Detached => {
        let remove_name = req
          .partition_meta
          .map(|meta| meta.name.to_string())
          .or_else(|| {
            req
              .path
              .first()
              .and_then(|idx| snapshot.child_li.get(*idx))
              .map(|(name, ..)| name.clone())
          });
        if let Some(remove_name) = remove_name {
          snapshot
            .child_li
            .retain(|(child, ..)| !child.eq_ignore_ascii_case(&remove_name));
        }
      }
    }
    let mut meta = self.root_meta().map_err(part_err)?;
    let prev_version = meta.table_version;
    meta.table_version = prev_version.saturating_add(1);
    let mut task_li = Vec::with_capacity(req.destroy_phys_li.len());
    for phys in &req.destroy_phys_li {
      let task_id = self
        .engine
        .store
        .tso
        .tso()
        .await
        .map_err(AnydbPartitionError::Kv)?;
      task_li.push(GcTask::new(
        task_id,
        self.org_id,
        0,
        *phys,
        physical_range_li(*phys),
      ));
    }
    let commit_ts = self
      .engine
      .persist_table_meta_with_part_and_gc_cas(
        &meta,
        prev_version,
        Some(&snapshot),
        task_li,
        budget,
      )
      .await
      .map_err(part_err)?;
    // Refresh both schema_epoch and child states in tier2 after storage accepts
    // the CAS commit so subsequent multi-step transitions observe them.
    if let Err(err) = self
      .engine
      .tier2
      .restore_partition_snapshot(org, db, &snapshot)
    {
      log::warn!(
        "failed to refresh partition snapshot {}: {err}",
        snapshot.parent
      );
    }
    if let Some(embed) =
      self
        .engine
        .catalog
        .dir
        .borrow_mut()
        .table_mut_in(org, db, meta.schema_id, meta.name.as_str())
    {
      embed.meta = meta;
    }
    Ok(commit_ts)
  }
}

impl<B: KvStore + Clone + 'static> DestroyHost for EmbedPartitionHost<'_, B> {
  type Error = AnydbPartitionError;

  async fn enqueue_destroy(
    &mut self,
    phys_table_id: i64,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    self
      .enqueue_destroy_inner(phys_table_id, budget)
      .await
      .map_err(part_err)
  }
}

impl<B: KvStore + Clone + 'static> PartitionHost for EmbedPartitionHost<'_, B> {
  async fn scan_window(
    &self,
    req_li: Vec<ScanReq>,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<Vec<ScanPartOutcome>> {
    self
      .scan_window_inner(req_li, budget)
      .await
      .map_err(part_err)
  }

  async fn scan_matching_any(
    &self,
    phys_table_id: i64,
    bound_li: &[PartBound],
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    self
      .scan_matching_any_inner(phys_table_id, bound_li, budget)
      .await
      .map_err(part_err)
  }

  async fn schema_barrier(
    &self,
    schema_ver: u64,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    self
      .schema_barrier_inner(schema_ver, budget)
      .await
      .map_err(part_err)
  }

  async fn commit_catalog(
    &mut self,
    req: PartitionCatalogReq<'_>,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    self.commit_catalog_inner(req, budget).await
  }
}

/// Maps an embedded engine failure into the partition error space.
fn part_err(err: Error) -> anydb_partition::Error {
  match err {
    Error::Catalog(cause) => AnydbPartitionError::Catalog(*cause),
    Error::Kv(cause) => AnydbPartitionError::Kv(*cause),
    Error::Store(cause) => match *cause {
      StoreError::Kv(kv) => AnydbPartitionError::Kv(kv),
      StoreError::Catalog(cat) => AnydbPartitionError::Catalog(cat),
      StoreError::Tuple(tup) => AnydbPartitionError::Tuple(tup),
      StoreError::Base(base) => AnydbPartitionError::Base(base),
      StoreError::Serialization(_) => AnydbPartitionError::Host("store serialization conflict"),
      StoreError::LockUnavailable(_) => AnydbPartitionError::Host("row lock is unavailable"),
      _ => AnydbPartitionError::Host("embedded table store operation failed"),
    },
    Error::Ddl(cause) => match *cause {
      DdlError::Kv(kv) => AnydbPartitionError::Kv(kv),
      DdlError::Catalog(cat) => AnydbPartitionError::Catalog(*cat),
      DdlError::Timeout(kind) => AnydbPartitionError::Timeout(kind),
      DdlError::UniqueViolation(idx) => {
        AnydbPartitionError::UniqueViolation(i64::try_from(idx).unwrap_or(i64::MAX))
      }
      _ => AnydbPartitionError::Host("embedded ddl operation failed"),
    },
    Error::Session(msg) => {
      if msg.contains("timeout") || msg.contains("expired") {
        AnydbPartitionError::Timeout(TimeoutKind::Statement)
      } else {
        AnydbPartitionError::Host("embedded session state mismatch")
      }
    }
    _ => AnydbPartitionError::Host("embedded partition host operation failed"),
  }
}

/// Converts one partition scan request into a half-open key interval.
fn scan_bound(req: &ScanReq) -> (Vec<u8>, Vec<u8>) {
  let begin = match &req.range.begin {
    KeyBound::Included(key) => key.clone(),
    KeyBound::Excluded(key) => {
      let mut next = key.clone();
      next.push(0);
      next
    }
    KeyBound::Unbounded => Vec::new(),
  };
  let end = match &req.range.end {
    KeyBound::Included(key) => {
      let mut next = key.clone();
      next.push(0);
      next
    }
    KeyBound::Excluded(key) => key.clone(),
    KeyBound::Unbounded => Vec::new(),
  };
  (begin, end)
}
