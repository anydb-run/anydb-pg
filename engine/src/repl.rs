//! Replication backend over the embedded catalog, static KV backend, and CDC stream.
//!
//! Leases and slot watermarks live in `SYS_REPL_*` rows and are persisted with
//! optimistic Percolator transactions, while snapshot reads resolve at the
//! explicit MVCC timestamp `ts` and change polling reuses one persistent
//! `engine/cdc` pipeline across calls.

use core::{
  cell::{Cell, RefCell},
  fmt::Display,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, EngineKind, OrgId, SchemaId, TableId, TimeoutBudget, Tso, strinc};
use anydb_catalog::{
  CATALOG_SCAN_PAGE_ROW_MAX, Catalog, MetaStream, TableMeta, is_cas_conflict, parse_obj_key,
  repl_slot_prefix, repl_snapshot_key, scan_range_page,
};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_engine_spi::ChangeOp;
use anydb_kv::{
  CdcEvent, CdcOp, GcPd, GetReq, KeyspaceCodec, KvClient, PdClient, ReadMode, TiKvClient,
};
use anydb_pg_repl::{
  ChangeBatch, Error, MetaEvent, ReplBackend, ReplWrite, Result, SlotState, parse_event_key,
};
use anydb_runtime::runtime::{
  CdcFeedSpi, CdcOpen, GrpcFeed, RuntimeCdcFeed, delete_gc_barrier, set_gc_barrier,
};
use anydb_store::{Error as AnydbStoreError, SqlTxn, SqlTxnCfg};
use hio::{Either, select, time::sleep};
use ihash::{HashMap, HashSet};

use crate::engine::{DEFAULT_SCHEMA_ID, OrgCatalog};

/// Builds the ordered `engine/cdc` pipeline configuration of one publisher.
///
/// A tablesync worker may lag behind the publisher while it performs the
/// initial `COPY`; keep a wider ordered buffer than the CDC default.
fn repl_pipeline_cfg(start_ts: u64) -> PipelineCfg {
  PipelineCfg::new(EngineKind::Pg, Tso::new(start_ts))
}

/// Projects one shared `engine/cdc` change batch onto the publisher contract.
fn into_change_batch(batch: CdcChangeBatch) -> ChangeBatch {
  let event_li = batch
    .change_li
    .into_iter()
    .map(|change| CdcEvent {
      start_ts: change.start_ts.get(),
      commit_ts: change.commit_ts.get(),
      op: match (change.op, change.old_value.is_some()) {
        (ChangeOp::Delete, _) => CdcOp::Delete,
        (ChangeOp::Put, true) => CdcOp::Update,
        (ChangeOp::Put, false) => CdcOp::Insert,
      },
      key: change.key,
      value: change.value.unwrap_or_default(),
      old_value: change.old_value,
      txn_source: u64::from(change.origin.txn_source()),
    })
    .collect();
  ChangeBatch {
    event_li,
    meta_li: Vec::new(),
    resolved_ts: batch.resolved_ts.get(),
  }
}

/// Replication backend bound to one org and database.
///
/// The GC source is a required static generic with the production default, so
/// every slot always owns the control-plane source its safe points need.
pub struct EmbedReplBackend<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed, G: GcPd = PdClient>
{
  backend: B,
  keyspace: KeyspaceCodec,
  catalog: Rc<Catalog<B>>,
  org_id: u64,
  db_id: u64,
  dir: Option<Rc<RefCell<OrgCatalog>>>,
  gc: Rc<G>,
  cdc: Rc<RefCell<Option<RuntimeCdcFeed<S>>>>,
  cdc_checkpoint: Rc<Cell<u64>>,
  last_tso: Rc<Cell<u64>>,
  idle_poll: Option<Duration>,
  /// Publication names bound by the active `START_REPLICATION`.
  pub_name_li: Rc<RefCell<Vec<String>>>,
  /// Last physical identity observed per logical table for truncate detection.
  seen_table: HashMap<u64, (i64, Option<u64>)>,
}

/// Temporarily owns the shared replication feed and restores it on drop.
///
/// A canceled `poll` drops the guard before its explicit put-back line runs, so
/// an inbound `StandbyStatusUpdate` that wins the outer readiness race no
/// longer destroys and re-subscribes the ordered pipeline.
struct FeedGuard<'a, S: CdcFeedSpi> {
  slot: &'a RefCell<Option<RuntimeCdcFeed<S>>>,
  feed: Option<RuntimeCdcFeed<S>>,
}

impl<'a, S: CdcFeedSpi> FeedGuard<'a, S> {
  fn take(slot: &'a RefCell<Option<RuntimeCdcFeed<S>>>) -> Option<Self> {
    slot.borrow_mut().take().map(|feed| Self {
      slot,
      feed: Some(feed),
    })
  }

  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    let Some(feed) = self.feed.as_mut() else {
      return Ok(None);
    };
    let result = feed.next().await;
    if result.is_err() {
      // The feed is unusable after a failure. Dropping it here leaves the slot
      // empty, so the next `poll` rebuilds the stream from its checkpoint
      // instead of reusing the broken one forever.
      self.feed = None;
    }
    result
  }
}

impl<S: CdcFeedSpi> Drop for FeedGuard<'_, S> {
  fn drop(&mut self) {
    if let Some(feed) = self.feed.take() {
      let mut slot = self.slot.borrow_mut();
      // A concurrent poll of a sibling stream may already have restored a
      // newer pipeline; never replace it with this older handle.
      if slot.is_none() {
        *slot = Some(feed);
      }
    }
  }
}

/// Empty change batch that keeps an idle live stream's keepalive and lease.
fn idle_batch(resolved_ts: u64) -> ChangeBatch {
  ChangeBatch {
    event_li: Vec::new(),
    meta_li: Vec::new(),
    resolved_ts,
  }
}

/// Lists every durable logical replication slot of one org and database.
///
/// Slot rows live in the catalog keyspace, so a session renders
/// `pg_replication_slots` from the storage client alone and never needs a GC
/// source for a read-only catalog view.
///
/// # Errors
///
/// Returns the timestamp, scan or slot decode failure.
pub(crate) async fn scan_repl_slot_li<B: KvClient>(
  client: &B,
  org_id: u64,
  db_id: u64,
) -> Result<Vec<SlotState>> {
  let begin = repl_slot_prefix(org_id, db_id);
  let end = strinc(&begin).ok_or(Error::Corrupt("slot prefix"))?;
  let ts = client.tso().await.map_err(backend)?;
  let mut slot_li = Vec::new();
  let mut cursor = begin;
  loop {
    let (pair_li, next) = scan_range_page(
      client,
      cursor,
      end.clone(),
      ts,
      CATALOG_SCAN_PAGE_ROW_MAX,
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|err| Error::Backend(err.to_string()))?;
    for (_, raw) in pair_li {
      slot_li.push(SlotState::decode(&raw)?);
    }
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok(slot_li)
}

/// Read-only view of the logical replication slots of one org and database.
///
/// Slot inspection only scans catalog rows, so it must not pretend to own a GC
/// control-plane source. A polling stream goes through [`EmbedReplBackend`],
/// whose GC handle is mandatory.
pub struct EmbedReplSlotView<B: KvClient = TiKvClient> {
  backend: B,
  org_id: u64,
  db_id: u64,
}

impl<B: KvClient> EmbedReplSlotView<B> {
  /// Builds one slot view over `backend`.
  #[must_use]
  pub const fn new(backend: B, org_id: u64, db_id: u64) -> Self {
    Self {
      backend,
      org_id,
      db_id,
    }
  }

  /// Lists every durable logical replication slot of this org and database.
  ///
  /// # Errors
  ///
  /// Returns the timestamp, scan or slot decode failure.
  pub async fn list_repl_slot_li(&self) -> Result<Vec<SlotState>> {
    scan_repl_slot_li(&self.backend, self.org_id, self.db_id).await
  }
}

/// A replication backend clones the per-core handles without duplicating the
/// feed or its checkpoint, so two stream handles observe one pipeline.
impl<B: KvClient, S: CdcFeedSpi, G: GcPd> Clone for EmbedReplBackend<B, S, G> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
      keyspace: self.keyspace.clone(),
      catalog: Rc::clone(&self.catalog),
      org_id: self.org_id,
      db_id: self.db_id,
      dir: self.dir.clone(),
      gc: Rc::clone(&self.gc),
      cdc: Rc::clone(&self.cdc),
      cdc_checkpoint: Rc::clone(&self.cdc_checkpoint),
      last_tso: Rc::clone(&self.last_tso),
      idle_poll: self.idle_poll,
      pub_name_li: Rc::clone(&self.pub_name_li),
      seen_table: self.seen_table.clone(),
    }
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> EmbedReplBackend<B, S, G> {
  /// Builds one backend for an org and database over `backend`.
  #[must_use]
  pub fn new(
    backend: B,
    keyspace: KeyspaceCodec,
    catalog: Rc<Catalog<B>>,
    org_id: u64,
    db_id: u64,
    gc: Rc<G>,
  ) -> Self {
    Self {
      backend,
      keyspace,
      catalog,
      org_id,
      db_id,
      dir: None,
      gc,
      cdc: Rc::new(RefCell::new(None)),
      cdc_checkpoint: Rc::new(Cell::new(0)),
      last_tso: Rc::new(Cell::new(0)),
      idle_poll: None,
      pub_name_li: Rc::new(RefCell::new(Vec::new())),
      seen_table: HashMap::default(),
    }
  }

  /// Lists every durable logical replication slot of this org and database.
  ///
  /// # Errors
  ///
  /// Returns the timestamp, scan or slot decode failure.
  pub async fn list_repl_slot_li(&self) -> Result<Vec<SlotState>> {
    scan_repl_slot_li(&self.backend, self.org_id, self.db_id).await
  }

  /// Keeps idle live replication streams alive by sleeping between empty CDC polls.
  #[must_use]
  pub const fn with_idle_poll(mut self, delay: Duration) -> Self {
    self.idle_poll = Some(delay);
    self
  }

  /// Attaches the name directory used to resolve physical table templates and publications.
  #[must_use]
  pub fn with_dir(mut self, dir: Rc<RefCell<OrgCatalog>>) -> Self {
    self.dir = Some(dir);
    self
  }

  /// Org scope of the backend.
  #[inline]
  pub const fn org_id(&self) -> u64 {
    self.org_id
  }

  /// Database scope of the backend.
  #[inline]
  pub const fn db_id(&self) -> u64 {
    self.db_id
  }

  fn org(&self) -> OrgId {
    OrgId::new(self.org_id)
  }

  fn database(&self) -> DatabaseId {
    DatabaseId::new(self.db_id)
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> EmbedReplBackend<B, S, G> {
  /// Current cluster timestamp of this backend.
  ///
  /// # Errors
  ///
  /// Forwards the timestamp allocation failure.
  pub async fn current_tso(&self) -> Result<u64> {
    let tso = self.backend.tso().await.map_err(backend)?;
    self.last_tso.set(tso);
    Ok(tso)
  }

  /// Opens one ordered feed at `start_ts` through the feed body's constructor.
  fn open_cdc(&self, start_ts: u64) -> Result<RuntimeCdcFeed<S>>
  where
    S: CdcOpen<B>,
  {
    S::open(&self.backend, &self.keyspace, repl_pipeline_cfg(start_ts))
      .map_err(|err| Error::Backend(err.to_string()))
  }
}

/// Snapshot-row namespace carrying one table's latest truncate flags.
const TRUNCATE_MARKER_PREFIX: &str = "__anydb_truncate__";

/// Raw catalog key of one table's truncate flag marker.
fn truncate_marker_key(org_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  repl_snapshot_key(
    org_id,
    db_id,
    &format!("{TRUNCATE_MARKER_PREFIX}{table_id}"),
  )
}

/// Resolves the publication names bound to a stream against the live directory.
///
/// `None` means every table of the database, including tables created after
/// `START_REPLICATION`; `Some(set)` is recomputed on every poll so table
/// additions and removals take effect without restarting the stream.
fn publication_oid_set(
  dir: &OrgCatalog,
  org: OrgId,
  db: DatabaseId,
  name_li: &[String],
) -> Option<HashSet<u32>> {
  if name_li.is_empty() {
    return None;
  }
  let mut table_li = Vec::new();
  for (_, table) in dir.table_li(org, db) {
    let schema = dir
      .schema_by_id(org, db, table.meta.schema_id)
      .map_or_else(|| String::from("public"), |meta| meta.name.to_string());
    table_li.push((
      table.meta.pg_oid,
      table.meta.name.as_str().to_ascii_lowercase(),
      format!("{schema}.{}", table.meta.name).to_ascii_lowercase(),
    ));
  }
  let requested: HashSet<String> = name_li
    .iter()
    .map(|name| name.to_ascii_lowercase())
    .collect();
  let matched_pub_li: Vec<_> = dir
    .publication_li(org, db)
    .filter(|pub_entry| requested.contains(&pub_entry.name.to_ascii_lowercase()))
    .collect();
  let mut out = HashSet::default();
  if !matched_pub_li.is_empty() {
    let mut all_tables = false;
    let mut wanted = HashSet::default();
    for pub_entry in matched_pub_li {
      all_tables |= pub_entry.all_table;
      for table_name in &pub_entry.table_name_li {
        wanted.insert(table_name.to_ascii_lowercase());
      }
    }
    if all_tables {
      return None;
    }
    for (oid, name, qualified) in &table_li {
      if wanted.contains(qualified) || wanted.contains(name) {
        out.insert(*oid);
      }
    }
    return Some(out);
  }
  for (oid, name, qualified) in &table_li {
    if requested.contains(qualified) || requested.contains(name) {
      out.insert(*oid);
    }
  }
  Some(out)
}

/// Resolves the publication OID of one CDC row key through the live directory.
fn event_pg_oid(dir: &OrgCatalog, org: OrgId, db: DatabaseId, key: &[u8]) -> Option<u32> {
  let event_key = parse_event_key(key)?;
  if let Some(table) =
    dir.table_by_phys_id(org, db, event_key.phys_table_id, event_key.scope_id)
  {
    return Some(table.meta.pg_oid);
  }
  if event_key.scope_id.is_some()
    && let Some(table) = dir.table_by_phys_id(org, db, event_key.phys_table_id, None)
  {
    return Some(table.meta.pg_oid);
  }
  None
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>, G: GcPd> EmbedReplBackend<B, S, G> {
  /// Recomputes the current publication table set of the bound stream.
  fn current_publication_oid_set(&self) -> Option<HashSet<u32>> {
    let name_li = self.pub_name_li.borrow();
    if name_li.is_empty() {
      return None;
    }
    let Some(dir) = &self.dir else {
      return Some(HashSet::default());
    };
    publication_oid_set(&dir.borrow(), self.org(), self.database(), &name_li)
  }

  /// Reads the truncate flags written by the DDL that swapped one table.
  async fn truncate_flags(&self, table_id: u64) -> Result<(bool, bool)> {
    let key = truncate_marker_key(self.org_id, self.db_id, table_id);
    let Some(raw) = self.get(&key).await? else {
      return Ok((false, false));
    };
    if raw.len() != 2 || raw[0] != 1 {
      return Ok((false, false));
    }
    Ok((raw[1] & 1 != 0, raw[1] & 2 != 0))
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>, G: GcPd> ReplBackend for EmbedReplBackend<B, S, G> {
  fn keyspace_id(&self) -> u32 {
    self.keyspace.id().get()
  }

  fn cluster_id(&self) -> u64 {
    self.backend.cluster_id()
  }

  async fn current_tso(&self) -> Result<u64> {
    self.current_tso().await
  }

  async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    // Read at `u64::MAX` so a lease check never allocates a fresh timestamp and
    // never advances the simulator's `resolved_ts` watermark.
    let value_li = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts: u64::MAX,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .map_err(backend)?;
    Ok(value_li.into_iter().next().flatten())
  }

  async fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
    self
      .catalog
      .put_raw(key, value, TimeoutBudget::empty())
      .await
      .map_err(backend)
  }

  async fn compare_and_put(&self, key: &[u8], expected: Option<&[u8]>, new: &[u8]) -> Result<bool> {
    // Replication coordination work is retried by the publisher worker, which
    // owns liveness and cancellation; the storage transaction must not be
    // silently capped by a statement-scale default deadline.
    let mut txn = SqlTxn::begin(
      self.backend.clone(),
      SqlTxnCfg::new()
        .optimistic()
        .with_budget(TimeoutBudget::empty()),
    )
    .await
    .map_err(backend)?;
    let current = txn.get(key).await.map_err(backend)?;
    if current.as_deref() != expected {
      txn.rollback().await.map_err(backend)?;
      return Ok(false);
    }
    txn.put(key, new).map_err(backend)?;
    match txn.commit().await {
      Ok(_) => Ok(true),
      // A concurrent writer won the CAS: report the lost race instead of a
      // backend error so the slot lease can be retried elsewhere.
      Err(AnydbStoreError::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(AnydbStoreError::Serialization(_)) => Ok(false),
      Err(err) => Err(backend(err)),
    }
  }

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self
      .catalog
      .delete_raw_li(&[key.to_vec()], TimeoutBudget::empty())
      .await
      .map_err(backend)
  }

  async fn poll(&mut self, checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    if self.cdc.borrow().is_none() || checkpoint_ts < self.cdc_checkpoint.get() {
      *self.cdc.borrow_mut() = Some(self.open_cdc(checkpoint_ts)?);
    }
    self.cdc_checkpoint.set(checkpoint_ts);
    let Some(mut feed) = FeedGuard::take(&self.cdc) else {
      return Ok(None);
    };
    // A real cluster feed parks until a change arrives. Racing it with the
    // configured idle window still yields an empty batch, so the walsender
    // keeps sending keepalives and renewing its slot lease on a quiet stream.
    let polled = match self.idle_poll {
      Some(delay) => match select(sleep(delay), feed.next()).await {
        Either::Left(()) => None,
        Either::Right(result) => Some(result.map_err(backend)?),
      },
      None => Some(feed.next().await.map_err(backend)?),
    };
    drop(feed);
    let Some(ready) = polled else {
      return Ok(Some(idle_batch(checkpoint_ts)));
    };
    let Some(change_batch) = ready else {
      // A feed body that reports "nothing ready" still yields the idle window
      // when one is configured.
      if let Some(delay) = self.idle_poll {
        sleep(delay).await;
        return Ok(Some(idle_batch(checkpoint_ts)));
      }
      return Ok(None);
    };
    let batch = into_change_batch(change_batch);
    if batch.resolved_ts > self.last_tso.get() {
      self.last_tso.set(batch.resolved_ts);
    }
    if batch.event_li.is_empty() {
      if let Some(delay) = self.idle_poll {
        sleep(delay).await;
        return Ok(Some(idle_batch(batch.resolved_ts)));
      }
      if batch.resolved_ts <= checkpoint_ts {
        return Ok(None);
      }
    }
    let pub_set = self.current_publication_oid_set();
    let mut event_li = Vec::with_capacity(batch.event_li.len());
    for event in batch.event_li {
      let published = match &pub_set {
        None => true,
        Some(oid_set) => self
          .dir
          .as_ref()
          .is_none_or(|dir| {
            event_pg_oid(&dir.borrow(), self.org(), self.database(), &event.key)
              .is_none_or(|oid| oid_set.contains(&oid))
          }),
      };
      if published {
        event_li.push(event);
      }
    }
    let mut meta_li = Vec::new();
    for event in &event_li {
      let table = if let Some(inv) = MetaStream::invalidation(event)
        && let Some(key) = inv.table_key()
        && key.org_id == self.org_id
        && key.db_id == self.db_id
        && let Some(dir) = &self.dir
      {
        dir.borrow().table_by_id(
          OrgId::new(key.org_id),
          DatabaseId::new(key.db_id),
          TableId::new(key.table_id),
        ).map(|table| (key.table_id, table.meta.clone()))
      } else if let Some((t_id, d_id, _, tbl_id)) = parse_obj_key(&event.key)
        && t_id == self.org_id
        && d_id == self.db_id
        && let Some(dir) = &self.dir
      {
        dir.borrow().table_by_id(
          OrgId::new(t_id),
          DatabaseId::new(d_id),
          TableId::new(tbl_id),
        ).map(|tbl| (tbl_id, tbl.meta.clone()))
      } else {
        None
      };
      let Some((table_id, meta)) = table else {
        continue;
      };
      let new_phys = meta.phys_table_id;
      let new_scope = meta.scope_id.map(|scope| scope.get());
      let previous = self.seen_table.insert(table_id, (new_phys, new_scope));
      let meta_event = match previous {
        Some((old_phys, old_scope))
          if old_phys != new_phys || old_scope != new_scope =>
        {
          let (cascade, restart_identity) = self.truncate_flags(table_id).await?;
          MetaEvent::Truncate {
            commit_ts: event.commit_ts,
            phys_table_id: new_phys,
            pg_oid: meta.pg_oid,
            old_scope_id: old_scope,
            new_scope_id: new_scope,
            cascade,
            restart_identity,
          }
        }
        _ => MetaEvent::Relation {
          commit_ts: event.commit_ts,
          phys_table_id: new_phys,
          scope_id: new_scope,
        },
      };
      let published = pub_set
        .as_ref()
        .is_none_or(|oid_set| oid_set.contains(&meta.pg_oid));
      if published {
        meta_li.push(meta_event);
      }
    }
    Ok(Some(ChangeBatch {
      event_li,
      meta_li,
      resolved_ts: batch.resolved_ts,
    }))
  }

  async fn write_atomic(
    &self,
    guard_li: &[(Vec<u8>, Option<Vec<u8>>)],
    write_li: &[ReplWrite],
  ) -> Result<bool> {
    // Same as `compare_and_put`: the worker bounds the retry, so the atomic
    // apply must not inherit the default transaction deadline.
    let mut txn = SqlTxn::begin(
      self.backend.clone(),
      SqlTxnCfg::new()
        .optimistic()
        .with_budget(TimeoutBudget::empty()),
    )
    .await
    .map_err(backend)?;
    for (key, expected) in guard_li {
      let current = txn.get(key).await.map_err(backend)?;
      if current.as_ref() != expected.as_ref() {
        txn.rollback().await.map_err(backend)?;
        return Ok(false);
      }
    }
    for write in write_li {
      match write {
        ReplWrite::Put { key, value } => txn.put(key, value).map_err(backend)?,
        ReplWrite::Delete { key } => txn.delete(key).map_err(backend)?,
      }
    }
    match txn.commit().await {
      Ok(_) => Ok(true),
      // A concurrent writer won the optimistic check: report the lost race as
      // `false` so the caller retries instead of surfacing a backend error.
      Err(AnydbStoreError::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(AnydbStoreError::Serialization(_)) => Ok(false),
      Err(err) => Err(backend(err)),
    }
  }

  async fn table(&self, phys_table_id: i64, scope_id: Option<u64>) -> Result<Option<TableMeta>> {
    let Some(dir) = &self.dir else {
      return Ok(None);
    };
    Ok(
      dir
        .borrow()
        .table_by_phys_id(self.org(), self.database(), phys_table_id, scope_id)
        .map(|table| table.meta.clone()),
    )
  }

  async fn schema_name(&self, schema_id: u64) -> Result<String> {
    if schema_id == DEFAULT_SCHEMA_ID.get() {
      return Ok(String::from("public"));
    }
    let Some(dir) = &self.dir else {
      return Ok(String::from("public"));
    };
    let dir = dir.borrow();
    Ok(
      dir
        .schema_by_id(self.org(), self.database(), SchemaId::new(schema_id))
        .map_or_else(String::new, |schema| schema.name.as_str().to_owned()),
    )
  }

  async fn update_service_safe_point(
    &self,
    service_id: &str,
    safe_point: u64,
    ttl: i64,
  ) -> Result<()> {
    let keyspace_id = self.keyspace.id().get();
    set_gc_barrier(self.gc.as_ref(), keyspace_id, service_id, safe_point, ttl)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  }

  async fn delete_service_safe_point(&self, service_id: &str) -> Result<()> {
    let keyspace_id = self.keyspace.id().get();
    delete_gc_barrier(self.gc.as_ref(), keyspace_id, service_id)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    // The live publication set is applied to every polled batch, so the sink
    // must not freeze a static OID list at stream start.
    Ok(None)
  }

  async fn set_publication_name_li(&mut self, name_li: &[String]) -> Result<()> {
    *self.pub_name_li.borrow_mut() = name_li.to_vec();
    // Capture the descriptors that already exist when the stream starts so a
    // later truncate is recognized as an identity swap instead of a new table.
    if self.seen_table.is_empty()
      && let Some(dir) = &self.dir
    {
      let dir = dir.borrow();
      for (_, table) in dir.table_li(self.org(), self.database()) {
        self.seen_table.insert(
          table.meta.table_id.get(),
          (
            table.meta.phys_table_id,
            table.meta.scope_id.map(|scope| scope.get()),
          ),
        );
      }
    }
    Ok(())
  }
}

fn backend(err: impl Display) -> Error {
  Error::Backend(err.to_string())
}
