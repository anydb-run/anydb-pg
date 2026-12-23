//! Engine-local ordered CDC feed, invalidation projection, and GC barriers.
//!
//! Replaces `anydb_runtime::runtime` inside `db/pg/engine` so PostgreSQL stays
//! decoupled from shared runtime assemblies and never depends on `anydb_org`.

use core::{
  cell::RefCell,
  future::{Future, ready},
  mem::take,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso};
use anydb_catalog::{
  CatalogInvalidation, META_STREAM_END, MetaStream, SYS_ADVISORY_LOCK, SYS_AUTOID,
  SYS_CANCEL_SIGNAL, SYS_META_DB, SYS_NODE_LEASE, is_advisory_key, is_system_key, parse_autoid_key,
  table_boundary, table_id_of,
};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, CdcPipeline, Error as AnydbCdcError, InvalidationKey, PipelineCfg,
};
use anydb_ddl::{GcQueue, GcRun, SafePointPlane};
use anydb_rel_sys::TenantRow;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_rel::{RelRow, SpiRowCodec, StaticTable};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  EngineId, EngineMask, KeyspaceCodec, KeyspaceSlot, RowCodec, RowRef, RowScratch,
};
use hio::{Either, JoinHandle, select, spawn_local, yield_now};
use hio_chan::{MAsyncRx, mpmc};
use hio_exec::sleep;
use hio_sync::{AbortSource, Notify};
use ihash::HashMap;

use crate::error::{Error, Result};

/// Depth of the poller-to-Infra ring.
const CDC_READY_CAP: usize = 4;

type CdcReady = anydb_cdc::Result<CdcChangeBatch>;
type KeyRange = (Vec<u8>, Vec<u8>);

/// Mutable queue of catalog rows awaiting safe-point destruction.
pub(crate) type CatalogGcQueue = GcQueue;

/// Static contract of one ordered CDC feed.
pub trait CdcFeedSpi {
  /// Waits for the next ordered batch, or `None` when a feed has nothing ready.
  fn next(&mut self) -> impl Future<Output = anydb_cdc::Result<Option<CdcChangeBatch>>>;

  /// Cancels the feed and releases its background resources.
  fn abort(&mut self);
}

/// Static constructor of one CDC feed body over a concrete storage backend.
pub trait CdcOpen<B: KvStore>: CdcFeedSpi + Sized {
  /// Opens the feed over one resolved keyspace view.
  fn open(store: &B, keyspace: &KeyspaceCodec, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<Self>>;

  /// Opens the feed with a caller-owned readiness notification.
  fn open_with_wake(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
    wake: Rc<Notify>,
  ) -> Result<RuntimeCdcFeed<Self>> {
    let _ = wake;
    Self::open(store, keyspace, cfg)
  }
}

/// Reopens one terminal ordered feed from its last consumed checkpoint.
pub fn reopen_feed<B: KvStore, S: CdcOpen<B>>(
  label: &str,
  store: &B,
  keyspace: &KeyspaceCodec,
  cfg: PipelineCfg,
) -> Result<RuntimeCdcFeed<S>> {
  log::warn!(
    "anydb: {label} CDC feed rebuilding from checkpoint {}",
    cfg.start_ts.get()
  );
  S::open(store, keyspace, cfg)
}

/// Persistent ordered CDC feed consumed by the PG engine.
pub struct RuntimeCdcFeed<S: CdcFeedSpi = BackgroundCdcFeed> {
  inner: S,
}

impl<S: CdcFeedSpi> RuntimeCdcFeed<S> {
  /// Wraps one already built feed body.
  #[must_use]
  pub const fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Waits for the next ordered batch.
  pub async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.inner.next().await
  }

  /// Cancels the feed and stops its background poller.
  pub fn abort(&mut self) {
    self.inner.abort();
  }
}

/// Background CDC poller and its ready-result ring over any [`CdcSource`].
pub struct BackgroundCdcFeed {
  abort: Rc<AbortSource>,
  rx: MAsyncRx<mpmc::Ring<CdcReady>>,
  wake: Rc<Notify>,
  poll_req: Rc<Notify>,
  task: Option<JoinHandle<()>>,
}

impl<B: KvStore + CdcSource + Clone + 'static> CdcOpen<B> for BackgroundCdcFeed {
  fn open(store: &B, keyspace: &KeyspaceCodec, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self::from_source(
      store.clone(),
      keyspace.clone(),
      cfg,
    )))
  }

  fn open_with_wake(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
    wake: Rc<Notify>,
  ) -> Result<RuntimeCdcFeed<Self>> {
    let pipeline = CdcPipeline::new(store.clone(), keyspace.clone(), cfg);
    Ok(RuntimeCdcFeed::new(Self::from_pipeline_ready_only(
      pipeline, wake,
    )))
  }
}

impl BackgroundCdcFeed {
  /// Spawns a background poller from one [`CdcSource`] and keyspace codec.
  #[must_use]
  pub fn from_source<S: CdcSource + 'static>(
    source: S,
    keyspace: KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> Self {
    Self::from_pipeline(CdcPipeline::new(source, keyspace, cfg))
  }

  /// Wraps one already built pipeline behind the background poller.
  #[must_use]
  pub fn from_pipeline<S: CdcSource + 'static>(pipeline: CdcPipeline<S>) -> Self {
    spawn_feed(pipeline, Rc::new(Notify::new()), false)
  }

  /// Wraps one pipeline that only wakes its caller for row-bearing batches.
  #[must_use]
  pub fn from_pipeline_ready_only<S: CdcSource + 'static>(
    pipeline: CdcPipeline<S>,
    wake: Rc<Notify>,
  ) -> Self {
    spawn_feed(pipeline, wake, true)
  }

  /// The readiness signal fired after every ready-ring send.
  #[must_use]
  pub fn ready_wake(&self) -> Rc<Notify> {
    Rc::clone(&self.wake)
  }
}

impl Drop for BackgroundCdcFeed {
  fn drop(&mut self) {
    self.abort.abort();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

impl CdcFeedSpi for BackgroundCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if self.abort.is_aborted() {
      return Err(AnydbCdcError::Aborted);
    }
    self.poll_req.notify_one();
    match select(self.rx.recv(), self.abort.aborted()).await {
      Either::Left(Ok(Ok(batch))) => Ok(Some(batch)),
      Either::Left(Ok(Err(err))) => Err(err),
      Either::Left(Err(_)) | Either::Right(()) => Err(AnydbCdcError::Aborted),
    }
  }

  fn abort(&mut self) {
    self.abort.abort();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

fn spawn_feed<S: CdcSource + 'static>(
  pipeline: CdcPipeline<S>,
  wake: Rc<Notify>,
  ready_only: bool,
) -> BackgroundCdcFeed {
  let abort = Rc::new(AbortSource::new());
  let token = abort.token();
  let (tx, rx) = mpmc::bounded_async(CDC_READY_CAP);
  let task_wake = Rc::clone(&wake);
  let poll_req = Rc::new(Notify::new());
  let task_poll_req = Rc::clone(&poll_req);
  let task = spawn_local(async move {
    let mut pipeline = pipeline;
    let mut empty_streak = 0_u32;
    let mut poll_requested = false;
    loop {
      if !ready_only {
        match select(task_poll_req.notified(), token.aborted()).await {
          Either::Left(()) => {}
          Either::Right(()) => {
            pipeline.abort();
            break;
          }
        }
      } else if !poll_requested {
        match select(task_poll_req.notified(), ready(())).await {
          Either::Left(()) => poll_requested = true,
          Either::Right(()) => {}
        }
      }
      let result = match select(pipeline.poll(), token.aborted()).await {
        Either::Left(result) => result,
        Either::Right(()) => {
          pipeline.abort();
          break;
        }
      };
      if ready_only && matches!(&result, Ok(batch) if batch.is_empty()) {
        let was_requested = poll_requested
          || matches!(
            select(task_poll_req.notified(), ready(())).await,
            Either::Left(())
          );
        if was_requested {
          poll_requested = false;
          empty_streak = 0;
          match select(tx.send(result), token.aborted()).await {
            Either::Left(Ok(())) => continue,
            Either::Left(Err(_)) | Either::Right(()) => {
              pipeline.abort();
              break;
            }
          }
        }
        // Yield immediately for the first few idle polls so freshly committed
        // rows are observed without a 1ms timer stall, then back off briefly so
        // in-memory CDC sources cannot starve the cooperative core runtime while
        // still waking immediately when `next()` requests a poll.
        empty_streak = empty_streak.saturating_add(1);
        let paused = if empty_streak < 8 {
          match select(yield_now(), token.aborted()).await {
            Either::Left(()) => Either::Left(()),
            Either::Right(()) => Either::Right(()),
          }
        } else {
          match select(
            sleep(Duration::from_millis(1)),
            select(task_poll_req.notified(), token.aborted()),
          )
          .await
          {
            Either::Left(()) => Either::Left(()),
            Either::Right(Either::Left(())) => {
              poll_requested = true;
              Either::Left(())
            }
            Either::Right(Either::Right(())) => Either::Right(()),
          }
        };
        match paused {
          Either::Left(()) => continue,
          Either::Right(()) => {
            pipeline.abort();
            break;
          }
        }
      }
      poll_requested = false;
      empty_streak = 0;
      let terminal = result.is_err();
      match select(tx.send(result), token.aborted()).await {
        Either::Left(Ok(())) => task_wake.notify_one(),
        Either::Left(Err(_)) | Either::Right(()) => {
          pipeline.abort();
          break;
        }
      }
      if terminal {
        pipeline.abort();
        break;
      }
    }
  });
  BackgroundCdcFeed {
    abort,
    rx,
    wake,
    poll_req,
    task: Some(task),
  }
}

/// Checks if a physical `anydb_rel_sys` row key belongs to tenant or auth control tables.
fn rel_table_id_from_key(key: &[u8]) -> Option<(Option<u64>, u64)> {
  match key.first().copied() {
    Some(b's') => {
      let shard_len = usize::from(*key.get(1)?);
      let table_start = 2usize.checked_add(shard_len)?;
      let shard = key.get(2..table_start)?;
      let tid = if shard.len() == 8 {
        let arr: [u8; 8] = shard.try_into().ok()?;
        Some(u64::from_be_bytes(arr))
      } else {
        None
      };
      let table_bytes: [u8; 8] = key
        .get(table_start..table_start.checked_add(8)?)?
        .try_into()
        .ok()?;
      Some((tid, u64::from_be_bytes(table_bytes)))
    }
    Some(b't') => {
      let table_bytes: [u8; 8] = key.get(1..9)?.try_into().ok()?;
      Some((None, u64::from_be_bytes(table_bytes)))
    }
    _ => None,
  }
}

/// Stable FNV-1a 64-bit hash for tenant routing / name invalidation keys.
fn fnv1a_64(bytes: &[u8]) -> u64 {
  let mut hash = 0xcbf2_9ce4_8422_2325_u64;
  for &byte in bytes {
    hash ^= u64::from(byte);
    hash = hash.wrapping_mul(0x0100_0000_01b3);
  }
  hash
}

fn decode_tenant_revokes(raw: &[u8]) -> bool {
  let mut scratch = RowScratch::new();
  let Ok(decoded) = SpiRowCodec.decode_row(TenantRow::SCHEMA.col_li, raw, &[], &mut scratch) else {
    return true;
  };
  let mut col_id_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    col_id_li.push(col_id);
    datum_li.push(datum);
  }
  let row_ref = RowRef::new(&col_id_li, &datum_li);
  TenantRow::decode(&row_ref).map_or(true, |row| {
    row.suspended || !EngineMask::from_raw(row.engine_mask).contains(EngineId::PG)
  })
}

/// Projects one committed change onto every cache family it invalidates.
pub(crate) fn push_change_invalidation_li(change: &CdcChange, out_li: &mut Vec<InvalidationKey>) {
  let key = change.key.as_slice();
  if let Some((tenant_opt, rel_table_id)) = rel_table_id_from_key(key) {
    let tid = sys_table_id::TENANT.get();
    if rel_table_id == tid
      || rel_table_id == sys_table_id::PRINCIPAL.get()
      || rel_table_id == sys_table_id::CREDENTIAL.get()
      || rel_table_id == sys_table_id::RESOURCE.get()
      || rel_table_id == sys_table_id::GRANT.get()
      || rel_table_id == sys_table_id::PRINCIPAL_PG.get()
      || rel_table_id == sys_table_id::PRINCIPAL_MEMBER.get()
      || rel_table_id == sys_table_id::DATABASE_EXT.get()
      || rel_table_id == sys_table_id::TENANT_CHILD.get()
      || rel_table_id == sys_table_id::GLOBAL_ROUTE.get()
      || rel_table_id == sys_table_id::GLOBAL_NAME.get()
    {
      if rel_table_id == sys_table_id::TENANT_CHILD.get()
        || rel_table_id == sys_table_id::GLOBAL_ROUTE.get()
        || rel_table_id == sys_table_id::GLOBAL_NAME.get()
      {
        out_li.push(InvalidationKey::OrgName {
          name_hash: fnv1a_64(key),
        });
      }
      if let Some(raw_tid) = tenant_opt {
        let tenant = OrgId::new(raw_tid);
        if rel_table_id == tid {
          let revokes = match change.value.as_deref() {
            None => true,
            Some(raw) => decode_tenant_revokes(raw),
          };
          if revokes {
            out_li.push(InvalidationKey::OrgRevoked {
              org_id: tenant,
              engine: EngineId::PG,
            });
          } else {
            out_li.push(InvalidationKey::Org { org_id: tenant });
          }
          out_li.push(InvalidationKey::OrgName { name_hash: raw_tid });
        } else {
          out_li.push(InvalidationKey::Org { org_id: tenant });
        }
      } else if rel_table_id != sys_table_id::GLOBAL_ROUTE.get()
        && rel_table_id != sys_table_id::GLOBAL_NAME.get()
      {
        out_li.push(InvalidationKey::All);
      }
      return;
    }
  }
  if !is_system_key(key) {
    return;
  }
  if is_advisory_key(key) {
    if change.value.is_none() {
      out_li.push(InvalidationKey::Advisory);
    }
    return;
  }
  if let Some(parsed) = parse_autoid_key(key) {
    let watermark = change
      .value
      .as_deref()
      .and_then(|raw| <[u8; 8]>::try_from(raw).ok())
      .map(i64::from_be_bytes);
    out_li.push(InvalidationKey::AutoId {
      org_id: OrgId::new(parsed.org_id),
      db_id: DatabaseId::new(parsed.db_id),
      kind: parsed.kind,
      object_id: parsed.object_id,
      sub_id: parsed.sub_id,
      watermark,
    });
    return;
  }
  let value = change.value.as_deref().unwrap_or(&[]);
  if let Some(msg) = MetaStream::invalidation_of(key, value) {
    let invalidation = if change.value.is_none()
      && table_id_of(key) == Some(SYS_META_DB)
      && let CatalogInvalidation::Database { org_id, db_id } = msg
    {
      InvalidationKey::DatabaseDropped {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
      }
    } else {
      catalog_key(msg)
    };
    out_li.push(invalidation);
  }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum CoalesceSlot {
  Exact(InvalidationKey),
  Table(OrgId, DatabaseId, SchemaId, TableId),
}

/// Coalesces one CDC batch into unique invalidations while preserving emit order.
pub fn coalesce_batch_invalidation_li(
  change_li: &[CdcChange],
  out_li: &mut Vec<(InvalidationKey, Tso)>,
) {
  out_li.clear();
  if change_li.is_empty() {
    return;
  }
  let mut slot_map: HashMap<CoalesceSlot, usize> = HashMap::default();
  let mut scratch: Vec<InvalidationKey> = Vec::new();
  for change in change_li.iter().rev() {
    scratch.clear();
    push_change_invalidation_li(change, &mut scratch);
    for &key in scratch.iter().rev() {
      match key {
        InvalidationKey::Table {
          org_id,
          db_id,
          schema_id,
          table_id,
          new_epoch,
        } => {
          let slot = CoalesceSlot::Table(org_id, db_id, schema_id, table_id);
          if let Some(&idx) = slot_map.get(&slot) {
            if let InvalidationKey::Table {
              new_epoch: prev_epoch,
              ..
            } = &mut out_li[idx].0
            {
              *prev_epoch = (*prev_epoch).max(new_epoch);
            }
          } else {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            slot_map.insert(slot, idx);
          }
        }
        _ => {
          let slot = CoalesceSlot::Exact(key);
          slot_map.entry(slot).or_insert_with(|| {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            idx
          });
        }
      }
    }
  }
  out_li.reverse();
}

fn catalog_key(msg: CatalogInvalidation) -> InvalidationKey {
  match msg {
    CatalogInvalidation::All { .. } => InvalidationKey::All,
    CatalogInvalidation::Table {
      org_id,
      db_id,
      schema_id,
      table_id,
      new_epoch,
    } => InvalidationKey::Table {
      org_id: OrgId::new(org_id),
      db_id: DatabaseId::new(db_id),
      schema_id: SchemaId::new(schema_id),
      table_id: TableId::new(table_id),
      new_epoch,
    },
    CatalogInvalidation::Schema {
      org_id,
      db_id,
      schema_id,
    } => InvalidationKey::Schema {
      org_id: OrgId::new(org_id),
      db_id: DatabaseId::new(db_id),
      schema_id: SchemaId::new(schema_id),
    },
    CatalogInvalidation::Database { org_id, db_id } => InvalidationKey::Database {
      org_id: OrgId::new(org_id),
      db_id: DatabaseId::new(db_id),
    },
    CatalogInvalidation::Org { org_id } => InvalidationKey::Org {
      org_id: OrgId::new(org_id),
    },
  }
}

pub(crate) fn sys_meta_range() -> [KeyRange; 5] {
  [
    (table_boundary(SYS_META_DB), table_boundary(META_STREAM_END)),
    (
      table_boundary(SYS_NODE_LEASE),
      table_boundary(SYS_NODE_LEASE.saturating_add(1)),
    ),
    (
      table_boundary(SYS_ADVISORY_LOCK),
      table_boundary(SYS_ADVISORY_LOCK.saturating_add(1)),
    ),
    (
      table_boundary(SYS_CANCEL_SIGNAL),
      table_boundary(SYS_CANCEL_SIGNAL.saturating_add(1)),
    ),
    (
      table_boundary(SYS_AUTOID),
      table_boundary(SYS_AUTOID.saturating_add(1)),
    ),
  ]
}

/// Builds the control-plane subscription configuration.
#[must_use]
pub fn sys_meta_cfg(start_ts: Tso) -> PipelineCfg {
  let mut cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, start_ts);
  cfg.old_value = false;
  cfg.filter_loop = false;
  for (start, end) in sys_meta_range() {
    cfg = cfg.with_key_range(start, end);
  }
  cfg
}

struct QueueGuard<'a> {
  slot: &'a RefCell<CatalogGcQueue>,
  queue: CatalogGcQueue,
}

impl<'a> QueueGuard<'a> {
  fn take(slot: &'a RefCell<CatalogGcQueue>) -> Self {
    Self {
      slot,
      queue: take(&mut *slot.borrow_mut()),
    }
  }
}

impl Drop for QueueGuard<'_> {
  fn drop(&mut self) {
    *self.slot.borrow_mut() = take(&mut self.queue);
  }
}

/// Advances the safe point of `keyspace` and drains eligible GC tasks.
pub async fn advance_gc<P: SafePointPlane, B: KvStore>(
  slot: &RefCell<CatalogGcQueue>,
  keyspace: &KeyspaceCodec,
  safe_point: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(Error::config("gc ttl must be positive"));
  }
  let mut guard = QueueGuard::take(slot);
  Ok(
    guard
      .queue
      .advance_and_drain(keyspace, safe_point, backend, run)
      .await?,
  )
}

/// Installs or renews one keyspace-namespaced GC barrier.
pub fn set_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
  safe_point: Tso,
  ttl_s: i64,
) -> Result<Tso> {
  let installed = plane.set_barrier(
    keyspace_id,
    service_id,
    safe_point.get(),
    ttl_s,
    Instant::now(),
  )?;
  Ok(Tso::new(installed))
}

/// Removes one keyspace-namespaced GC barrier and returns the remaining floor.
pub fn delete_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
) -> Result<Option<Tso>> {
  let floor = plane.delete_barrier(keyspace_id, service_id, Instant::now())?;
  Ok(floor.map(Tso::new))
}
