//! Engine-local ordered CDC feed, invalidation projection, and GC barriers.
//!
//! Delegates the feed poller to [`anydb_cdc`] and control-plane range/GC logic
//! to [`anydb_ddl`], preserving typed [`crate::Result`] signatures.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::Tso;
pub use anydb_cdc::{BackgroundCdcFeed, CdcFeedSpi, RuntimeCdcFeed};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_ddl::{GcRun, SafePointPlane};
pub use anydb_ddl::{
  append_global_name_route_ranges, coalesce_batch_invalidation_li, sys_control_cfg, sys_meta_cfg,
};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_type::KeyspaceCodec;
use hio_sync::Notify;

use crate::error::{Error, Result};

/// Mutable queue of catalog rows awaiting safe-point destruction.
pub(crate) type CatalogGcQueue = anydb_ddl::CatalogGcQueue;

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
  Ok(anydb_ddl::advance_gc(slot, keyspace, safe_point, backend, run).await?)
}

/// Installs or renews one keyspace-namespaced GC barrier.
pub fn set_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
  safe_point: Tso,
  ttl_s: i64,
) -> Result<Tso> {
  Ok(anydb_ddl::set_gc_barrier(
    plane,
    keyspace_id,
    service_id,
    safe_point,
    ttl_s,
  )?)
}

/// Removes one keyspace-namespaced GC barrier and returns the remaining floor.
pub fn delete_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
) -> Result<Option<Tso>> {
  Ok(anydb_ddl::delete_gc_barrier(
    plane,
    keyspace_id,
    service_id,
  )?)
}
