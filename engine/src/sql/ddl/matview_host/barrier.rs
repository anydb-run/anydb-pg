//! GC barrier keeping materialized-view refresh snapshots alive.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::Tso;
use anydb_cdc::SafePointRegistration;
use anydb_ddl::{Error as DdlError, Result as DdlResult, SafePointPlane, SafePointSet};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{EngineId, KeyspaceSlot};

use crate::engine::EngineCtx;

/// GC safe-point TTL pinning history while a concurrent refresh scans.
const MATVIEW_GC_BARRIER_TTL_S: i64 = 600;
/// Age at which a long-running concurrent refresh renews its GC barrier.
const MATVIEW_GC_BARRIER_RENEW_SEC: u64 = 300;
/// Safe-point barrier protecting the snapshot timestamps of one refresh.
pub(super) struct RefreshGcBarrier {
  reg: SafePointRegistration,
  safe_point: Rc<SafePointSet>,
  ts: Tso,
  last: Cell<Instant>,
}
impl RefreshGcBarrier {
  pub(super) async fn arm<B: KvStore + Clone + 'static>(
    engine: &EngineCtx<B>,
    ts: u64,
    view: u32,
  ) -> DdlResult<Self> {
    let reg = SafePointRegistration::new(
      &engine.store.keyspace,
      KeyspaceSlot::Engine(EngineId::PG),
      u64::from(view),
      ts,
    );
    let safe_point = Rc::clone(&engine.runtime.safe_point);
    safe_point
      .set_barrier(
        reg.keyspace_id(),
        reg.service_id(),
        ts,
        MATVIEW_GC_BARRIER_TTL_S,
        Instant::now(),
      )
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    Ok(Self {
      reg,
      safe_point,
      ts: Tso::new(ts),
      last: Cell::new(Instant::now()),
    })
  }

  pub(super) async fn renew_if_due<B: KvStore + Clone + 'static>(
    &self,
    _engine: &EngineCtx<B>,
  ) -> DdlResult<()> {
    if self.last.get().elapsed() < Duration::from_secs(MATVIEW_GC_BARRIER_RENEW_SEC) {
      return Ok(());
    }
    self
      .safe_point
      .set_barrier(
        self.reg.keyspace_id(),
        self.reg.service_id(),
        self.ts.get(),
        MATVIEW_GC_BARRIER_TTL_S,
        Instant::now(),
      )
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    self.last.set(Instant::now());
    Ok(())
  }
  pub(super) async fn release<B: KvStore + Clone + 'static>(
    self,
    _engine: &EngineCtx<B>,
  ) -> DdlResult<()> {
    self
      .safe_point
      .delete_barrier(
        self.reg.keyspace_id(),
        self.reg.service_id(),
        Instant::now(),
      )
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    Ok(())
  }
}
