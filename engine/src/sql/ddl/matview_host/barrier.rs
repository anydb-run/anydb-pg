//! GC barrier keeping materialized-view refresh snapshots alive.

use std::{
  cell::Cell,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, KeyspaceSlot, Tso};
use anydb_cdc::SafePointRegistration;
use anydb_ddl::{Error as DdlError, Result as DdlResult};
use anydb_kv::KvClient;

use crate::engine::EngineCtx;

/// GC safe-point TTL pinning history while a concurrent refresh scans.
const MATVIEW_GC_BARRIER_TTL_S: i64 = 600;
/// Age at which a long-running concurrent refresh renews its GC barrier.
const MATVIEW_GC_BARRIER_RENEW_SEC: u64 = 300;
/// PD GC barrier protecting the snapshot timestamps of one refresh.
pub(super) struct RefreshGcBarrier {
  reg: SafePointRegistration,
  ts: Tso,
  last: Cell<Instant>,
}
impl RefreshGcBarrier {
  pub(super) async fn arm<B: KvClient>(
    engine: &EngineCtx<B>,
    ts: u64,
    view: u32,
  ) -> DdlResult<Self> {
    let reg = SafePointRegistration::new(
      engine.kv_backend().keyspace(),
      KeyspaceSlot::Engine(EngineKind::Pg),
      u64::from(view),
      ts,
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

  pub(super) async fn renew_if_due<B: KvClient>(&self, engine: &EngineCtx<B>) -> DdlResult<()> {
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
  pub(super) async fn release<B: KvClient>(self, engine: &EngineCtx<B>) -> DdlResult<()> {
    let pd = engine.index_pd();
    self
      .reg
      .release(&pd)
      .await
      .map_err(|err| DdlError::HostMsg(err.to_string()))?;
    Ok(())
  }
}
