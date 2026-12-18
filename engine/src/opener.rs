//! Session and replication opener of one PostgreSQL worker core.

use core::{marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_engine_spi::SessionIdentity;
use anydb_kv::{GcPd, KvClient, PdClient, TiKvClient};
use anydb_pg_proto::PgResult;
use anydb_pg_repl::{PgReplService, ReplConfig};
use anydb_pg_server::SessionOpenSpi;
use anydb_runtime::{
  Error, Result,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed},
};

use crate::{EmbedReplBackend, EmbedSqlSession, EngineCtx};

/// Opens the engine-side session and replication handles of accepted logins.
///
/// The backend, the CDC feed body and the GC source are static generics with
/// production defaults, so a boot path keeps [`TikvOpener::new`] while an
/// injected assembly names its own CDC feed body and GC source through
/// [`TikvOpener::with_gc`].
pub struct TikvOpener<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed, G: GcPd = PdClient> {
  engine: Rc<EngineCtx<B>>,
  gc: Rc<G>,
  /// Static CDC feed body opened for this replica stream.
  cdc: PhantomData<S>,
}

impl<B: KvClient> TikvOpener<B, GrpcFeed, PdClient> {
  /// Binds the opener to one core's engine and its production ports.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when the engine exposes no GC
  /// control-plane source, because every replication stream must protect its
  /// slot with a safe point.
  pub fn new(engine: Rc<EngineCtx<B>>) -> Result<Self> {
    let gc = engine.runtime.gc.clone().ok_or_else(|| {
      Error::Config(Box::new(String::from(
        "the engine exposes no GC source for replication barriers",
      )))
    })?;
    Ok(Self::with_gc(engine, gc))
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> TikvOpener<B, S, G> {
  /// Binds the opener to an explicit GC source.
  #[must_use]
  pub fn with_gc(engine: Rc<EngineCtx<B>>, gc: Rc<G>) -> Self {
    Self {
      engine,
      gc,
      cdc: PhantomData,
    }
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B> + 'static, G: GcPd + 'static> TikvOpener<B, S, G> {
  /// Opens one embedded session, fail-closed on missing database access.
  ///
  /// # Errors
  ///
  /// Returns the session access validation failure.
  pub async fn open_session(
    &self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<EmbedSqlSession<B>> {
    let admitted = self
      .engine
      .validate_session_access(auth, false, TimeoutBudget::empty())
      .await?;
    Ok(
      EmbedSqlSession::admitted(Rc::clone(&self.engine), auth.clone(), admitted)
        .with_bypass_rls(bypass_rls),
    )
  }

  /// Opens one replication stream handle, fail-closed on missing access.
  ///
  /// # Errors
  ///
  /// Returns the replication access validation failure.
  pub async fn open_repl(
    &self,
    auth: &SessionIdentity,
  ) -> PgResult<PgReplService<EmbedReplBackend<B, S, G>>> {
    self
      .engine
      .validate_session_access(auth, true, TimeoutBudget::empty())
      .await?;
    let cfg = ReplConfig::new(auth.org_id, auth.db_id, auth.db_name.as_str());
    // The feed itself parks until a change arrives, so the idle window only
    // bounds how long one `poll` waits before returning a keepalive batch. Waking
    // at the keepalive cadence instead of a fixed 10ms tick removes the busy
    // poll while still refreshing the slot lease and `wal_sender_timeout`.
    let idle = Duration::from_millis((cfg.lease_ttl_ms / 3).max(1));
    let backend = self
      .engine
      .repl_backend_with::<S, G>(auth.org_id.get(), auth.db_id.get(), Rc::clone(&self.gc))
      .with_idle_poll(idle);
    Ok(PgReplService::new(backend, cfg))
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B> + 'static, G: GcPd + 'static> SessionOpenSpi
  for TikvOpener<B, S, G>
{
  type Session = EmbedSqlSession<B>;
  type Repl = PgReplService<EmbedReplBackend<B, S, G>>;

  async fn open_session(
    &self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    TikvOpener::open_session(self, auth, bypass_rls).await
  }

  async fn open_repl(&self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    TikvOpener::open_repl(self, auth).await
  }
}
