//! Static PostgreSQL engine module registration.
//!
//! Every type below is a real protocol implementation: the org auth plane,
//! the owned inbound applier, the `pgoutput` sink, and the wire server that
//! drives the embedded session. The descriptor performs no dispatch at runtime,
//! so `app/embed` can register the module without a single placeholder.

use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi;
use anydb_pg_repl::{PgOwnedReplSource, PgReplService, PgReplSink};
use anydb_pg_server::PgHandler;

use crate::{
  EmbedReplBackend, EmbedSqlSession, PgOrgAuth, TikvOpener, cluster::EmbedClusterHook,
  repl_sub::EmbedInboundSink,
};

/// Statically registered PostgreSQL module.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgModule;

impl EngineModuleSpi for PgModule {
  const KIND: EngineKind = EngineKind::Pg;
  type Auth = PgOrgAuth;
  type ReplSource = PgOwnedReplSource<EmbedInboundSink>;
  type ReplSink = PgReplSink<EmbedReplBackend>;
  type Server = PgHandler<
    EmbedSqlSession,
    PgReplService<EmbedReplBackend>,
    PgOrgAuth,
    EmbedClusterHook,
    TikvOpener,
  >;
}
