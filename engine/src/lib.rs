//! PostgreSQL 19 embedded engine.
//!
//! The crate owns the PostgreSQL-specific half of an in-process server:
//! catalog persistence, org catalogs, sessions, DDL and DML, routines, tier-2
//! state, logical replication and the plugin extension host. The protocol
//! server (`anydb_pg_server`) drives it through the static
//! `anydb_engine_spi` contracts, and the protocol-neutral handles come from
//! [`anydb_runtime`].
//!
//! ```text
//! db/pg/server ── SqlSessionSpi / ReplHandlerSpi ──► EmbedSqlSession
//!                                                         │
//!                                     anydb_pg_engine ────┤
//!                                                         │
//!                              anydb_runtime ─► engine/catalog, kv_spi
//! ```

pub mod auth;
mod catalog_store;
#[doc(hidden)]
pub use catalog_store::wire_for_test as catalog_wire_for_test;
pub mod cluster;
pub mod engine;
pub mod instance;
mod module;
mod opener;
pub mod partition_host;
pub(crate) mod pl_host;
pub mod plugin_host;
pub(crate) mod plugin_txn;
pub mod repl;
pub mod repl_sub;
pub mod sql;
pub mod tier2;

pub use auth::{EmbedOrgPlane, EmbedOrgStore, PgOrgAuth, auth_diag, session_identity};
pub use cluster::RevokeStatus;
pub use engine::{EngineCtx, MetadataCacheStats, OrgCatalog, PendingKvStore, RuntimeInvalidation};
pub use instance::{
  AnyDbBuilder, AnyDbInstance, CoreBoot, CoreRole, CoreSpec, SessionHandle, TopologyRuntime,
  WorkerReq, own_output, run_topology, run_topology_with_boot, run_topology_with_plugin_set,
};
pub use module::PgModule;
pub use opener::KvOpener;
pub use repl::EmbedReplBackend;
pub use repl_sub::{ConnInfoSpec, EmbedInboundSink, InboundSinkStorage, parse_conninfo};
pub use sql::{EmbedSqlSession, EmbedTable, QueryOutcome};
