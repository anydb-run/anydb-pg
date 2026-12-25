//! PostgreSQL 19 embedded engine.
//!
//! The crate owns the PostgreSQL-specific half of an in-process server:
//! catalog persistence, org catalogs, sessions, DDL and DML, routines, tier-2
//! state, logical replication and the plugin extension host. The protocol
//! server (`anydb_pg_server`) drives it through the static
//! `anydb_spi_proto` / `anydb_spi_tenant` contracts.
//!
//! ```text
//! db/pg/server ── SqlSessionSpi / ReplHandlerSpi ──► EmbedSqlSession
//!                                                         │
//!                                     anydb_pg_engine ────┤
//!                                                         │
//!                           anydb_spi_* ─► engine/catalog, kv_spi
//! ```

pub mod adapter;
pub mod auth;
mod catalog_store;
#[doc(hidden)]
pub use catalog_store::wire_for_test as catalog_wire_for_test;
pub mod cdc_feed;
pub mod cluster;
pub mod config;
pub mod database_ext;
pub mod engine;
pub mod error;
pub mod instance;
pub mod metric;
mod module;
mod opener;
pub mod partition_host;
pub(crate) mod pl_host;
pub mod plugin_host;
pub(crate) mod plugin_txn;
pub mod repl;
pub mod repl_sub;
pub mod sql;
pub(crate) mod static_rel;
pub mod tier2;

pub use adapter::PgEngineAdapter;
pub use auth::{PgOrgAuth, auth_diag, session_identity};
pub use cluster::RevokeStatus;
pub use config::AnyDbConfig;
pub use engine::{
  CreateRoleSpec, EngineCtx, MetadataCacheStats, OrgCatalog, PgDbInstall, PgProvision,
  PgRoleMember, PgRoleRecord, RuntimeInvalidation,
};
pub use error::{Error, Result};
pub use instance::{
  AnyDbBuilder, AnyDbInstance, CoreBoot, CoreRole, CoreSpec, SessionHandle, TopologyRuntime,
  WorkerReq, own_output, resolve_topology_plan, run_topology_unpinned_with_boot,
  run_topology_unpinned_with_boot_io, run_topology_with_boot, run_topology_with_resolved,
  run_topology_with_resolved_io,
};
pub use metric::RuntimeMetric;
pub use module::PgModule;
pub use opener::KvOpener;
pub use repl::EmbedReplBackend;
pub use repl_sub::{ConnInfoSpec, EmbedInboundSink, InboundSinkStorage, parse_conninfo};
pub use sql::{EmbedSqlSession, EmbedTable, PgTenantDestroy, QueryOutcome};
