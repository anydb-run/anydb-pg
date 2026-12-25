//! PostgreSQL 19 session state machine, SCRAM authentication and replication
//! dispatch.
//!
//! The crate sits below the application between `anydb_pg_net` and the engine
//! boundary in `anydb_pg_proto`. One [`Server`] belongs to one `hio` core, accepts
//! connections from that core's listener and runs every session inline, so no
//! session state crosses a lock or an atomic.
//!
//! ```text
//! db/pg/net listener
//!       |
//!    db/pg/server  -- EngineAuthSpi -> org, database and role metadata
//!       |
//!   SqlSessionSpi / ReplHandlerSpi
//! ```
//!
//! The session layer owns four concerns:
//!
//! * login routing (`SNI` > `options -c org=...` > `user@org` > default),
//!   SCRAM-SHA-256 and the PostgreSQL 19 parameter burst;
//! * simple and extended query processing, including the error state that skips
//!   messages until `Sync`;
//! * per-frame mixed routing of `replication=database` connections between SQL
//!   and the replication handler;
//! * the five timeouts resolved through
//!   [`anydb_base::EffectiveTimeout::resolve`] without a global runtime cap.
//!
//! Idle connections leave the reactor entirely: their socket and metadata move
//! into one [`anydb_net::IdleConnPool`], and a one-hertz sweep enforces
//! `idle_session_timeout` and coldens the overlay after a longer quiet period.

#![forbid(unsafe_code)]
#![recursion_limit = "256"]

mod auth;
mod cancel;
pub mod cluster;
mod encode;
mod error;
mod guc;
mod hot;
mod idle;
mod idle_pool;
pub mod listener;
pub mod notify;
mod query;
mod server;
mod session;
mod startup;
mod timeout;

/// `FATAL` message sent to every backend during administrator shutdown.
pub(crate) const ADMIN_SHUTDOWN_MSG: &str = "terminating connection due to administrator command";

#[doc(hidden)]
pub use cancel::CancelSecret;
pub use cancel::{CancelCfg, PidAlloc};
#[doc(hidden)]
pub use cancel::{CancelMatch, dispatch as dispatch_cancel_req};
pub use error::{Error, Result};
pub use hot::{DEFAULT_HOT_TENANT_K, HotTenantTracker};
pub use idle::{OVERLAY_INITIAL_CAPACITY, PendingOverlay, PgIdleSession};
#[doc(hidden)]
pub use idle::{Overlay, decode_overlay, encode_overlay};
pub use idle_pool::IdlePoolGroup;
pub use listener::{Incoming, Listener, negotiate};
#[doc(hidden)]
pub use query::{PrepEntry, PrepTable};
pub use server::{PgHandler, Server, SessionOpenSpi};
#[doc(hidden)]
pub use session::ActiveSession;
#[doc(hidden)]
#[doc(hidden)]
pub use session::text::prep_upsert;
pub use session::text::show_setting_key;
#[doc(hidden)]
pub use session::text::{sql_is_batchable, sql_syncs_guc};
#[doc(hidden)]
pub use session::wire_mode::{SyncBatch, WireMode};
pub use startup::ServerCfg;
