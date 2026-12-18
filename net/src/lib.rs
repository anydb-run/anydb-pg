//! Per-core PostgreSQL network transport primitives over `anydb_net` and `hio`.
//!
//! The crate owns the PostgreSQL-specific connection state, frame channel and
//! client dialing on top of [`anydb_net`]. Listeners live in `anydb_pg_server`
//! and the logical replication client lives in `anydb_pg_repl`.

mod cfg;
mod conn;
mod dial;
mod error;
mod pg_stream;
mod proto;

pub use cfg::{
  DEFAULT_FLUSH_THRESHOLD, DEFAULT_MAX_FRAME, DEFAULT_READ_CHUNK, DEFAULT_STARTUP_TIMEOUT,
  DEFAULT_UDS_DIR, FRAME_HEADER_LEN, LEN_FIELD_LEN, MIN_FRAME_LEN, MIN_STARTUP_LEN, NetCfg,
  STARTUP_HEAD_LEN, StreamCfg, uds_path,
};
pub use conn::Conn;
pub use dial::{Endpoint, connect_tcp, connect_uds, dial};
pub use error::{Error, Result};
pub use pg_stream::{Frame, IdleState, PgStream, StartupPacket};
pub use proto::{TLS_ACCEPT, TLS_REJECT};
