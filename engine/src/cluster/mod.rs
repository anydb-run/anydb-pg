//! Cluster-wide activity, replication and cancel-signal assembly.
//!
//! The embedded engine keeps a small per-core cache of the coordination tables
//! so the synchronous `MetaSource` contract can answer `pg_stat_activity`,
//! `pg_stat_replication` and cross-node `pg_cancel_backend` without blocking a
//! statement on a lease read. [`EngineCtx::refresh_cluster_view`] refreshes the
//! cache from `SYS_NODE_LEASE` and `SYS_REPL_SLOT`, and
//! [`EngineCtx::flush_cancel_signal_li`] persists staged backend signals to
//! `SYS_CANCEL_SIGNAL`.

mod activity;
mod cancel;
mod db_session;
mod fanout;
mod hook;
mod lease;
mod registry;
mod revoke;

use core::{future::Future, marker::PhantomData, slice::from_ref};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, EngineKind, LeaseOwnerId, NodeId, OrgId, TimeoutBudget, Tso, UserId, now_ms,
  tso_physical_ms,
};
use anydb_catalog::{
  CancelAuth, CancelReason, CancelSignal, NodeLease, SYS_NOTIFY_LOG, SYS_REPL_SLOT,
  cancel_signal_prefix, table_boundary, table_prefix_with,
};
use anydb_cdc::{Error as AnydbCdcError, PipelineCfg, Result as CdcResult};
use anydb_engine_spi::ChangeOp;
use anydb_kv_spi::KvStore;
use anydb_net::{PID_SEQ_BROADCAST, PID_SEQ_MASK, encode_pid, pid_node_id};
use anydb_pg_repl::SlotState;
use anydb_pg_server::{
  Error as AnydbPgServerError, Result as ServerResult,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  notify::{decode_notification_tag, parse_notify_log_key},
};
use anydb_pg_sysview::{ActivityMeta, BackendSignal, BackendSignalKind, ReplicationMeta};
use anydb_runtime::{
  Error, Result,
  runtime::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
pub(crate) use cancel::SessionCancel;
pub use cancel::{EmbedCancelListener, EmbedNotifyListener};
pub use db_session::{IdleDbAction, LocalAbortHook, PeerDbHook, PeerDbReplyRx, PeerDbReq};
pub use fanout::{NodeCancelMsg, NodeNotifyMsg, NodeSignalRx};
pub(crate) use fanout::{NodeSignalTx, dispatch_infra_signal_li, signal_fanout_pair};
use hio_sync::AbortSource;
pub use hook::EmbedClusterHook;
use ordkey::prefix_end;

use crate::engine::{CancelReg, EngineCtx, PendingKvStore, node_id_wire};

/// Lifetime of one staged cross-node cancel signal.
pub(crate) const CANCEL_SIGNAL_TTL_MS: u64 = 30_000;
/// Heartbeat lifetime of one compute node lease.
pub(crate) const NODE_LEASE_TTL_MS: u64 = 30_000;
/// Truncation limit of the query text rendered by `pg_stat_activity`.
const ACTIVITY_QUERY_MAX: usize = 128;

/// Stable positive pid that represents one compute node in cluster views.
///
/// The pid uses the node-wide broadcast form of the frozen wire layout: the
/// node id in the high field and the reserved zero sequence in the low field.
pub(crate) fn node_pid_of(node_id: NodeId) -> i32 {
  // The frozen layout tops out at i32::MAX, so the bit pattern reinterprets
  // exactly; a validated node id always has a non-zero node field.
  encode_pid(node_id_wire(node_id), 0, PID_SEQ_BROADCAST) as i32
}

/// Globally unique synthetic backend pid of one embedded session.
///
/// The node identity occupies the high field and the worker core the middle
/// field, so two stateless nodes never share a `pg_stat_activity` pid or a
/// notification sender pid, even though both start their Tier-2 session
/// counter at one. The 13-bit sequence bounds one core to 8191 live synthetic
/// pids, the same per-listener cap the wire allocator enforces.
pub(crate) fn embedded_pid(node_id: NodeId, core_id: usize, tier2_id: u64) -> u32 {
  // The remainder is below the sequence mask, so the narrowing cast is exact.
  let seq = (tier2_id % u64::from(PID_SEQ_MASK)) as u32 + 1;
  encode_pid(node_id_wire(node_id), core_id, seq)
}

/// Extract the shared node field from a node or session PID.
pub(crate) const fn node_id_of_pid(pid: u32) -> u64 {
  pid_node_id(pid) as u64
}

/// Cached cluster rows rendered by the virtual system views.
#[derive(Debug, Clone, Default)]
pub struct ClusterViewState {
  /// Live compute-node leases mapped onto the caller's database.
  pub node_lease_li: Vec<NodeLease>,
  /// Active logical replication slots across the cluster.
  pub slot_li: Vec<(u64, u64, SlotState)>,
}

/// One local backend registered in the activity view.
#[derive(Debug, Clone)]
pub struct SessionActivity {
  /// Snapshot at which organization access was checked.
  pub admitted: Tso,
  /// Org owning the backend.
  pub org_id: OrgId,
  /// Database owning the backend.
  pub db_id: DatabaseId,
  /// Database OID visible in `pg_stat_activity`.
  pub datid: u32,
  /// Database name visible in `pg_stat_activity`.
  pub datname: String,
  /// Authenticated role name.
  pub usename: String,
  /// Authenticated role OID.
  pub usesysid: u32,
  /// Directory user bound to the login role, when the role owns one.
  pub user_id: Option<UserId>,
  /// Client application name.
  pub application_name: String,
  /// Unix seconds when the backend started.
  pub backend_start: i64,
  /// Current or last query text.
  pub query: Option<Rc<str>>,
  /// Backend state such as `active` or `idle`.
  pub state: String,
}

/// Locally observed delivery state of one organization revocation.
///
/// `committed_ts` is the latest revocation commit observed on this core and
/// `disconnected_ts` is the latest revocation whose stale local sessions have
/// been terminated. `complete` stays false while a feed reconnect gap is open
/// or stale local sessions remain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevokeStatus {
  /// Organization the status describes.
  pub org_id: OrgId,
  /// Latest committed revocation timestamp observed by this core.
  pub committed_ts: Tso,
  /// Latest revocation whose stale local sessions were disconnected.
  pub disconnected_ts: Tso,
  /// Number of local active and parked sessions still older than the revocation.
  pub pending_sessions: usize,
  /// Whether every observed revocation is disconnected and re-confirmed.
  pub complete: bool,
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Stable positive pid that represents this compute node in cluster views.
  #[inline]
  pub fn node_pid(&self) -> i32 {
    node_pid_of(self.node_id)
  }

  /// Wire (32-bit) broadcast pid of this compute node.
  ///
  /// The node field was validated at construction, so the positive 31-bit pid
  /// needs no fallible narrowing before it enters a wire comparison.
  #[inline]
  pub fn node_pid_u32(&self) -> u32 {
    self.node_pid() as u32
  }

  /// Wire (32-bit) view of this core's node identity.
  #[inline]
  pub const fn node_id_wire(&self) -> u32 {
    node_id_wire(self.node_id)
  }
}
