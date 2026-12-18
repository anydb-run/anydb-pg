//! Node-level cluster listener seam of one server core.
//!
//! Every server core takes a concrete [`ClusterHookSpi`]. A deployment that
//! wires no cluster stream supplies a hook whose builders return `None`; a
//! clustered deployment supplies listeners fed by the `SYS_NOTIFY_LOG` change
//! stream and a `SYS_CANCEL_SIGNAL` consumer. The trait has no default body, so
//! a hook can never silently degrade into a no-op listener.

use core::future::Future;

use anydb_catalog::WireSecret;

use crate::Result;

/// One wire cancel request whose secret the protocol server must verify.
///
/// The engine listener owns the signal row but not the active connection's
/// secret, so it hands the fixed-width presented value to the server that does.
pub struct WireCancel {
  /// Target backend process id.
  pub pid: u32,
  /// Secret bytes the client presented.
  pub secret: WireSecret,
}

/// One node-level notification fan-out listener.
///
/// The listener owns the node-level fan-out and delivers each matching
/// notification to the sessions subscribed to its `(org, database, channel)`.
pub trait NotifyListenerSpi {
  /// Polls one ordered change batch and enqueues every matching frame.
  ///
  /// # Errors
  ///
  /// Returns the CDC subscription or worker wake failure that ends the poll.
  fn poll(&mut self) -> impl Future<Output = Result<()>>;
}

/// One cross-node cancel-signal listener.
///
/// The listener consumes `SYS_CANCEL_SIGNAL` rows and aborts the local session
/// whose backend `pid` the signal targets.
pub trait CancelListenerSpi {
  /// Polls the live signals and aborts every matching local session.
  ///
  /// # Errors
  ///
  /// Returns the catalog read failure that ends the poll.
  fn poll(&mut self) -> impl Future<Output = Result<()>>;

  /// Drains the local backend pids aborted by the latest [`Self::poll`].
  ///
  /// The server aborts its per-core [`CancelRegistry`](anydb_net::CancelRegistry)
  /// for every returned pid, so a signal interrupts both an in-flight query
  /// and a session parked on `LISTEN`.
  fn take_pid_li(&mut self) -> Vec<u32>;

  /// Drains the wire-secret signals the owning server must verify.
  ///
  /// A real wire session keeps its cancel secret in the server registry, so a
  /// signal that only carries `CancelAuth::WireSecret` has to reach
  /// [`Server`](crate::Server) before it can abort an active or parked
  /// connection.
  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel>;
}

/// Builds the node-level listeners of one server core.
///
/// Every method is a required contract: a hook that wires no stream returns
/// `Ok(None)` explicitly instead of inheriting a silent no-op.
pub trait ClusterHookSpi {
  /// Node-level notification listener type.
  type Notify: NotifyListenerSpi;
  /// Cross-node cancel-signal listener type.
  type Cancel: CancelListenerSpi;

  /// Builds the notification listener, or `None` when none is wired.
  ///
  /// # Errors
  ///
  /// Returns the listener construction failure.
  fn notify_listener(&mut self) -> impl Future<Output = Result<Option<Self::Notify>>>;

  /// Builds the cancel-signal listener, or `None` when none is wired.
  ///
  /// # Errors
  ///
  /// Returns the listener construction failure.
  fn cancel_listener(&mut self) -> impl Future<Output = Result<Option<Self::Cancel>>>;

  /// Persists one wire `CancelRequest` for the owning compute node.
  ///
  /// A clustered hook writes the authenticated signal into the target node's
  /// `SYS_CANCEL_SIGNAL` prefix where that node's zero-polling listener
  /// consumes it; a hook that wires no stream still has to answer explicitly.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  fn forward_cancel(
    &self,
    target_node_id: u32,
    pid: u32,
    secret: &[u8],
  ) -> impl Future<Output = Result<()>>;
}
