//! Cancel-request routing for active and idle sessions.
//!
//! Active sessions live in [`CancelRegistry`], whose entries hold a compact
//! keyed MAC of the client secret. A dehydrated connection stores no registry
//! entry: its secret is re-derived from `pid`, `conn_epoch` and the protocol
//! version, and verification compares the wire bytes in constant time. A
//! `CancelRequest` may arrive on any core, so the listener routes it through the
//! per-core [`CancelPort`] and this module aborts either table.
//!
//! Wire pids follow the single frozen 31-bit field layout whose only
//! definition lives in [`anydb_net`]; the field masks are imported instead of
//! restated here, and sequence zero stays reserved for the node-wide
//! broadcast pid. Both routing and ownership decoding are pure bit operations
//! over those masks, so nodes with heterogeneous core counts interoperate
//! without sharing a routing width.

use std::{
  net::IpAddr,
  time::{Duration, Instant},
};

use anydb_net::{
  CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq, MAX_CANCEL_SECRET_LEN, PID_CORE_MAX,
  PID_NODE_MASK, PID_SEQ_MASK, constant_time_eq, encode_pid,
};
use anydb_pg_proto::PROTOCOL_VERSION_3_2;
use hio::sync::AbortToken;
use ihash::HashMap;

use crate::{Error, Result, idle_pool::IdlePoolGroup};

/// Cross-core cancel router plus the inbox of the owning core.
pub struct CancelCfg {
  /// Router shared with the listener.
  pub hub: CancelHub,
  /// Inbox drained by the core cancel pump; taken by `Server::run` on start.
  pub port: Option<CancelPort>,
  /// Index of the core that owns this inbox.
  pub core: usize,
}

/// Secret a client echoes in `CancelRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelSecret {
  /// Four byte protocol 3.0 secret.
  Mac([u8; 4]),
  /// Stateless 3.2 key derived from `pid`, epoch and protocol version.
  Derived(CancelKey),
}

impl CancelSecret {
  /// Wire bytes sent in `BackendKeyData`.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    match self {
      Self::Mac(secret) => secret,
      Self::Derived(key) => key.as_bytes(),
    }
  }

  /// Constant-time verification against a `CancelRequest` secret.
  #[must_use]
  pub fn verify(&self, secret: &[u8]) -> bool {
    if !(4..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
      return false;
    }
    match self {
      Self::Mac(expected) => constant_time_eq(expected, secret),
      Self::Derived(key) => key.matches_secret(secret),
    }
  }
}

/// Allocates backend process ids in the frozen 31-bit bit-field layout.
///
/// One listener owns a fixed core field, so its live pid capacity is the
/// sequence range bounded by the imported [`PID_SEQ_MASK`]; [`Self::next`]
/// reports exhaustion instead of overwriting a live handle.
#[derive(Debug, Clone)]
pub struct PidAlloc {
  /// Core that owns every allocated pid.
  core: usize,
  /// Compute node stamped into every allocated pid.
  node_id: u32,
  /// Next allocation sequence, always inside `1..=PID_SEQ_MASK`.
  seq: u32,
}

impl PidAlloc {
  /// Creates an allocator for `core` on compute node `node_id`.
  ///
  /// A random starting sequence keeps two server generations from issuing the
  /// same pid to a client that reuses a cached `BackendKeyData`. Sequence zero
  /// is never issued because it is reserved for the node-wide broadcast pid.
  ///
  /// # Errors
  ///
  /// Returns a state failure when `core` exceeds the pid core field, when
  /// `node_id` falls outside `1..=PID_NODE_MASK`, or when the operating-system
  /// CSPRNG cannot produce the starting sequence.
  #[inline]
  pub fn new(core: usize, node_id: u32) -> Result<Self> {
    if core > PID_CORE_MAX {
      return Err(Error::State(
        "pid allocator core exceeds the wire core field",
      ));
    }
    if !(1..=PID_NODE_MASK).contains(&node_id) {
      return Err(Error::State(
        "pid allocator node id is outside the wire node field",
      ));
    }
    let nonce = anydb_pg_proto::random_nonce().map_err(|_| csprng_unavailable())?;
    let seq = u32::from_be_bytes([nonce[0], nonce[1], nonce[2], nonce[3]]) % PID_SEQ_MASK + 1;
    Ok(Self { core, node_id, seq })
  }

  /// Selects the next backend process id that is not still in use.
  ///
  /// The sequence wraps inside its reserved range, so a candidate may collide
  /// with a live or parked connection. Skipping those preserves the previous
  /// owner's guard entry and cancel registration; exhausting the whole range is
  /// reported instead of silently overwriting an active handle.
  pub fn next(&mut self, is_used: impl Fn(u32) -> bool) -> Option<u32> {
    for _ in 0..PID_SEQ_MASK {
      self.seq = if self.seq >= PID_SEQ_MASK {
        1
      } else {
        self.seq + 1
      };
      let pid = self.pid_for(self.seq);
      if !is_used(pid) {
        return Some(pid);
      }
    }
    None
  }

  /// Builds one wire pid carrying the node id, owning core and local sequence.
  #[inline]
  fn pid_for(&self, seq: u32) -> u32 {
    encode_pid(self.node_id, self.core, seq)
  }
}

/// Draws a non-zero 64-bit value from the operating system CSPRNG.
///
/// # Errors
///
/// Returns a state failure when the CSPRNG is unavailable; a predictable
/// fallback would let one generation replay another's connection epochs.
pub fn random_u64() -> Result<u64> {
  let nonce = anydb_pg_proto::random_nonce().map_err(|_| csprng_unavailable())?;
  Ok(
    nonce
      .first_chunk::<8>()
      .map_or(1, |raw| u64::from_be_bytes(*raw).max(1)),
  )
}

/// Draws the four-byte protocol 3.0 cancel secret from the CSPRNG.
fn random_secret() -> Result<[u8; 4]> {
  let nonce = anydb_pg_proto::random_nonce().map_err(|_| csprng_unavailable())?;
  let mut secret = [0_u8; 4];
  secret.copy_from_slice(&nonce[..4]);
  Ok(secret)
}

/// Failure reported when the operating-system CSPRNG cannot produce a secret.
fn csprng_unavailable() -> Error {
  Error::State("operating-system CSPRNG unavailable")
}

/// Registers an active session and returns its secret and abort token.
///
/// # Errors
///
/// Returns a state failure when the protocol 3.0 cancel secret cannot be drawn.
pub fn register_active(
  registry: &CancelRegistry,
  pid: u32,
  conn_epoch: u64,
  proto_ver: u32,
) -> Result<(CancelSecret, AbortToken)> {
  if proto_ver == PROTOCOL_VERSION_3_2 as u32 {
    let (key, token) = registry.register_derived(pid, conn_epoch, proto_ver);
    Ok((CancelSecret::Derived(key), token))
  } else {
    let secret = random_secret()?;
    let token = registry.register(pid, &secret);
    Ok((CancelSecret::Mac(secret), token))
  }
}

/// Re-registers a session with the secret the client already holds.
#[must_use]
pub fn reregister(
  registry: &CancelRegistry,
  pid: u32,
  conn_epoch: u64,
  proto_ver: u32,
  secret: CancelSecret,
) -> AbortToken {
  match secret {
    CancelSecret::Mac(raw) => registry.register(pid, &raw),
    CancelSecret::Derived(_) => registry.register_derived(pid, conn_epoch, proto_ver).1,
  }
}

/// Sends one registration error back to the session layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelMatch {
  /// An active registry entry matched and was aborted.
  Active,
  /// An idle entry matched and its token was aborted.
  Idle,
  /// No entry matched, or the secret did not verify.
  Miss,
}

/// Cross-node cancel requests accepted from one source address per window.
///
/// The limit sheds a flood of unauthenticated `CancelRequest` packets before
/// any of them reaches the cluster forwarder. The window table is bounded and
/// expired sources are evicted, so a spoofed or churning source set cannot grow
/// the limiter without bound.
const CANCEL_RATE_LIMIT: u32 = 32;
/// Counting window over which one source may forward cancel requests.
const CANCEL_RATE_WINDOW: Duration = Duration::from_secs(10);
/// Upper bound on tracked source addresses.
const CANCEL_RATE_ENTRY_MAX: usize = 4096;
/// Idle lifetime of one tracked source address.
const CANCEL_RATE_ENTRY_TTL: Duration = Duration::from_secs(60);

/// One source's counter inside the current rate window.
struct CancelWindow {
  /// Start of the window the counter belongs to.
  start: Instant,
  /// Requests forwarded during this window.
  cnt: u32,
}

impl CancelWindow {
  /// Counts one request in this window, returning `false` once it is exhausted.
  fn hit(&mut self, now: Instant) -> bool {
    if now.saturating_duration_since(self.start) >= CANCEL_RATE_WINDOW {
      self.start = now;
      self.cnt = 0;
    }
    if self.cnt >= CANCEL_RATE_LIMIT {
      return false;
    }
    self.cnt += 1;
    true
  }
}

/// Per-source limiter guarding cross-node cancel forwarding.
#[derive(Default)]
pub struct CancelRateLimiter {
  /// Window counters keyed by source address.
  window_map: HashMap<IpAddr, CancelWindow>,
  /// Last sweep of the full table; `None` until the first overflow.
  swept_at: Option<Instant>,
}

impl CancelRateLimiter {
  /// Counts one forwarded request from `source`, returning `false` when the
  /// source exceeded its window.
  pub fn allow(&mut self, source: IpAddr, now: Instant) -> bool {
    if let Some(window) = self.window_map.get_mut(&source) {
      // A tracked source is never displaced by unrelated flood traffic.
      return window.hit(now);
    }
    if self.window_map.len() >= CANCEL_RATE_ENTRY_MAX {
      // A new source only sweeps the full table once per window, so a sustained
      // flood does not rescan every tracked entry for each packet.
      let cooled = self
        .swept_at
        .is_some_and(|swept| now.saturating_duration_since(swept) < CANCEL_RATE_WINDOW);
      if !cooled {
        self
          .window_map
          .retain(|_, window| now.saturating_duration_since(window.start) < CANCEL_RATE_ENTRY_TTL);
        self.swept_at = Some(now);
      }
      if self.window_map.len() >= CANCEL_RATE_ENTRY_MAX {
        return false;
      }
    }
    self
      .window_map
      .insert(source, CancelWindow { start: now, cnt: 1 });
    true
  }
}

/// Verifies and dispatches one cancel request.
#[must_use]
pub fn dispatch(req: &CancelReq, registry: &CancelRegistry, idle: &IdlePoolGroup) -> CancelMatch {
  if registry.cancel(req) {
    return CancelMatch::Active;
  }
  if idle.verify_cancel(req.pid, req.secret_slice()) {
    // A parked session sits at `ReadyForQuery('I')` with no running statement,
    // so a plain cancel has nothing to interrupt and must not close it.
    // Termination travels through the trusted cluster path, which carries an
    // explicit reason and marks the parked slot aborted there.
    CancelMatch::Idle
  } else {
    CancelMatch::Miss
  }
}
