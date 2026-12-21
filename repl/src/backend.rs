//! Storage boundary used by the replication engine.
//!
//! The engine never reaches into TiKV or the catalog directly. A deployment
//! supplies one [`ReplBackend`] that owns the keyspace client, the catalog cache
//! and the PD safe-point client. Keeping the boundary narrow is what lets
//! `pg/repl` stay below `pg/server` without a dependency cycle.

use core::future::Future;

use anydb_base::OrgId;
use anydb_catalog::TableMeta;
use anydb_kv::CdcEvent;
use anydb_tuple::{TABLE_PREFIX, decode_i64};

use crate::error::Result;

/// Record marker shared by every table row key.
const ROW_SEP: [u8; 2] = *b"_r";

/// Mode A scope datum tag.
pub const SCOPE_TAG: u8 = 0x04;

/// Length of `t<table>_r`.
const KEY_PREFIX_LEN: usize = 1 + 8 + 2;

/// Length of the scope datum `[0x04, u64_be]`.
pub const SCOPE_LEN: usize = 1 + 8;

/// One metadata change merged into the data stream order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaEvent {
  /// Mode A `TRUNCATE` moved the table to `new_scope_id`.
  Truncate {
    /// Commit timestamp that owns the truncate record.
    commit_ts: u64,
    /// Physical table template.
    phys_table_id: i64,
    /// PostgreSQL OID shipped in the `Truncate` message.
    pg_oid: u32,
    /// Scope retired by the truncate.
    old_scope_id: Option<u64>,
    /// Scope installed by the truncate.
    new_scope_id: Option<u64>,
    /// Whether the statement requested `CASCADE`.
    cascade: bool,
    /// Whether the statement requested `RESTART IDENTITY`.
    restart_identity: bool,
  },
  /// A DDL statement changed the table descriptor at `commit_ts`.
  Relation {
    /// Commit timestamp.
    commit_ts: u64,
    /// Physical table template.
    phys_table_id: i64,
    /// Scope the descriptor belongs to.
    scope_id: Option<u64>,
  },
}

impl MetaEvent {
  /// Commit timestamp of the metadata change.
  #[inline]
  pub const fn commit_ts(&self) -> u64 {
    match self {
      Self::Truncate { commit_ts, .. } | Self::Relation { commit_ts, .. } => *commit_ts,
    }
  }
}

/// One poll result: committed DML plus metadata changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChangeBatch {
  /// Data rows ordered by `(commit_ts, start_ts)`.
  pub event_li: Vec<CdcEvent>,
  /// Metadata changes sharing the same keyspace.
  pub meta_li: Vec<MetaEvent>,
  /// Resolved watermark that releases buffered events.
  pub resolved_ts: u64,
}

/// One logical row key split into its stable table identity.
///
/// `scope_id` is a candidate decoded from the leading `0x04` datum; for a Mode
/// B table whose handle itself starts with byte `0x04` the caller resolves the
/// ambiguity through the catalog and reinterprets the whole tail as the handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventKey<'a> {
  /// Physical table template.
  pub phys_table_id: i64,
  /// Mode A scope candidate, or `None` when the handle cannot encode one.
  pub scope_id: Option<u64>,
  /// Handle bytes after the scope datum when a candidate was decoded, or the
  /// whole tail otherwise.
  pub handle: &'a [u8],
  /// Complete tail after `t<table>_r`, used to reinterpret a Mode B handle.
  pub tail: &'a [u8],
}

/// Splits a logical CDC key into its table and handle.
///
/// Returns `None` for anything that is not a user table record: catalog keys,
/// index keys, metadata keys and system tables never reach a logical stream.
pub fn parse_event_key(key: &[u8]) -> Option<EventKey<'_>> {
  if key.first() != Some(&TABLE_PREFIX) {
    return None;
  }
  let raw_id = key.get(1..1 + 8)?;
  let phys_table_id = decode_i64(raw_id).ok()?;
  if phys_table_id < anydb_catalog::FIRST_USER_PHYS_TABLE_ID {
    return None;
  }
  if key.get(1 + 8..KEY_PREFIX_LEN) != Some(ROW_SEP.as_slice()) {
    return None;
  }
  let tail = key.get(KEY_PREFIX_LEN..)?;
  if tail.is_empty() {
    return None;
  }
  if tail.first() == Some(&SCOPE_TAG)
    && let Some(raw_scope) = tail.get(1..SCOPE_LEN)
  {
    let scope_id = u64::from_be_bytes(raw_scope.try_into().ok()?);
    let handle = tail.get(SCOPE_LEN..)?;
    return Some(EventKey {
      phys_table_id,
      scope_id: Some(scope_id),
      handle,
      tail,
    });
  }
  Some(EventKey {
    phys_table_id,
    scope_id: None,
    handle: tail,
    tail,
  })
}

/// Expected value of one guarded key in an atomic slot/snapshot transaction.
pub type ReplGuard = (Vec<u8>, Option<Vec<u8>>);

/// One row write of an atomic slot/snapshot transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplWrite {
  /// Insert or overwrite one row.
  Put {
    /// Catalog key.
    key: Vec<u8>,
    /// Encoded row value.
    value: Vec<u8>,
  },
  /// Delete one row.
  Delete {
    /// Catalog key.
    key: Vec<u8>,
  },
}

/// Storage and catalog operations the replication engine requires.
///
/// Every method is scoped to the keyspace and database of the owning session;
/// the implementation must enforce that scope rather than trusting the engine.
pub trait ReplBackend: Clone {
  /// Keyspace identifier used by the PD safe-point service name.
  fn keyspace_id(&self) -> u32;

  /// PD cluster identifier used to derive `IDENTIFY_SYSTEM.systemid`.
  fn cluster_id(&self) -> u64;

  /// Allocates a fresh TiKV timestamp from PD 9.
  ///
  /// A stateless compute node has no local TSO counter, so the value must always
  /// come from the coordinator rather than a cached last-seen watermark.
  fn current_tso(&self) -> impl Future<Output = Result<u64>>;

  /// Reads one catalog row.
  fn get(&self, key: &[u8]) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Writes one catalog row.
  fn put(&self, key: &[u8], value: &[u8]) -> impl Future<Output = Result<()>>;

  /// Writes `new` only when the row still equals `expected`.
  ///
  /// `expected == None` means "insert only if absent". Lease acquisition and
  /// status persistence use this compare-and-put so two workers can never both
  /// bump the same epoch.
  fn compare_and_put(
    &self,
    key: &[u8],
    expected: Option<&[u8]>,
    new: &[u8],
  ) -> impl Future<Output = Result<bool>>;

  /// Applies every `write` in one TiKV transaction when each guarded key still
  /// equals its expected value.
  ///
  /// Slot creation persists the slot and its exported snapshot in one commit;
  /// slot deletion CAS-deletes both rows, so a partial failure can never orphan
  /// a slot without its GC guard.
  fn write_atomic(
    &self,
    guard_li: &[ReplGuard],
    write_li: &[ReplWrite],
  ) -> impl Future<Output = Result<bool>>;

  /// Deletes one catalog row.
  fn delete(&self, key: &[u8]) -> impl Future<Output = Result<()>>;

  /// Polls the next ordered batch, or `None` to end the stream.
  ///
  /// A production feed blocks until a resolved update arrives and never returns
  /// `None` while idle; `None` is reserved for a finite replay (tests and
  /// offline export), because the publisher answers it by finishing the
  /// `CopyBoth` stream.
  ///
  /// A production implementation drives the shared `anydb_cdc` pipeline, which
  /// requests `extra_op_old_value` and `filter_loop = true`; it only has to
  /// merge `SYS_META_OBJ` / `SYS_DDL_JOB` invalidation into `meta_li`.
  fn poll(&mut self, checkpoint_ts: u64) -> impl Future<Output = Result<Option<ChangeBatch>>>;

  /// Resolves the table descriptor of one physical template and scope.
  fn table(
    &self,
    phys_table_id: i64,
    scope_id: Option<u64>,
  ) -> impl Future<Output = Result<Option<TableMeta>>>;

  /// Resolves the schema name advertised in `Relation`.
  fn schema_name(&self, schema_id: u64) -> impl Future<Output = Result<String>>;

  /// Installs or renews one PD GC barrier. A negative `ttl` removes it.
  fn update_service_safe_point(
    &self,
    service_id: &str,
    safe_point: u64,
    ttl: i64,
  ) -> impl Future<Output = Result<()>>;

  /// Removes one PD GC barrier by identifier.
  fn delete_service_safe_point(&self, service_id: &str) -> impl Future<Output = Result<()>>;

  /// Resolves publication names to table OIDs; `None` means every table.
  fn publication_oid_li(
    &self,
    name_li: &[String],
  ) -> impl Future<Output = Result<Option<Vec<u32>>>>;

  /// Binds the publication names of the stream that will poll this backend.
  ///
  /// Backends that filter rows against a live publication set use this to
  /// recompute membership on every catalog invalidation instead of freezing
  /// the table OIDs when `START_REPLICATION` arrives.
  fn set_publication_name_li(
    &mut self,
    name_li: &[String],
  ) -> impl Future<Output = Result<()>> {
    let _ = name_li;
    core::future::ready(Ok(()))
  }
}

/// Engine tuning shared by every replication stream of one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplConfig {
  /// Org owning the session.
  pub org_id: OrgId,
  /// Database owning the session.
  pub db_id: anydb_base::DatabaseId,
  /// Database name reported by `IDENTIFY_SYSTEM`.
  pub db_name: String,
  /// Globally unique lease owner of this stream.
  pub owner_id: u64,
  /// Slot lease duration in TSO physical milliseconds.
  pub lease_ttl_ms: u64,
  /// Exported snapshot lifetime in TSO physical milliseconds.
  pub snapshot_ttl_ms: u64,
  /// PD service safe point TTL in seconds.
  pub safe_point_ttl_s: i64,
  /// WAL timeline advertised to subscribers.
  pub timeline: u32,
  /// Maximum bytes buffered for one stream.
  pub max_buffer_len: usize,
}

/// 64 MiB ceiling required by the single-slot flow-control contract.
pub const MAX_SLOT_BUFFER_LEN: usize = 64 * 1024 * 1024;

impl ReplConfig {
  /// Builds a configuration with the standard 64 MiB buffer bound.
  ///
  /// `owner_id` is drawn from the operating system CSPRNG so two stateless
  /// compute nodes, or two concurrent sessions on one worker core, can never
  /// share a lease identity.
  #[must_use]
  pub fn new(org_id: OrgId, db_id: anydb_base::DatabaseId, db_name: &str) -> Self {
    Self {
      org_id,
      db_id,
      db_name: db_name.to_owned(),
      owner_id: fresh_owner_id(),
      lease_ttl_ms: 30_000,
      snapshot_ttl_ms: 3_600_000,
      safe_point_ttl_s: 60,
      timeline: 1,
      max_buffer_len: MAX_SLOT_BUFFER_LEN,
    }
  }
}

/// Draws a non-zero, globally unique lease owner identifier.
#[must_use]
pub fn fresh_owner_id() -> u64 {
  let raw = anydb_pg_proto::random_nonce().map_or(0, |nonce| {
    let mut bytes = [0_u8; 8];
    bytes.copy_from_slice(&nonce[..8]);
    u64::from_be_bytes(bytes)
  });
  raw.max(1)
}

/// Whether a table descriptor belongs to the configured session scope.
#[inline]
pub fn in_scope(meta: &TableMeta, org_id: OrgId, db_id: anydb_base::DatabaseId) -> bool {
  meta.org_id == org_id && meta.db_id == db_id
}
