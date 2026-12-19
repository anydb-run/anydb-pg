//! Pending HNSW sync-marker key and version codec.

use anydb_catalog::hnsw_intent_key;
use anydb_index::Handle;
use anydb_tuple::decode_i64;

/// Handle-space byte of an integer primary-key handle.
pub(super) const HANDLE_SPACE_INT: u8 = 0;
/// Handle-space byte of a clustered common handle.
pub(super) const HANDLE_SPACE_COMMON: u8 = 1;
/// Width of one marker version.
pub(super) const MARKER_VERSION_LEN: usize = 8;

/// Decoded identity of one pending HNSW sync marker.
pub(super) struct MarkerKey {
  /// `(table_id, index_id)` index generation.
  pub(super) key: (u64, u64),
  /// Complete row handle the graph node is synchronized from.
  pub(super) handle: Handle,
}

/// Builds the marker key of one index generation and row handle.
pub(super) fn encode_marker_key(
  org_id: u64,
  db_id: u64,
  key: (u64, u64),
  handle: &Handle,
) -> Vec<u8> {
  let raw = handle.encode_handle();
  let space = match handle {
    Handle::Int(_) => HANDLE_SPACE_INT,
    Handle::Common(_) => HANDLE_SPACE_COMMON,
  };
  hnsw_intent_key(org_id, db_id, key.0, key.1, space, &raw)
}

/// Encodes one transaction version as a marker value.
pub(super) fn encode_marker_version(version: u64) -> [u8; MARKER_VERSION_LEN] {
  version.to_be_bytes()
}

/// Decodes one marker value, rejecting malformed or legacy intents.
pub(super) fn decode_marker_version(raw: &[u8]) -> Result<u64, &'static str> {
  let bytes: [u8; MARKER_VERSION_LEN] = raw.try_into().map_err(|_| "invalid hnsw marker version")?;
  let version = u64::from_be_bytes(bytes);
  if version == 0 {
    return Err("invalid hnsw marker version");
  }
  Ok(version)
}

/// Decodes one marker key under the database prefix.
///
/// The tail is `table_id | index_id | space | handle`, so a legacy
/// `(start_ts, seq)` intent key is rejected instead of being reinterpreted.
pub(super) fn decode_marker_key(
  db_prefix: &[u8],
  raw: &[u8],
) -> Result<MarkerKey, &'static str> {
  let tail = raw
    .strip_prefix(db_prefix)
    .ok_or("foreign hnsw marker key")?;
  let (table_raw, rest) = tail
    .split_first_chunk::<8>()
    .ok_or("truncated hnsw marker ids")?;
  let (index_raw, rest) = rest
    .split_first_chunk::<8>()
    .ok_or("truncated hnsw marker ids")?;
  let (&space, handle_raw) = rest
    .split_first()
    .ok_or("truncated hnsw marker handle")?;
  let handle = match space {
    HANDLE_SPACE_INT => {
      if handle_raw.len() != 8 {
        return Err("invalid hnsw marker integer handle");
      }
      let value = decode_i64(handle_raw).map_err(|_| "invalid hnsw marker integer handle")?;
      Handle::Int(value)
    }
    HANDLE_SPACE_COMMON if !handle_raw.is_empty() => Handle::Common(handle_raw.to_vec()),
    _ => return Err("invalid hnsw marker handle space"),
  };
  Ok(MarkerKey {
    key: (
      u64::from_be_bytes(*table_raw),
      u64::from_be_bytes(*index_raw),
    ),
    handle,
  })
}
