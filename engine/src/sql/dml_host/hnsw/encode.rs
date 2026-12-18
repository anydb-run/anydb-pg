//! Replayable HNSW intent row encoding.

use anydb_index::Handle;
use anydb_store::Error;

use super::{HnswAction, HnswPending};

/// Intent tag of one HNSW tombstone.
const INTENT_TOMBSTONE: u8 = 0;
/// Intent tag of one HNSW vector insertion.
const INTENT_PUT: u8 = 1;
/// Intent layout that addresses its node through the bind handle.
const INTENT_BIND_LAYOUT: u8 = 2;
/// Handle-space byte of an integer primary-key handle.
const INTENT_SPACE_INT: u8 = 0;
/// Handle-space byte of a clustered common handle.
const INTENT_SPACE_COMMON: u8 = 1;

/// Encodes one staged mutation as a replayable intent row.
///
/// Layout `2 | tag | table | index | f32_n | vector | space | tail`, where the
/// tail names the node handle under the integer or common space byte.
pub(super) fn encode_intent(pending: &HnswPending) -> Result<Vec<u8>, anydb_store::Error> {
  let (tag, vector): (u8, &[f32]) = match &pending.action {
    HnswAction::Tombstone => (INTENT_TOMBSTONE, &[]),
    HnswAction::Put(vector) => (INTENT_PUT, vector.as_slice()),
  };
  let vector_n =
    u32::try_from(vector.len()).map_err(|_| Error::CorruptRow("hnsw intent vector too long"))?;
  let mut out = Vec::with_capacity(1 + 8 * 2 + 4 + vector.len() * 4 + 1 + 8);
  out.push(INTENT_BIND_LAYOUT);
  out.push(tag);
  out.extend_from_slice(&pending.key.0.to_be_bytes());
  out.extend_from_slice(&pending.key.1.to_be_bytes());
  out.extend_from_slice(&vector_n.to_be_bytes());
  for value in vector {
    out.extend_from_slice(&value.to_le_bytes());
  }
  match &pending.handle {
    Handle::Int(value) => {
      out.push(INTENT_SPACE_INT);
      out.extend_from_slice(&value.to_be_bytes());
    }
    Handle::Common(raw) => {
      out.push(INTENT_SPACE_COMMON);
      out.extend_from_slice(raw);
    }
  }
  Ok(out)
}

/// Decodes one intent row, rejecting a stale layout or malformed payload.
pub(super) fn decode_intent(raw: &[u8]) -> Result<HnswPending, &'static str> {
  let (&layout, body) = raw.split_first().ok_or("empty hnsw intent row")?;
  if layout != INTENT_BIND_LAYOUT {
    return Err("unknown hnsw intent layout");
  }
  decode_bound_intent(body)
}

/// Decodes one bound-layout intent body.
fn decode_bound_intent(body: &[u8]) -> Result<HnswPending, &'static str> {
  let (&tag, body) = body.split_first().ok_or("truncated hnsw intent body")?;
  let (id_bytes, body) = body
    .split_at_checked(8 * 2)
    .ok_or("truncated hnsw intent ids")?;
  let table_id = u64::from_be_bytes(
    id_bytes
      .get(..8)
      .and_then(|raw| raw.try_into().ok())
      .ok_or("truncated hnsw intent ids")?,
  );
  let index_id = u64::from_be_bytes(
    id_bytes
      .get(8..16)
      .and_then(|raw| raw.try_into().ok())
      .ok_or("truncated hnsw intent ids")?,
  );
  let (float_raw, body) = body
    .split_at_checked(4)
    .ok_or("truncated hnsw intent vector")?;
  let float_n = usize::try_from(u32::from_be_bytes(
    float_raw
      .try_into()
      .map_err(|_| "truncated hnsw intent vector")?,
  ))
  .map_err(|_| "invalid hnsw intent vector length")?;
  let (vector_raw, body) = body
    .split_at_checked(float_n * 4)
    .ok_or("truncated hnsw intent vector")?;
  let (&space, tail) = body.split_first().ok_or("truncated hnsw intent handle")?;
  let handle = match space {
    INTENT_SPACE_INT => {
      let value = i64::from_be_bytes(
        tail
          .get(..8)
          .and_then(|raw| raw.try_into().ok())
          .ok_or("truncated hnsw intent handle")?,
      );
      Handle::Int(value)
    }
    INTENT_SPACE_COMMON if !tail.is_empty() => Handle::Common(tail.to_vec()),
    _ => return Err("unknown hnsw intent handle space"),
  };
  Ok(HnswPending {
    key: (table_id, index_id),
    handle,
    action: intent_action(tag, vector_raw).ok_or("invalid hnsw intent action")?,
    owner: None,
    seq: 0,
  })
}

/// Builds the action of one intent payload.
fn intent_action(tag: u8, vector_raw: &[u8]) -> Option<HnswAction> {
  match tag {
    INTENT_TOMBSTONE => Some(HnswAction::Tombstone),
    INTENT_PUT if vector_raw.len().is_multiple_of(4) => {
      let vector = vector_raw
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect();
      Some(HnswAction::Put(vector))
    }
    _ => None,
  }
}
