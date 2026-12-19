//! `pgoutput` v1-v4 message construction from catalog and row values.
//!
//! The wire encoder already lives in [`anydb_pg_proto`]; this module supplies
//! the semantic rules a publisher must obey:
//!
//! - a replica-identity key column carries only flag `0x01`;
//! - extension types (`i8..u128`, `vector`) are announced with `Type ('Y')`
//!   before the first `Relation ('R')` of a session;
//! - timestamps are PostgreSQL epoch microseconds;
//! - `TRUNCATE` option bits follow `CASCADE = 1`, `RESTART IDENTITY = 2`.

use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_catalog::{ConstraintKind, GeneratedKind, ReplicaIdentity, TableMeta};
use anydb_pg_err::OidMap;
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, FormatCode, PgOutputColumn, PgOutputMsg, TupleData, TupleValue,
  encode_datum_typed,
};
use ihash::{HashSet, HashSetExt};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// `TRUNCATE` option bit requesting `CASCADE`.
pub const TRUNCATE_CASCADE: u8 = 0x01;

/// `TRUNCATE` option bit requesting `RESTART IDENTITY`.
pub const TRUNCATE_RESTART_IDENTITY: u8 = 0x02;

/// Schema announced for extension types installed by `anydb_pgext`.
pub const EXTENSION_NAMESPACE: &str = "public";

/// Builds the `Relation` message for one table.
///
/// Only [`COLUMN_FLAG_PART_OF_KEY`] may be set. PostgreSQL reads `NOT NULL` and
/// defaults from its own catalog, so a publisher that sets the `attnotnull`
/// bit would desynchronize the subscriber's tuple decoder.
#[must_use]
pub fn relation<'a>(meta: &'a TableMeta, nspname: &'a str) -> PgOutputMsg<'a> {
  let key_li = key_col_li(meta);
  let col_li = meta
    .column_li
    .iter()
    .filter(|column| !column.dropped && column.attgenerated == GeneratedKind::None)
    .map(|column| PgOutputColumn {
      flag: if key_li.contains(&column.col_id) {
        COLUMN_FLAG_PART_OF_KEY
      } else {
        0
      },
      name: column.name.as_str(),
      data_type: OidMap::wire_oid(column.pg_type, column.elem_type).0,
      type_modifier: column.typmod,
    })
    .collect();
  PgOutputMsg::Relation {
    rel_id: meta.pg_oid,
    nspname,
    relname: meta.name.as_str(),
    replica_identity: meta.replica_identity.as_char() as u8,
    col_li,
    stream_xid: None,
  }
}

/// Replica-identity key columns of one table.
///
/// PostgreSQL `REPLICA IDENTITY DEFAULT` uses the primary key only; a plain
/// unique index is never an implicit replica identity. `REPLICA IDENTITY USING
/// INDEX` resolves the designated unique index, skipping partial, expression
/// and non-public online-DDL indexes. `FULL` and `NOTHING` mark no column.
#[must_use]
pub fn key_col_li(meta: &TableMeta) -> Vec<ColId> {
  match meta.replica_identity {
    ReplicaIdentity::Full | ReplicaIdentity::Nothing => Vec::new(),
    ReplicaIdentity::Default => meta
      .constraint_li
      .iter()
      .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
      .map(|constraint| constraint.col_li.clone())
      .unwrap_or_default(),
    ReplicaIdentity::Index => meta
      .replica_identity_index_id
      .and_then(|index_id| meta.index(index_id))
      .filter(|index| {
        index.unique
          && index.expr_raw.is_none()
          && index.pred_raw.is_none()
          && index.state.is_public()
      })
      .map(|index| index.key_col_li.clone())
      .unwrap_or_default(),
  }
}

/// Session-scoped `Type ('Y')` announcement cache.
///
/// PostgreSQL 19 resolves an extension type by name from its local catalog. The
/// announcement must precede every `Relation` that references the publisher's
/// dynamic OID, and only once per session.
#[derive(Debug, Default)]
pub struct TypeAnnouncer {
  seen: HashSet<u32>,
}

impl TypeAnnouncer {
  /// Creates an empty cache.
  #[must_use]
  pub fn new() -> Self {
    Self {
      seen: HashSet::new(),
    }
  }

  /// Returns the announcement for `sql_type`, or `None` when already sent.
  pub fn announce(&mut self, sql_type: SqlType) -> Option<PgOutputMsg<'static>> {
    if !OidMap::is_extension(sql_type) || !self.seen.insert(OidMap::oid(sql_type).0) {
      return None;
    }
    Some(PgOutputMsg::Type {
      remote_oid: OidMap::oid(sql_type).0,
      nspname: EXTENSION_NAMESPACE,
      typname: sql_type.name(),
      stream_xid: None,
    })
  }

  /// Returns the array `Type ('Y')` announcement for extension element `elem_ty`, if not yet sent.
  pub fn announce_array(&mut self, elem_ty: SqlType) -> Option<PgOutputMsg<'static>> {
    if !OidMap::is_extension(elem_ty) {
      return None;
    }
    let arr_oid = OidMap::array_oid(elem_ty)?.0;
    let typname = OidMap::extension_array_name(elem_ty)?;
    if !self.seen.insert(arr_oid) {
      return None;
    }
    Some(PgOutputMsg::Type {
      remote_oid: arr_oid,
      nspname: EXTENSION_NAMESPACE,
      typname,
      stream_xid: None,
    })
  }

  /// Returns every not-yet-announced extension type (scalar and array) of `meta`.
  pub fn announce_table(&mut self, meta: &TableMeta) -> Vec<PgOutputMsg<'static>> {
    let mut out = Vec::new();
    for column in &meta.column_li {
      if column.dropped {
        continue;
      }
      if OidMap::is_extension(column.pg_type) {
        if let Some(msg) = self.announce(column.pg_type) {
          out.push(msg);
        }
      } else if column.pg_type == SqlType::AnyArray
        && let Some(elem_ty) = column.elem_type
        && OidMap::is_extension(elem_ty)
      {
        if let Some(msg) = self.announce(elem_ty) {
          out.push(msg);
        }
        if let Some(msg) = self.announce_array(elem_ty) {
          out.push(msg);
        }
      }
    }
    out
  }

  /// Forgets one announced type, for example after a subscription restart.
  pub fn forget(&mut self, sql_type: SqlType) {
    self.seen.remove(&OidMap::oid(sql_type).0);
  }

  /// Number of announced types.
  #[inline]
  pub fn len(&self) -> usize {
    self.seen.len()
  }

  /// Whether nothing was announced yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.seen.is_empty()
  }
}

/// PostgreSQL encoding type of one projected column.
///
/// A concrete array type carries the element type `encode_datum_typed` uses to
/// validate the packed array datum; `anyarray` columns name the element
/// separately.
#[must_use]
pub fn column_enc_type(pg_type: SqlType, elem_type: Option<SqlType>) -> SqlType {
  match (pg_type, elem_type) {
    (SqlType::AnyArray, Some(elem)) => elem.array_of(),
    (ty, _) => ty,
  }
}

/// Encodes one row in the `TupleData` value list.
///
/// `NULL` stays a null marker; every other value uses the column type so
/// `timestamptz`, `cidr` and binary `bit`/`varbit` keep their PostgreSQL form.
/// The returned payloads borrow nothing, so the caller can keep them alive
/// while [`tuple_data`] builds the zero-copy wire view.
pub fn encode_value_li(
  value_li: &[(ColId, OwnedDatum)],
  type_li: &[SqlType],
  binary: bool,
) -> Result<Vec<EncodedValue>> {
  let mut out = Vec::with_capacity(value_li.len());
  // One scratch buffer encodes every cell; the inline small vector is then a
  // plain copy, so the per-cell heap allocation disappears for common scalars.
  let mut scratch = Vec::new();
  for (index, (_, value)) in value_li.iter().enumerate() {
    match value {
      OwnedDatum::Null => out.push(None),
      _ => {
        let sql_type = type_li.get(index).copied().unwrap_or(SqlType::Text);
        let format = if binary {
          FormatCode::Binary
        } else {
          FormatCode::Text
        };
        scratch.clear();
        encode_datum_typed(sql_type, value.as_datum(), format, &mut scratch)
          .map_err(|err| Error::Protocol(err.to_string()))?;
        out.push(Some(SmallVec::from_slice(&scratch)));
      }
    }
  }
  Ok(out)
}

/// Encoded `pgoutput` tuple cell payload (`Some((is_binary, bytes))`, or `None` for NULL).
///
/// Scalars up to 32 bytes stay inline, so the common numeric and temporal cell
/// does not allocate.
pub type EncodedCell = Option<(bool, SmallVec<[u8; 32]>)>;

/// One encoded column payload, or `None` for `NULL`.
pub type EncodedValue = Option<SmallVec<[u8; 32]>>;

/// Encodes one row with per-column `(is_binary, bytes)` markers for `pgoutput`.
///
/// Even when `binary` is negotiated, arrays whose elements are extension types
/// (`i8[]..vector[]`) are sent in text `'t'` format because PostgreSQL 19's
/// `array_recv` checks the publisher's dynamic element OID against local OIDs.
pub fn encode_row_cell_li(
  meta: &TableMeta,
  value_li: &[(ColId, OwnedDatum)],
  binary: bool,
) -> Result<Vec<EncodedCell>> {
  // Derive the extension-array flags and encoding types in one pass over the
  // projection so the per-column catalog scan does not make the hot path O(C^2).
  let mut ext_array_li = Vec::with_capacity(value_li.len());
  let mut type_li = Vec::with_capacity(value_li.len());
  for (col_id, value) in value_li {
    let column = meta.column(*col_id);
    ext_array_li.push(
      matches!(value, OwnedDatum::Array(arr) if OidMap::is_extension(arr.as_ref().elem_type()))
        || column
          .and_then(|col| col.elem_type)
          .is_some_and(OidMap::is_extension),
    );
    type_li.push(column.map_or_else(
      || match value {
        OwnedDatum::Array(arr) => {
          column_enc_type(SqlType::AnyArray, Some(arr.as_ref().elem_type()))
        }
        _ => SqlType::Text,
      },
      |col| column_enc_type(col.pg_type, col.elem_type),
    ));
  }
  encode_row_cell_with(value_li, &type_li, binary, &ext_array_li)
}

/// Encodes one row when the caller already cached its encoding types and
/// extension-array flags.
pub fn encode_row_cell_with(
  value_li: &[(ColId, OwnedDatum)],
  type_li: &[SqlType],
  binary: bool,
  ext_array_li: &[bool],
) -> Result<Vec<EncodedCell>> {
  let mut out = Vec::with_capacity(value_li.len());
  let mut scratch = Vec::new();
  for (index, (_, value)) in value_li.iter().enumerate() {
    match value {
      OwnedDatum::Null => out.push(None),
      _ => {
        let is_ext_array = ext_array_li.get(index).copied().unwrap_or(false);
        let use_binary = binary && !is_ext_array;
        let sql_type = type_li.get(index).copied().unwrap_or(SqlType::Text);
        let format = if use_binary {
          FormatCode::Binary
        } else {
          FormatCode::Text
        };
        scratch.clear();
        encode_datum_typed(sql_type, value.as_datum(), format, &mut scratch)
          .map_err(|err| Error::Protocol(err.to_string()))?;
        out.push(Some((use_binary, SmallVec::from_slice(&scratch))));
      }
    }
  }
  Ok(out)
}

/// Attaches the streaming transaction id to every message that carries one.
///
/// The encoder writes the id immediately after the tag from protocol v2, so a
/// streamed transaction cannot interleave a plain `Relation` or change message.
#[must_use]
pub fn with_stream_xid<'a>(message: PgOutputMsg<'a>, xid: Option<u32>) -> PgOutputMsg<'a> {
  let Some(xid) = xid else {
    return message;
  };
  match message {
    PgOutputMsg::Message {
      flag,
      lsn,
      prefix,
      content,
      ..
    } => PgOutputMsg::Message {
      stream_xid: Some(xid),
      flag,
      lsn,
      prefix,
      content,
    },
    PgOutputMsg::Type {
      remote_oid,
      nspname,
      typname,
      ..
    } => PgOutputMsg::Type {
      stream_xid: Some(xid),
      remote_oid,
      nspname,
      typname,
    },
    PgOutputMsg::Relation {
      rel_id,
      nspname,
      relname,
      replica_identity,
      col_li,
      ..
    } => PgOutputMsg::Relation {
      stream_xid: Some(xid),
      rel_id,
      nspname,
      relname,
      replica_identity,
      col_li,
    },
    PgOutputMsg::Insert { rel_id, tuple, .. } => PgOutputMsg::Insert {
      stream_xid: Some(xid),
      rel_id,
      tuple,
    },
    PgOutputMsg::Update {
      rel_id, old, tuple, ..
    } => PgOutputMsg::Update {
      stream_xid: Some(xid),
      rel_id,
      old,
      tuple,
    },
    PgOutputMsg::Delete { rel_id, old, .. } => PgOutputMsg::Delete {
      stream_xid: Some(xid),
      rel_id,
      old,
    },
    PgOutputMsg::Truncate { opt, rel_id_li, .. } => PgOutputMsg::Truncate {
      stream_xid: Some(xid),
      opt,
      rel_id_li,
    },
    other => other,
  }
}

/// Builds a zero-copy `TupleData` over mixed text/binary column payloads.
#[must_use]
pub fn tuple_data_mixed(payload_li: &[EncodedCell]) -> TupleData<'_> {
  let col_li = payload_li
    .iter()
    .map(|payload| match payload {
      None => TupleValue::Null,
      Some((true, raw)) => TupleValue::Binary(raw.as_slice()),
      Some((false, raw)) => TupleValue::Text(raw.as_slice()),
    })
    .collect();
  TupleData { col_li }
}

/// Builds a zero-copy `TupleData` over encoded column payloads.
#[must_use]
pub fn tuple_data(payload_li: &[EncodedValue], binary: bool) -> TupleData<'_> {
  let col_li = payload_li
    .iter()
    .map(|payload| match payload {
      None => TupleValue::Null,
      Some(raw) if binary => TupleValue::Binary(raw.as_slice()),
      Some(raw) => TupleValue::Text(raw.as_slice()),
    })
    .collect();
  TupleData { col_li }
}

/// Builds a `Truncate` message.
#[must_use]
pub fn truncate(rel_id_li: &[u32], cascade: bool, restart_identity: bool) -> PgOutputMsg<'static> {
  let opt = (if cascade { TRUNCATE_CASCADE } else { 0 })
    | (if restart_identity {
      TRUNCATE_RESTART_IDENTITY
    } else {
      0
    });
  PgOutputMsg::Truncate {
    stream_xid: None,
    opt,
    rel_id_li: rel_id_li.to_vec(),
  }
}

/// Builds the v4 24-byte `StreamAbort` payload.
///
/// The encoder appends `abort_lsn` and `abort_time` only from protocol v4, which
/// is exactly the 24-byte body later versions require.
pub fn stream_abort(
  xid: u32,
  subxid: u32,
  abort_lsn: u64,
  abort_time: i64,
) -> PgOutputMsg<'static> {
  PgOutputMsg::StreamAbort {
    xid,
    subxid,
    abort_lsn: Some(abort_lsn),
    abort_time: Some(abort_time),
  }
}
