//! Decoded `pgoutput` relations, tuples and wire helpers.

use core::future::Future;

use anydb_base::{Oid, OwnedDatum, SqlType};
use anydb_pg_err::OidMap;
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, DecodeBuf, DynamicOidMap, PgOutputColumn, TupleData, TupleValue,
  decode_pg_array_binary_with, decode_pg_array_text,
};

use crate::{
  error::{Error, Result},
  reader::Reader,
};

/// Wire character of `REPLICA IDENTITY FULL`.
const REPLICA_IDENTITY_FULL: u8 = b'f';

/// One column of a `Relation` message received from the publisher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundColumn {
  /// Column name.
  pub name: String,
  /// `pgoutput` column flag, `0x01` for a replica-identity key.
  pub flag: u8,
  /// Publisher type OID.
  pub remote_oid: u32,
  /// Type modifier.
  pub type_modifier: i32,
  /// Local type resolved from a builtin OID or a preceding `Type` message.
  pub sql_type: Option<SqlType>,
  /// Element type when `sql_type` is `SqlType::AnyArray`.
  pub elem_type: Option<SqlType>,
}

/// One relation registered by a `Relation` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundRelation {
  /// Relation OID.
  pub rel_id: u32,
  /// Schema name.
  pub nspname: String,
  /// Relation name.
  pub relname: String,
  /// Replica identity character.
  pub replica_identity: u8,
  /// Columns in wire order.
  pub col_li: Vec<InboundColumn>,
}

impl InboundRelation {
  /// Identity columns in wire order.
  ///
  /// `REPLICA IDENTITY FULL` marks no individual column as a key, so every
  /// column is part of the identity in that mode.
  #[must_use]
  pub fn key_index_li(&self) -> Vec<usize> {
    if self.replica_identity == REPLICA_IDENTITY_FULL {
      return (0..self.col_li.len()).collect();
    }
    self
      .col_li
      .iter()
      .enumerate()
      .filter(|(_, column)| column.flag & COLUMN_FLAG_PART_OF_KEY != 0)
      .map(|(index, _)| index)
      .collect()
  }
}

/// One decoded tuple value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundValue {
  /// SQL `NULL`.
  Null,
  /// Unchanged TOAST column (`'u'`).
  Toast,
  /// Text or binary payload with explicit format flag.
  Payload {
    /// `true` when sent in wire binary (`'b'`), `false` when text (`'t'`).
    binary: bool,
    /// Raw payload bytes.
    data: Vec<u8>,
  },
}

/// One row ready for the apply hook.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InboundRow {
  /// Values in relation column order.
  pub value_li: Vec<Option<Vec<u8>>>,
  /// Per-column format flag (`true` = binary, `false` = text).
  pub binary_li: Vec<bool>,
}

impl InboundRow {
  /// Whether column `index` carries wire binary bytes (`false` = text).
  #[inline]
  pub fn is_binary(&self, index: usize) -> bool {
    self.binary_li.get(index).copied().unwrap_or(false)
  }
}

/// Consumer of decoded changes.
///
/// An implementation writes each change as one TiKV transaction with
/// `TxnCfg::txn_source = REPL_INBOUND_SOURCE`.
pub trait InboundSink {
  /// Starts one inbound transaction tagged with `txn_source`.
  fn begin(&mut self, txn_source: u64) -> impl Future<Output = Result<()>>;

  /// Commits the current transaction and advances the applied position to
  /// `end_lsn`, which is the publisher LSN after this transaction.
  fn commit(&mut self, end_lsn: u64) -> impl Future<Output = Result<()>>;

  /// Rolls back the current transaction.
  fn abort(&mut self) -> impl Future<Output = Result<()>>;

  /// Learns a relation descriptor.
  fn relation(&mut self, relation: &InboundRelation) -> impl Future<Output = Result<()>>;

  /// Inserts one row.
  fn insert(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
  ) -> impl Future<Output = Result<()>>;

  /// Updates one row.
  fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> impl Future<Output = Result<()>>;

  /// Deletes one row.
  fn delete(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> impl Future<Output = Result<()>>;

  /// Truncates relations.
  fn truncate(&mut self, rel_id_li: &[u32], option: u8) -> impl Future<Output = Result<()>>;

  /// Reads the current row selected by `key`, used to preserve `'u'` columns.
  fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> impl Future<Output = Result<Option<InboundRow>>>;

  /// Sets `session_replication_role = replica`.
  fn set_session_replication_role(&mut self, replica: bool) -> impl Future<Output = Result<()>>;

  /// Prepares a two-phase transaction.
  fn prepare(&mut self, _xid: u32, _gid: &str) -> impl Future<Output = Result<()>> {
    async { Ok::<(), Error>(()) }
  }

  /// Commits a prepared transaction and advances the applied position to
  /// `end_lsn`.
  fn commit_prepared(
    &mut self,
    _xid: u32,
    _gid: &str,
    _end_lsn: u64,
  ) -> impl Future<Output = Result<()>> {
    async { Ok::<(), Error>(()) }
  }

  /// Rolls back a prepared transaction and advances the applied position to
  /// `end_lsn`.
  fn rollback_prepared(
    &mut self,
    _xid: u32,
    _gid: &str,
    _end_lsn: u64,
  ) -> impl Future<Output = Result<()>> {
    async { Ok::<(), Error>(()) }
  }
}

/// Rejects a tuple whose column count does not match its relation.
pub(crate) fn check_width(relation: &InboundRelation, tuple: &TupleData<'_>) -> Result<()> {
  if tuple.col_li.len() == relation.col_li.len() {
    Ok(())
  } else {
    Err(Error::Protocol(format!(
      "tuple has {} columns but relation {} has {}",
      tuple.col_li.len(),
      relation.rel_id,
      relation.col_li.len()
    )))
  }
}

/// Rejects an old tuple that is neither full width nor key width.
pub(crate) fn check_old_width(relation: &InboundRelation, tuple: &TupleData<'_>) -> Result<()> {
  let key_cnt = relation.key_index_li().len();
  let width = tuple.col_li.len();
  if width == relation.col_li.len() || width == key_cnt {
    Ok(())
  } else {
    Err(Error::Protocol(format!(
      "old tuple has {width} columns but relation {} has {} (key {key_cnt})",
      relation.rel_id,
      relation.col_li.len()
    )))
  }
}

/// Converts one tuple into wire values.
pub(crate) fn tuple_value_li(tuple: &TupleData<'_>) -> Vec<InboundValue> {
  tuple
    .col_li
    .iter()
    .map(|value| match value {
      TupleValue::Null => InboundValue::Null,
      TupleValue::Toast => InboundValue::Toast,
      TupleValue::Text(raw) => InboundValue::Payload {
        binary: false,
        data: raw.to_vec(),
      },
      TupleValue::Binary(raw) => InboundValue::Payload {
        binary: true,
        data: raw.to_vec(),
      },
    })
    .collect()
}

/// Converts decoded values into a row, rejecting `'u'` outside an update.
pub(crate) fn row_from_value_li(value_li: Vec<InboundValue>) -> Result<InboundRow> {
  let mut data_li = Vec::with_capacity(value_li.len());
  let mut binary_li = Vec::with_capacity(value_li.len());
  for value in value_li {
    match value {
      InboundValue::Payload { binary, data } => {
        data_li.push(Some(data));
        binary_li.push(binary);
      }
      InboundValue::Null => {
        data_li.push(None);
        binary_li.push(false);
      }
      InboundValue::Toast => {
        return Err(Error::Protocol(
          "'u' is only valid in the new tuple of an UPDATE".into(),
        ));
      }
    }
  }
  Ok(InboundRow {
    value_li: data_li,
    binary_li,
  })
}

/// Converts one tuple into a row, rejecting `'u'` outside an update.
pub(crate) fn row_from_tuple(tuple: &TupleData<'_>) -> Result<InboundRow> {
  row_from_value_li(tuple_value_li(tuple))
}

/// Identity column indices, rejecting a relation that has no identity at all.
pub(crate) fn identity_index_li(relation: &InboundRelation) -> Result<Vec<usize>> {
  let key_index_li = relation.key_index_li();
  if key_index_li.is_empty() {
    return Err(Error::Protocol(format!(
      "relation {} has no replica identity",
      relation.rel_id
    )));
  }
  Ok(key_index_li)
}

/// Builds the key-only row of a tuple in `key_index_li` order.
pub(crate) fn key_row(relation: &InboundRelation, value_li: &[InboundValue]) -> Result<InboundRow> {
  let key_index_li = identity_index_li(relation)?;
  let mut key_li = Vec::with_capacity(key_index_li.len());
  let mut binary_li = Vec::with_capacity(key_index_li.len());
  for index in key_index_li {
    let value = value_li
      .get(index)
      .ok_or_else(|| Error::Protocol("key tuple width mismatch".into()))?;
    match value {
      InboundValue::Payload { binary, data } => {
        key_li.push(Some(data.clone()));
        binary_li.push(*binary);
      }
      InboundValue::Null => {
        key_li.push(None);
        binary_li.push(false);
      }
      InboundValue::Toast => {
        return Err(Error::Protocol("'u' cannot appear in a key column".into()));
      }
    }
  }
  Ok(InboundRow {
    value_li: key_li,
    binary_li,
  })
}

/// Extracts the key-only row from an old tuple that may already be key width.
pub(crate) fn key_row_from_old(relation: &InboundRelation, row: &InboundRow) -> Result<InboundRow> {
  if row.value_li.len() == relation.col_li.len() {
    key_row_from_row(relation, row)
  } else {
    let key_index_li = identity_index_li(relation)?;
    if row.value_li.len() != key_index_li.len() {
      return Err(Error::Protocol("key tuple width mismatch".into()));
    }
    Ok(row.clone())
  }
}

/// Extracts the key-only row from a full-width tuple row.
pub(crate) fn key_row_from_row(relation: &InboundRelation, row: &InboundRow) -> Result<InboundRow> {
  let key_index_li = identity_index_li(relation)?;
  let mut key_li = Vec::with_capacity(key_index_li.len());
  let mut binary_li = Vec::with_capacity(key_index_li.len());
  for index in key_index_li {
    let value = row
      .value_li
      .get(index)
      .ok_or_else(|| Error::Protocol("key tuple width mismatch".into()))?;
    key_li.push(value.clone());
    binary_li.push(row.is_binary(index));
  }
  Ok(InboundRow {
    value_li: key_li,
    binary_li,
  })
}

/// Resolves a remote OID to a local SQL type.
pub(crate) fn resolve_wire_type(
  oid_map: &DynamicOidMap,
  remote_oid: u32,
) -> (Option<SqlType>, Option<SqlType>) {
  if let Some(elem) = oid_map.resolve_array_elem(remote_oid) {
    (Some(SqlType::AnyArray), Some(elem))
  } else if let Some(ext_ty) = oid_map.resolve(remote_oid) {
    (Some(ext_ty), None)
  } else if let Some(elem) = OidMap::element_type(Oid(remote_oid)) {
    (Some(SqlType::AnyArray), Some(elem))
  } else {
    (OidMap::from_oid(Oid(remote_oid)), None)
  }
}

/// Decodes one [`InboundRow`] into typed [`OwnedDatum`] values using `oid_map`.
pub fn decode_inbound_row(
  relation: &InboundRelation,
  row: &InboundRow,
  oid_map: &DynamicOidMap,
) -> Result<Vec<OwnedDatum>> {
  let mut out = Vec::with_capacity(relation.col_li.len());
  let mut buf = DecodeBuf::new();
  for (index, col) in relation.col_li.iter().enumerate() {
    let Some(raw) = row.value_li.get(index).and_then(Option::as_deref) else {
      out.push(OwnedDatum::Null);
      continue;
    };
    let is_bin = row.is_binary(index);
    let datum = if col.sql_type == Some(SqlType::AnyArray) {
      let arr = if is_bin {
        decode_pg_array_binary_with(raw, |elem_oid| {
          oid_map
            .resolve(elem_oid)
            .or(col.elem_type)
            .or_else(|| OidMap::from_oid(Oid(elem_oid)))
        })
      } else {
        decode_pg_array_text(col.elem_type.unwrap_or(SqlType::Text), raw)
      }
      .map_err(|err| Error::Protocol(err.to_string()))?;
      OwnedDatum::Array(arr)
    } else {
      let sql_type = col.sql_type.unwrap_or(SqlType::Text);
      let decoded = if is_bin {
        buf.decode_binary(sql_type, raw)
      } else {
        buf.decode_text(sql_type, raw)
      }
      .map_err(|err| Error::Protocol(err.to_string()))?;
      OwnedDatum::from(decoded)
    };
    out.push(datum);
  }
  Ok(out)
}

/// Builds the `(sql_type, elem_type)` pair of a `Relation` column.
pub(crate) fn relation_column(
  oid_map: &DynamicOidMap,
  column: &PgOutputColumn<'_>,
) -> InboundColumn {
  let (sql_type, elem_type) = resolve_wire_type(oid_map, column.data_type);
  InboundColumn {
    name: column.name.to_owned(),
    flag: column.flag,
    remote_oid: column.data_type,
    type_modifier: column.type_modifier,
    sql_type,
    elem_type,
  }
}

/// Parses one tab-delimited text COPY line with PostgreSQL escapes.
pub fn parse_text_copy_line(line: &[u8], expected_col_cnt: usize) -> Result<InboundRow> {
  let mut value_li = Vec::with_capacity(expected_col_cnt);
  for raw_field in line.split(|byte| *byte == b'\t') {
    if raw_field == b"\\N" {
      value_li.push(None);
    } else {
      let mut out = Vec::with_capacity(raw_field.len());
      let mut idx = 0_usize;
      while idx < raw_field.len() {
        if raw_field[idx] == b'\\' && idx + 1 < raw_field.len() {
          idx += 1;
          match raw_field[idx] {
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'v' => out.push(11),
            b'\\' => out.push(b'\\'),
            b'0'..=b'7' => {
              let mut val = raw_field[idx] - b'0';
              for _ in 0..2 {
                if let Some(&next) = raw_field.get(idx + 1)
                  && matches!(next, b'0'..=b'7')
                {
                  idx += 1;
                  val = val.wrapping_mul(8).wrapping_add(next - b'0');
                } else {
                  break;
                }
              }
              out.push(val);
            }
            b'x' => {
              if let Some(first) = raw_field.get(idx + 1).and_then(|b| hex_nibble(*b)) {
                idx += 1;
                let mut val = first;
                if let Some(second) = raw_field.get(idx + 1).and_then(|b| hex_nibble(*b)) {
                  idx += 1;
                  val = (val << 4) | second;
                }
                out.push(val);
              } else {
                out.push(b'x');
              }
            }
            other => out.push(other),
          }
        } else {
          out.push(raw_field[idx]);
        }
        idx += 1;
      }
      value_li.push(Some(out));
    }
  }
  if value_li.len() != expected_col_cnt {
    return Err(Error::Protocol("text COPY field count mismatch".into()));
  }
  Ok(InboundRow {
    value_li,
    binary_li: vec![false; expected_col_cnt],
  })
}

#[inline]
const fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

/// Decodes a `DataRow` body.
pub(crate) fn parse_data_row(raw: &[u8]) -> Result<Vec<Option<Vec<u8>>>> {
  let mut r = Reader::new(raw);
  let count = r.i16().ok_or_else(data_row_error)?;
  if count < 0 {
    return Err(Error::Protocol("negative column count".into()));
  }
  let count = usize::try_from(count).map_err(|_| Error::Protocol("invalid column count".into()))?;
  // Every remaining field needs at least its four-byte length, so an absurd
  // count can never drive an unbounded preallocation.
  let fit = r.remaining() / 4;
  let mut out = Vec::with_capacity(count.min(fit));
  for _ in 0..count {
    let len = r.i32().ok_or_else(data_row_error)?;
    match len {
      -1 => out.push(None),
      len if len < -1 => {
        return Err(Error::Protocol("invalid negative column length".into()));
      }
      _ => {
        let size =
          usize::try_from(len).map_err(|_| Error::Protocol("column length overflow".into()))?;
        let chunk = r.take(size).ok_or_else(data_row_error)?;
        out.push(Some(chunk.to_vec()));
      }
    }
  }
  if !r.is_empty() {
    return Err(Error::Protocol("trailing bytes in DataRow".into()));
  }
  Ok(out)
}

fn data_row_error() -> Error {
  Error::Protocol("data row truncated".into())
}

/// Extracts the primary message of an `ErrorResponse`.
pub(crate) fn error_text(raw: &[u8]) -> String {
  let mut pos = 0;
  let mut message = String::from("replication error");
  while pos < raw.len() {
    let tag = raw[pos];
    pos += 1;
    if tag == 0 {
      break;
    }
    let end = raw[pos..]
      .iter()
      .position(|byte| *byte == 0)
      .map_or(raw.len(), |offset| pos + offset);
    if tag == b'M' {
      message = String::from_utf8_lossy(raw.get(pos..end).unwrap_or_default()).into_owned();
    }
    pos = end.saturating_add(1);
  }
  message
}

/// Reads the optional text column `what`.
pub(crate) fn text(raw: Option<&[u8]>, what: &str) -> Result<String> {
  let raw = raw.ok_or_else(|| Error::Protocol(format!("{what} is null")))?;
  String::from_utf8(raw.to_vec()).map_err(|_| Error::Protocol(format!("{what} is not UTF-8")))
}

/// Quotes an identifier for a replication command.
pub(crate) fn quote_ident(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  out
}
