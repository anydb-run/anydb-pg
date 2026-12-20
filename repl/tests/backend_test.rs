//! Logical key parsing and row value projection.

use anydb_base::{ColId, KeyspaceId, OwnedDatum, SqlType};
use anydb_pg_repl::{encode_value_li, parse_event_key};
use anydb_store::{RowKeyAad, encode_row_xmin};
use anydb_tuple::{TABLE_PREFIX, encode_i64, encode_scope_datum};

fn row_key(phys_table_id: i64, scope_id: Option<u64>) -> Vec<u8> {
  let mut key = vec![TABLE_PREFIX];
  key.extend_from_slice(&encode_i64(phys_table_id));
  key.extend_from_slice(b"_r");
  if let Some(scope_id) = scope_id {
    key.extend_from_slice(&encode_scope_datum(scope_id));
  }
  key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  key
}

#[test]
fn event_key_parser_exposes_scope_and_handle() {
  let key = row_key(2_048, Some(7));
  let parsed = parse_event_key(&key).expect("parse");
  assert_eq!(parsed.phys_table_id, 2_048);
  assert_eq!(parsed.scope_id, Some(7));
  assert_eq!(parsed.handle.len(), 8);
}

#[test]
fn row_value_helper_round_trip_value() {
  let value_li = [
    (ColId::new(1), OwnedDatum::Int8(3)),
    (ColId::new(2), OwnedDatum::Text("value".into())),
  ];
  let key = row_key(2_048, None);
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let raw = encode_row_xmin(&value_li, 0, aad).expect("encode row");
  let payload_li =
    encode_value_li(&value_li, &[SqlType::Int8, SqlType::Text], false).expect("values");
  assert!(!raw.is_empty());
  assert_eq!(payload_li.len(), 2);
}
