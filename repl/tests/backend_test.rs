//! Logical key parsing and row value projection.

use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_pg_repl::{encode_value_li, parse_event_key};
use anydb_spi_type::KeyspaceId;
use anydb_store::encode_row_xmin;
use anydb_tuple::{RowKeyAad, record_prefix_arr};

fn row_key(phys_table_id: i64) -> Vec<u8> {
  let mut key = record_prefix_arr(phys_table_id).to_vec();
  key.extend_from_slice(b"\x00\x00\x00\x00\x00\x00\x00\x01");
  key
}

#[test]
fn event_key_parser_exposes_handle() {
  let key = row_key(4_096);
  let parsed = parse_event_key(&key).expect("parse");
  assert_eq!(parsed.phys_table_id, 4_096);
  assert_eq!(parsed.handle.len(), 8);
}

#[test]
fn row_value_helper_round_trip_value() {
  let value_li = [
    (ColId::new(1), OwnedDatum::Int8(3)),
    (ColId::new(2), OwnedDatum::Text("value".into())),
  ];
  let key = row_key(4_096);
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let raw = encode_row_xmin(&value_li, 0, aad).expect("encode row");
  let payload_li =
    encode_value_li(&value_li, &[SqlType::Int8, SqlType::Text], false).expect("values");
  assert!(!raw.is_empty());
  assert_eq!(payload_li.len(), 2);
}
