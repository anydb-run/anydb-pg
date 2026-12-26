//! Integration tests for `anydb_pg_proto` startup/backend secret extensions and `DynamicOidMap`.

use anydb_base::SqlType;
use anydb_pg_proto::{
  BeMessage, DynamicOidMap, FeStartupPacket, PgOutputError, PgOutputMsg, PgOutputVersion,
  ProtoError, Result,
};

/// Re-encodes a parsed `pgoutput` message and checks it against the original.
fn pg_round_trip(version: PgOutputVersion, msg: &PgOutputMsg<'_>) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  msg.encode(version, &mut out)?;
  let parsed = PgOutputMsg::parse(version, &out)?;
  let mut again = Vec::new();
  parsed.encode(version, &mut again)?;
  assert_eq!(out, again);
  Ok(out)
}

#[test]
fn dynamic_oid_map_resolves_extension_type() {
  let mut map = DynamicOidMap::new();
  assert!(map.is_empty());
  assert_eq!(
    map.learn(16_400, "vector").map(|sql_type| sql_type.name()),
    Some("vector")
  );
  assert_eq!(
    map.learn(16_401, "i8").map(|sql_type| sql_type.name()),
    Some("i8")
  );
  assert_eq!(
    map.learn(16_402, "u128").map(|sql_type| sql_type.name()),
    Some("u128")
  );
  assert_eq!(map.learn(16_403, "int4"), None);
  assert_eq!(map.len(), 3);
  assert_eq!(map.oid_of("vector"), Some(16_400));
  assert!(map.resolve(16_400).is_some());
  assert!(map.resolve(16_403).is_none());
}

#[test]
fn dynamic_oid_replacement_preserves_only_the_current_element() {
  let mut map = DynamicOidMap::new();
  let oid = 16_404;
  assert_eq!(map.learn(oid, "_vector"), Some(SqlType::AnyArray));
  assert_eq!(map.resolve_array_elem(oid), Some(SqlType::Vector));
  assert_eq!(
    map.insert_array(oid, "_i8", SqlType::Int1),
    Some(SqlType::Vector)
  );
  assert_eq!(
    map.insert(oid, "vector", SqlType::Vector),
    Some(SqlType::AnyArray)
  );
  assert_eq!(map.resolve_array_elem(oid), None);
  assert_eq!(map.resolve(oid), Some(SqlType::Vector));
  assert_eq!(map.insert_array(oid, "_i8", SqlType::Int1), None);
  assert_eq!(map.resolve(oid), Some(SqlType::AnyArray));
  assert_eq!(map.resolve_array_elem(oid), Some(SqlType::Int1));
  assert_eq!(map.len(), 1);
}

#[test]
fn cancel_request_v32_variable_secret() -> Result<()> {
  let secret = [0x5Au8; 64];
  let packet = FeStartupPacket::CancelRequest {
    process_id: 99,
    secret: &secret,
  };
  let mut buf = Vec::new();
  packet.encode(&mut buf)?;
  assert_eq!(buf.len(), 12 + secret.len());

  let mut input = buf.as_slice();
  let parsed = FeStartupPacket::parse(&mut input)?.ok_or(ProtoError::BadValue("cancel packet"))?;
  match parsed {
    FeStartupPacket::CancelRequest {
      process_id,
      secret: parsed_secret,
    } => {
      assert_eq!(process_id, 99);
      assert_eq!(parsed_secret, secret.as_slice());
    }
    _ => return Err(ProtoError::BadValue("cancel packet")),
  }

  // A three-byte secret is below the protocol minimum.
  let short = FeStartupPacket::CancelRequest {
    process_id: 1,
    secret: &[1, 2, 3],
  };
  let mut buf = Vec::new();
  assert!(matches!(
    short.encode(&mut buf),
    Err(ProtoError::BadValue("cancel secret"))
  ));
  Ok(())
}

#[test]
fn backend_key_data_variable_secret() -> Result<()> {
  let v3 = BeMessage::backend_key_data_v3(7, -9);
  let mut buf = Vec::new();
  v3.encode(&mut buf)?;
  assert_eq!(buf.len(), 13);
  assert_eq!(BeMessage::parse_frame(&buf)?, v3);

  let secret = vec![0xA5u8; 256];
  let long = BeMessage::BackendKeyData {
    process_id: 7,
    secret: secret.clone().into(),
  };
  let mut buf = Vec::new();
  long.encode(&mut buf)?;
  assert_eq!(buf.len(), 1 + 4 + 4 + 256);
  match BeMessage::parse_frame(&buf)? {
    BeMessage::BackendKeyData {
      process_id,
      secret: parsed,
    } => {
      assert_eq!(process_id, 7);
      assert_eq!(parsed.as_ref(), secret.as_slice());
    }
    _ => return Err(ProtoError::BadValue("backend key data")),
  }
  Ok(())
}

#[test]
fn ar101_04_truncate_over_field_limit_and_negative_message_len() -> Result<()> {
  let rel_id_li: Vec<u32> = (10_000..12_000).collect();
  let truncate = PgOutputMsg::Truncate {
    stream_xid: None,
    opt: 0x03,
    rel_id_li,
  };
  let wire = pg_round_trip(PgOutputVersion::V1, &truncate)?;
  assert_eq!(PgOutputMsg::parse(PgOutputVersion::V1, &wire)?, truncate);

  let mut bad_wire = vec![b'M', 0];
  bad_wire.extend_from_slice(&1_u64.to_be_bytes());
  bad_wire.extend_from_slice(b"p\0");
  bad_wire.extend_from_slice(&(-1_i32).to_be_bytes());
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &bad_wire),
    Err(PgOutputError::BadNumber("logical message length", -1))
  ));
  Ok(())
}
