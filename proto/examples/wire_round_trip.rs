//! Encode startup and query traffic, then decode it again.

use anydb_base::{Datum, SqlType};
use anydb_pg_proto::{
  AuthKind, DecodeBuf, FeMessage, FeStartupPacket, ProtoError, ProtocolVersion, Result,
  StartupParamBuilder, encode_array_binary, encode_datum_binary,
};

fn main() -> Result<()> {
  // Startup parameters borrow the builder, so keep it alive while the packet
  // is encoded.
  let mut builder = StartupParamBuilder::new();
  builder.insert("user", "alice")?;
  builder.insert("database", "app")?;
  builder.insert("application_name", "example")?;
  let startup = FeStartupPacket::StartupMessage {
    version: ProtocolVersion::new(3, 0),
    param: builder.as_param(),
  };
  let mut wire = Vec::new();
  startup.encode(&mut wire)?;
  let mut input = wire.as_slice();
  let parsed = FeStartupPacket::parse(&mut input)?.ok_or(ProtoError::BadValue("startup packet"))?;
  assert_eq!(parsed, startup, "startup packet round trip");

  // Query and Sync are two consecutive frames; the parser yields them one at a
  // time from the same borrowed input.
  let mut wire = Vec::new();
  FeMessage::Query { query: "SELECT 1" }.encode(&mut wire)?;
  FeMessage::Sync.encode(&mut wire)?;
  let mut input = wire.as_slice();
  let message = FeMessage::parse_with(&mut input, AuthKind::Password)?
    .ok_or(ProtoError::BadValue("query frame"))?;
  assert_eq!(message, FeMessage::Query { query: "SELECT 1" });
  let message = FeMessage::parse_with(&mut input, AuthKind::Password)?
    .ok_or(ProtoError::BadValue("sync frame"))?;
  assert_eq!(message, FeMessage::Sync);
  assert!(input.is_empty());

  // Extension integers use stable OIDs and big-endian binary values.
  let mut binary = Vec::new();
  encode_datum_binary(Datum::Int128(i128::MIN.into()), &mut binary)?;
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_binary(SqlType::Int128, &binary)?;
  assert_eq!(decoded, Datum::Int128(i128::MIN.into()));

  // One-dimensional arrays carry a dimension header, an element OID and a
  // length-prefixed payload per element.
  let value_li = [
    Datum::Int128(1_i128.into()),
    Datum::Null,
    Datum::Int128((-2_i128).into()),
  ];
  let mut binary = Vec::new();
  encode_array_binary(SqlType::Int128, &value_li, &mut binary)?;
  let decoded = anydb_pg_proto::decode_array_binary(SqlType::Int128, &binary)?;
  assert_eq!(decoded.len(), 3);

  Ok(())
}
