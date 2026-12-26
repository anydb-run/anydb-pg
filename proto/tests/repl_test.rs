//! Round-trip tests for streaming replication and the `pgoutput` codec.

use std::str::FromStr;

use anydb_base::SqlType;
use anydb_pg_proto::{
  BeMessage, COLUMN_FLAG_PART_OF_KEY, DynamicOidMap, FeStartupPacket, OldTuple, PgLsn,
  PgOutputColumn, PgOutputError, PgOutputMsg, PgOutputVersion, ProtoError, ReplMsg, Result,
  TupleData, TupleValue,
};

/// Re-encodes a parsed replication frame and checks it against the original.
fn repl_round_trip(msg: &ReplMsg<'_>) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  msg.encode(&mut out)?;
  let parsed = ReplMsg::parse(&out)?;
  let mut again = Vec::new();
  parsed.encode(&mut again)?;
  assert_eq!(out, again);
  Ok(out)
}

/// Re-encodes a parsed `pgoutput` message and checks it against the original.
fn pg_round_trip(version: PgOutputVersion, msg: &PgOutputMsg<'_>) -> Result<Vec<u8>> {
  pg_round_trip_mode(version, false, msg)
}

/// Re-encodes a parsed `pgoutput` message with explicit streaming flag.
fn pg_round_trip_mode(
  version: PgOutputVersion,
  in_streaming: bool,
  msg: &PgOutputMsg<'_>,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  msg.encode(version, &mut out)?;
  let parsed = PgOutputMsg::parse_in_stream(version, in_streaming, &out)?;
  let mut again = Vec::new();
  parsed.encode(version, &mut again)?;
  assert_eq!(out, again);
  Ok(out)
}

#[test]
fn copy_both_frame_round_trip() -> Result<()> {
  let data = [1u8, 2, 3, 4];
  let xlog = ReplMsg::XLogData {
    wal_start: 0x1_0000_0028,
    wal_end: 0x1_0000_0040,
    send_time: 800_000_000_000_000,
    data: &data,
  };
  let raw = repl_round_trip(&xlog)?;
  assert_eq!(raw[0], b'w');
  assert_eq!(raw.len(), 1 + 8 + 8 + 8 + data.len());

  let keepalive = ReplMsg::PrimaryKeepalive {
    wal_end: 42,
    send_time: 7,
    reply_requested: true,
  };
  let raw = repl_round_trip(&keepalive)?;
  assert_eq!(raw[0], b'k');
  assert_eq!(raw.len(), 18);

  let standby = ReplMsg::StandbyStatusUpdate {
    write_lsn: 1,
    flush_lsn: 2,
    apply_lsn: 3,
    reply_time: 4,
    reply_requested: false,
  };
  let raw = repl_round_trip(&standby)?;
  assert_eq!(raw[0], b'r');
  assert_eq!(raw.len(), 34);

  let feedback = ReplMsg::HotStandbyFeedback {
    send_time: 9,
    xmin: 10,
    xmin_epoch: 11,
    catalog_xmin: 12,
    catalog_xmin_epoch: 13,
  };
  let raw = repl_round_trip(&feedback)?;
  assert_eq!(raw[0], b'h');
  assert_eq!(raw.len(), 25);
  Ok(())
}

fn relation_msg() -> PgOutputMsg<'static> {
  PgOutputMsg::Relation {
    rel_id: 16_384,
    nspname: "public",
    relname: "items",
    replica_identity: b'd',
    col_li: vec![
      PgOutputColumn {
        flag: COLUMN_FLAG_PART_OF_KEY,
        name: "id",
        data_type: 23,
        type_modifier: -1,
      },
      PgOutputColumn {
        flag: 0,
        name: "payload",
        data_type: 25,
        type_modifier: -1,
      },
    ],
    stream_xid: None,
  }
}

fn tuple_msg() -> TupleData<'static> {
  TupleData {
    col_li: vec![
      TupleValue::Text(b"1"),
      TupleValue::Null,
      TupleValue::Toast,
      TupleValue::Binary(b"\x00\x01"),
    ],
  }
}

#[test]
fn pgoutput_v1_round_trip() -> Result<()> {
  let version = PgOutputVersion::V1;
  let begin = PgOutputMsg::Begin {
    final_lsn: 100,
    commit_time: 200,
    xid: 300,
  };
  pg_round_trip(version, &begin)?;

  let commit = PgOutputMsg::Commit {
    flag: 0,
    commit_lsn: 100,
    end_lsn: 120,
    commit_time: 200,
  };
  pg_round_trip(version, &commit)?;

  let origin = PgOutputMsg::Origin {
    origin_lsn: 9,
    name: "publisher",
  };
  pg_round_trip(version, &origin)?;

  let type_msg = PgOutputMsg::Type {
    remote_oid: 16_400,
    nspname: "public",
    typname: "vector",
    stream_xid: None,
  };
  pg_round_trip(version, &type_msg)?;

  let message = PgOutputMsg::Message {
    stream_xid: None,
    flag: 1,
    lsn: 42,
    prefix: "anydb",
    content: b"payload",
  };
  let raw = pg_round_trip(version, &message)?;
  assert_eq!(raw[0], b'M');

  // An empty logical message body is encoded with a zero length; PostgreSQL
  // never writes a negative payload length here.
  let empty_message = PgOutputMsg::Message {
    stream_xid: None,
    flag: 0,
    lsn: 43,
    prefix: "anydb",
    content: b"",
  };
  pg_round_trip(version, &empty_message)?;

  let relation = relation_msg();
  let raw = pg_round_trip(version, &relation)?;
  assert_eq!(raw[0], b'R');

  let insert = PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: 16_384,
    tuple: tuple_msg(),
  };
  let raw = pg_round_trip(version, &insert)?;
  assert_eq!(raw[0], b'I');

  let update = PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 16_384,
    old: Some(OldTuple::Full(TupleData {
      col_li: vec![TupleValue::Text(b"old")],
    })),
    tuple: tuple_msg(),
  };
  pg_round_trip(version, &update)?;

  let update_key = PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 16_384,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    })),
    tuple: tuple_msg(),
  };
  pg_round_trip(version, &update_key)?;

  let update_new_only = PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 16_384,
    old: None,
    tuple: tuple_msg(),
  };
  pg_round_trip(version, &update_new_only)?;

  let delete = PgOutputMsg::Delete {
    stream_xid: None,
    rel_id: 16_384,
    old: OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    }),
  };
  pg_round_trip(version, &delete)?;

  let truncate = PgOutputMsg::Truncate {
    stream_xid: None,
    opt: 1,
    rel_id_li: vec![16_384, 16_385],
  };
  pg_round_trip(version, &truncate)?;
  Ok(())
}

#[test]
fn pgoutput_v2_streaming_round_trip() -> Result<()> {
  let version = PgOutputVersion::V2;
  pg_round_trip(
    version,
    &PgOutputMsg::StreamStart {
      xid: 7,
      first_seg: 1,
    },
  )?;
  pg_round_trip(version, &PgOutputMsg::StreamStop)?;
  pg_round_trip(
    version,
    &PgOutputMsg::StreamCommit {
      xid: 7,
      flag: 0,
      commit_lsn: 10,
      end_lsn: 20,
      commit_time: 30,
    },
  )?;

  // Inside a streaming block, `Relation`, `Type`, and `Message` place `Int32(xid)` right after the tag byte.
  let relation = PgOutputMsg::Relation {
    stream_xid: Some(9),
    rel_id: 16_384,
    nspname: "public",
    relname: "items",
    replica_identity: b'd',
    col_li: Vec::new(),
  };
  let raw = pg_round_trip_mode(version, true, &relation)?;
  assert_eq!(&raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(raw.len(), 1 + 4 + 4 + 7 + 6 + 1 + 2);
  let ty = PgOutputMsg::Type {
    stream_xid: Some(9),
    remote_oid: 16_400,
    nspname: "public",
    typname: "vector",
  };
  let ty_raw = pg_round_trip_mode(version, true, &ty)?;
  assert_eq!(&ty_raw[1..5], &9_u32.to_be_bytes());
  let streamed_message = PgOutputMsg::Message {
    stream_xid: Some(9),
    flag: 1,
    lsn: 44,
    prefix: "anydb",
    content: b"streamed",
  };
  let msg_raw = pg_round_trip_mode(version, true, &streamed_message)?;
  assert_eq!(&msg_raw[1..5], &9_u32.to_be_bytes());

  // Streamed DML carries the same leading `Int32(xid)` as metadata messages.
  let insert = PgOutputMsg::Insert {
    stream_xid: Some(9),
    rel_id: 16_384,
    tuple: tuple_msg(),
  };
  let insert_raw = pg_round_trip_mode(version, true, &insert)?;
  assert_eq!(&insert_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(insert_raw[0], b'I');

  let update = PgOutputMsg::Update {
    stream_xid: Some(9),
    rel_id: 16_384,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    })),
    tuple: tuple_msg(),
  };
  let update_raw = pg_round_trip_mode(version, true, &update)?;
  assert_eq!(&update_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(update_raw[0], b'U');

  let delete = PgOutputMsg::Delete {
    stream_xid: Some(9),
    rel_id: 16_384,
    old: OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    }),
  };
  let delete_raw = pg_round_trip_mode(version, true, &delete)?;
  assert_eq!(&delete_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(delete_raw[0], b'D');

  let truncate = PgOutputMsg::Truncate {
    stream_xid: Some(9),
    opt: 1,
    rel_id_li: vec![16_384],
  };
  let truncate_raw = pg_round_trip_mode(version, true, &truncate)?;
  assert_eq!(&truncate_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(truncate_raw[0], b'T');

  let abort = PgOutputMsg::StreamAbort {
    xid: 7,
    subxid: 8,
    abort_lsn: None,
    abort_time: None,
  };
  let v2_raw = pg_round_trip(version, &abort)?;

  let abort_v4 = PgOutputMsg::StreamAbort {
    xid: 7,
    subxid: 8,
    abort_lsn: Some(0x1_0000_0000),
    abort_time: Some(-5),
  };
  let v4_raw = pg_round_trip(PgOutputVersion::V4, &abort_v4)?;
  assert_eq!(v4_raw.len() - v2_raw.len(), 16);
  assert_eq!(v4_raw.len(), 1 + 24);

  // A version 1 stream must reject a streaming message.
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &v2_raw),
    Err(PgOutputError::BadValue("pgoutput protocol version"))
  ));
  Ok(())
}

#[test]
fn pgoutput_v3_two_phase_round_trip() -> Result<()> {
  let version = PgOutputVersion::V3;
  pg_round_trip(
    version,
    &PgOutputMsg::BeginPrepare {
      final_lsn: 10,
      end_lsn: 15,
      prepare_time: 20,
      xid: 30,
      gid: "gid-0",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::Prepare {
      flag: 0,
      prepare_lsn: 1,
      end_lsn: 2,
      prepare_time: 3,
      xid: 4,
      gid: "gid-1",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::CommitPrepared {
      flag: 1,
      commit_lsn: 2,
      end_lsn: 3,
      commit_time: 4,
      xid: 5,
      gid: "gid-2",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::RollbackPrepared {
      flag: 1,
      prepare_end_lsn: 2,
      rollback_end_lsn: 3,
      prepare_time: 4,
      rollback_time: 5,
      xid: 6,
      gid: "gid-3",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::StreamPrepare {
      flag: 0,
      prepare_lsn: 8,
      end_lsn: 9,
      prepare_time: 10,
      xid: 7,
      gid: "gid-4",
    },
  )?;

  let prepare = PgOutputMsg::Prepare {
    flag: 0,
    prepare_lsn: 1,
    end_lsn: 2,
    prepare_time: 3,
    xid: 4,
    gid: "gid-1",
  };
  let mut raw = Vec::new();
  prepare.encode(version, &mut raw)?;
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V2, &raw),
    Err(PgOutputError::BadValue("pgoutput protocol version"))
  ));
  Ok(())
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
fn pg_lsn_display_and_parse() -> Result<()> {
  let lsn = PgLsn::new(0x1A2B_3C4D_0000_0001);
  assert_eq!(lsn.to_string(), "1A2B3C4D/00000001");
  assert_eq!(PgLsn::from_str("1A2B3C4D/1")?, lsn);
  assert_eq!(PgLsn::from_str("0/0")?, PgLsn::new(0));
  assert!(matches!(
    PgLsn::from_str("1A2B3C4D"),
    Err(PgOutputError::BadValue("pg lsn"))
  ));
  assert!(matches!(
    PgLsn::from_str("100000000/1"),
    Err(PgOutputError::BadValue("pg lsn"))
  ));
  Ok(())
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
fn pgoutput_tuple_slices_borrow_the_wire() -> Result<()> {
  let tuple = TupleData {
    col_li: vec![
      TupleValue::Text(b"hello"),
      TupleValue::Binary(b"\x00\x01\x02"),
    ],
  };
  let msg = PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: 9,
    tuple,
  };
  let mut wire = Vec::new();
  msg.encode(PgOutputVersion::V1, &mut wire)?;
  let base = wire.as_ptr() as usize;
  let end = base + wire.len();
  let in_wire = |raw: &[u8]| {
    let start = raw.as_ptr() as usize;
    start >= base && start + raw.len() <= end
  };
  let PgOutputMsg::Insert { tuple, .. } = PgOutputMsg::parse(PgOutputVersion::V1, &wire)? else {
    return Err(ProtoError::BadValue("insert message"));
  };
  match tuple.col_li.as_slice() {
    [TupleValue::Text(text), TupleValue::Binary(raw)] => {
      assert!(in_wire(text), "text value must borrow the frame");
      assert!(in_wire(raw), "binary value must borrow the frame");
      assert_eq!(*text, b"hello".as_slice());
      assert_eq!(*raw, b"\x00\x01\x02".as_slice());
    }
    _ => return Err(ProtoError::BadValue("tuple value")),
  }
  Ok(())
}

#[test]
fn pgoutput_truncated_frames_report_errors() -> Result<()> {
  let msg = PgOutputMsg::Insert {
    stream_xid: Some(3),
    rel_id: 7,
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"abc"), TupleValue::Binary(b"\x00\x01")],
    },
  };
  let mut wire = Vec::new();
  msg.encode(PgOutputVersion::V2, &mut wire)?;
  for cut in 0..wire.len() {
    assert!(
      PgOutputMsg::parse_in_stream(PgOutputVersion::V2, true, &wire[..cut]).is_err(),
      "truncated at {cut} bytes must fail"
    );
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
