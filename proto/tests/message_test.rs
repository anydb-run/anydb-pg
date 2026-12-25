//! Wire message round trips, framing and hostile input handling.

mod common;

use std::borrow::Cow;

use anydb_base::{Error, Oid, OidMap, SqlType};
use anydb_pg_proto::{
  AuthKind, BeMessage, BindBody, BindMessage, CloseMessage, CopyResponse, DescribeMessage,
  ErrorResponse, ExecuteMessage, FeMessage, FeStartupPacket, FieldDescription, FormatCode,
  PROTOCOL_VERSION_3, ParseBody, ParseMessage, PasswordMessage, ProtoError, ProtocolVersion,
  SaslInitialResponse, SaslResponse, Severity, SqlState, StartupParamBuilder, StatementOrPortal,
  TransactionStatus, decode_bind_into, decode_parse_into, md5_password,
};

fn fe_round_trip(message: FeMessage<'_>, auth: AuthKind) {
  let mut buf = Vec::new();
  message.encode(&mut buf).unwrap();
  let mut input = buf.as_slice();
  let parsed = FeMessage::parse_with(&mut input, auth).unwrap().unwrap();
  assert_eq!(parsed, message);
  assert!(input.is_empty());
}

fn be_round_trip(message: BeMessage<'_>) {
  let mut buf = Vec::new();
  message.encode(&mut buf).unwrap();
  let mut input = buf.as_slice();
  let parsed = BeMessage::parse(&mut input).unwrap().unwrap();
  assert!(input.is_empty());
  let mut again = Vec::new();
  parsed.encode(&mut again).unwrap();
  assert_eq!(again, buf);
}

#[test]
fn extended_frames_decode_stay_inline() {
  let mut buf = Vec::new();
  FeMessage::Bind(
    BindMessage {
      portal: "p1",
      statement: "s1",
      param_format_li: vec![FormatCode::Binary, FormatCode::Text].into(),
      param_li: vec![Some(&b"aa"[..]), None, Some(&b"ccc"[..])].into(),
      result_format_li: vec![FormatCode::Binary].into(),
    }
    .into(),
  )
  .encode(&mut buf)
  .unwrap();
  let FeMessage::Bind(bind) = FeMessage::parse_frame(&buf, AuthKind::Password).unwrap() else {
    panic!("the frame must decode as Bind");
  };
  let BindBody::Full(bind) = bind else {
    panic!("a non-empty bind must decode as the full form");
  };
  assert!(!bind.param_format_li.spilled(), "formats must stay inline");
  assert!(!bind.param_li.spilled(), "parameters must stay inline");
  assert!(!bind.result_format_li.spilled(), "formats must stay inline");

  let mut buf = Vec::new();
  FeMessage::Parse(
    ParseMessage {
      statement: "s1",
      query: "SELECT $1, $2",
      param_oid_li: vec![Oid::new(OidMap::INT4), Oid::new(OidMap::INT4)].into(),
    }
    .into(),
  )
  .encode(&mut buf)
  .unwrap();
  let FeMessage::Parse(parse) = FeMessage::parse_frame(&buf, AuthKind::Password).unwrap() else {
    panic!("the frame must decode as Parse");
  };
  let ParseBody::Full(parse) = parse else {
    panic!("a parameterised parse must decode as the full form");
  };
  assert!(!parse.param_oid_li.spilled(), "OIDs must stay inline");
}

#[test]
fn frontend_round_trip() {
  fe_round_trip(FeMessage::Query { query: "SELECT 1" }, AuthKind::Password);
  fe_round_trip(
    FeMessage::Parse(
      ParseMessage {
        statement: "s1",
        query: "SELECT $1::int4",
        param_oid_li: vec![Oid::new(OidMap::INT4)].into(),
      }
      .into(),
    ),
    AuthKind::Password,
  );
  fe_round_trip(
    FeMessage::Bind(
      BindMessage {
        portal: "p1",
        statement: "s1",
        param_format_li: vec![FormatCode::Binary].into(),
        param_li: vec![Some(&[0_u8, 0, 0, 7][..]), None].into(),
        result_format_li: vec![].into(),
      }
      .into(),
    ),
    AuthKind::Password,
  );
  fe_round_trip(
    FeMessage::Describe(DescribeMessage {
      target: StatementOrPortal::Statement,
      name: "s1",
    }),
    AuthKind::Password,
  );
  fe_round_trip(
    FeMessage::Execute(ExecuteMessage {
      portal: "p1",
      max_row: 42,
    }),
    AuthKind::Password,
  );
  fe_round_trip(
    FeMessage::Close(CloseMessage {
      target: StatementOrPortal::Portal,
      name: "p1",
    }),
    AuthKind::Password,
  );
  fe_round_trip(FeMessage::Sync, AuthKind::Password);
  fe_round_trip(FeMessage::Flush, AuthKind::Password);
  fe_round_trip(FeMessage::Terminate, AuthKind::Password);
  fe_round_trip(FeMessage::CopyData(b"payload"), AuthKind::Password);
  fe_round_trip(FeMessage::CopyDone, AuthKind::Password);
  fe_round_trip(FeMessage::CopyFail { message: "bad" }, AuthKind::Password);
  fe_round_trip(
    FeMessage::PasswordMessage(PasswordMessage {
      password: b"secret",
    }),
    AuthKind::Password,
  );
  fe_round_trip(
    FeMessage::SaslInitialResponse(SaslInitialResponse {
      mechanism: "SCRAM-SHA-256",
      data: Some(b"n,,n=,r=abc"),
    }),
    AuthKind::SaslInitial,
  );
  fe_round_trip(
    FeMessage::SaslInitialResponse(SaslInitialResponse {
      mechanism: "SCRAM-SHA-256",
      data: None,
    }),
    AuthKind::SaslInitial,
  );
  fe_round_trip(
    FeMessage::SaslResponse(SaslResponse {
      data: b"c=biws,r=abc,p=xyz",
    }),
    AuthKind::SaslResponse,
  );
}

#[test]
fn backend_round_trip() {
  be_round_trip(BeMessage::AuthenticationOk);
  be_round_trip(BeMessage::AuthenticationCleartextPassword);
  be_round_trip(BeMessage::AuthenticationMd5Password { salt: [1, 2, 3, 4] });
  be_round_trip(BeMessage::AuthenticationSasl {
    method_li: Cow::Borrowed(&["SCRAM-SHA-256"]),
  });
  be_round_trip(BeMessage::AuthenticationSaslContinue {
    data: b"r=abc,s=c2FsdA==,i=4096",
  });
  be_round_trip(BeMessage::AuthenticationSaslFinal {
    data: b"v=signature",
  });
  be_round_trip(BeMessage::ParameterStatus {
    name: "server_version",
    value: "19.0",
  });
  be_round_trip(BeMessage::backend_key_data_v3(1234, -99));
  be_round_trip(BeMessage::ReadyForQuery {
    status: TransactionStatus::InTransaction,
  });
  be_round_trip(BeMessage::CommandComplete { tag: "SELECT 1" });
  be_round_trip(BeMessage::EmptyQueryResponse);
  be_round_trip(BeMessage::ParseComplete);
  be_round_trip(BeMessage::BindComplete);
  be_round_trip(BeMessage::CloseComplete);
  be_round_trip(BeMessage::NoData);
  be_round_trip(BeMessage::PortalSuspended);
  be_round_trip(BeMessage::ParameterDescription(Cow::Borrowed(&[
    Oid::new(OidMap::INT4),
    Oid::new(OidMap::TEXT),
  ])));
  be_round_trip(BeMessage::NotificationResponse {
    process_id: 7,
    channel: "jobs",
    payload: "done",
  });
  be_round_trip(BeMessage::NegotiateProtocolVersion {
    version: ProtocolVersion::new(3, 2),
    unrecognized_option_li: Cow::Borrowed(&["_pq_.foo"]),
  });

  let field_li = [
    FieldDescription::new("id", SqlType::Int4, FormatCode::Binary),
    FieldDescription::new("name", SqlType::Text, FormatCode::Text),
    FieldDescription::new_array("tags", SqlType::Text, FormatCode::Text).unwrap(),
  ];
  be_round_trip(BeMessage::RowDescription(Cow::Borrowed(&field_li)));

  let column_li = [Some(&b"abc"[..]), None];
  be_round_trip(BeMessage::DataRow(Cow::Borrowed(&column_li)));

  let copy = CopyResponse {
    binary: true,
    column_format_li: Cow::Borrowed(&[FormatCode::Binary, FormatCode::Text]),
  };
  be_round_trip(BeMessage::CopyInResponse(copy.clone()));
  be_round_trip(BeMessage::CopyOutResponse(copy.clone()));
  be_round_trip(BeMessage::CopyBothResponse(copy));
  be_round_trip(BeMessage::CopyData(b"1\t2\n"));
  be_round_trip(BeMessage::CopyDone);
  be_round_trip(BeMessage::CopyFail {
    message: "client abort",
  });

  let mut error = ErrorResponse::new(Severity::Fatal, SqlState::INVALID_PASSWORD, "bad password");
  error.detail = Some("role \"x\"");
  error.hint = Some("check it");
  error.position = Some(12);
  error.internal_position = Some(3);
  error.internal_query = Some("SELECT");
  error.where_ctx = Some("PL/pgSQL");
  error.schema = Some("public");
  error.table = Some("t");
  error.column = Some("c");
  error.data_type = Some("int4");
  error.constraint = Some("pk");
  error.file = Some("auth.c");
  error.line = Some(42);
  error.routine = Some("CheckPassword");
  be_round_trip(BeMessage::ErrorResponse(Box::new(error.clone())));
  be_round_trip(BeMessage::NoticeResponse(Box::new(error)));
  be_round_trip(BeMessage::NoticeResponse(Box::new(ErrorResponse::new(
    Severity::Debug3,
    SqlState::INTERNAL_ERROR,
    "debug",
  ))));
}

#[test]
fn startup_round_trip() {
  let mut builder = StartupParamBuilder::new();
  builder.insert("user", "alice").unwrap();
  builder.insert("database", "app").unwrap();
  builder.insert("options", "-c search_path=public").unwrap();
  builder.insert("application_name", "anydb-cli").unwrap();
  let param = builder.as_param();
  assert_eq!(param.len(), 4);
  assert_eq!(param.user(), Some("alice"));
  assert_eq!(param.database(), Some("app"));
  assert_eq!(param.option(), Some("-c search_path=public"));
  assert_eq!(param.application_name(), Some("anydb-cli"));

  let packet = FeStartupPacket::StartupMessage {
    version: ProtocolVersion::new(3, 0),
    param,
  };
  let mut buf = Vec::new();
  packet.encode(&mut buf).unwrap();
  let mut input = buf.as_slice();
  let parsed = FeStartupPacket::parse(&mut input).unwrap().unwrap();
  assert_eq!(parsed, packet);
  assert!(input.is_empty());

  let secret = (-7i32).to_be_bytes();
  let cancel = FeStartupPacket::CancelRequest {
    process_id: 99,
    secret: &secret,
  };
  let mut buf = Vec::new();
  cancel.encode(&mut buf).unwrap();
  assert_eq!(buf.len(), 16);
  let mut input = buf.as_slice();
  assert_eq!(FeStartupPacket::parse(&mut input).unwrap().unwrap(), cancel);

  let ssl = FeStartupPacket::SslRequest { direct: false };
  let mut buf = Vec::new();
  ssl.encode(&mut buf).unwrap();
  assert_eq!(buf.len(), 8);
  let mut input = buf.as_slice();
  assert_eq!(FeStartupPacket::parse(&mut input).unwrap().unwrap(), ssl);

  let gss = FeStartupPacket::GssEncRequest;
  let mut buf = Vec::new();
  gss.encode(&mut buf).unwrap();
  let mut input = buf.as_slice();
  assert_eq!(FeStartupPacket::parse(&mut input).unwrap().unwrap(), gss);
}

#[test]
fn startup_direct_tls_is_not_consumed() {
  let buf = [0x16, 0x03, 0x01, 0x00, 0x10];
  let mut input = buf.as_slice();
  let parsed = FeStartupPacket::parse(&mut input).unwrap().unwrap();
  assert_eq!(parsed, FeStartupPacket::SslRequest { direct: true });
  assert_eq!(input, buf.as_slice());
}

#[test]
fn parameter_counts_are_bounded() {
  // The 16-bit count is unsigned, so `0xffff` is the legitimate 65,535
  // maximum; a truncated body then fails on the missing OIDs.
  let raw = [b'P', 0, 0, 0, 8, 0, 0, 0xff, 0xff];
  let mut input = raw.as_slice();
  assert!(matches!(
    FeMessage::parse(&mut input),
    Err(ProtoError::Eof { .. })
  ));

  // `Bind` with a huge format/param count must fail cleanly on truncated body
  // without reserving memory for unreceived entries.
  let raw_fmt = [b'B', 0, 0, 0, 8, 0, 0, 0xff, 0xff];
  let mut input_fmt = raw_fmt.as_slice();
  assert!(matches!(
    FeMessage::parse(&mut input_fmt),
    Err(ProtoError::Eof { need: 2, got: 0 })
  ));
  let raw = [b'B', 0, 0, 0, 10, 0, 0, 0, 0, 0xff, 0xff];
  let mut input = raw.as_slice();
  assert!(matches!(
    FeMessage::parse(&mut input),
    Err(ProtoError::Eof { need: 4, got: 0 })
  ));
}

#[test]
fn malformed_frames_never_panic() {
  let probe = |raw: &[u8]| {
    let mut input = raw;
    let _ = FeMessage::parse(&mut input);
    let mut input = raw;
    let _ = BeMessage::parse(&mut input);
    let mut input = raw;
    let _ = FeStartupPacket::parse(&mut input);
  };

  probe(&[]);
  probe(b"Q");
  probe(&[b'Q', 0, 0, 0, 0]);
  probe(&[b'Q', 0xff, 0xff, 0xff, 0xff]);
  probe(&[b'Q', 0, 0, 0, 5, 0]);
  probe(&[b'B', 0, 0, 0, 4]);
  probe(&[b'R', 0, 0, 0, 4]);
  probe(&[0, 0, 0, 3]);
  probe(&[0, 0, 0, 7, 0, 0, 0, 0]);
  probe(&[0, 0, 0, 8, 0, 0, 0, 0]);

  for tag in 0u8..=u8::MAX {
    for len in [0u32, 4, 5, 0xffff_ffff] {
      let mut raw = [tag, 0, 0, 0, 0];
      raw[1..].copy_from_slice(&len.to_be_bytes());
      probe(&raw);
    }
  }

  let mut buf = Vec::new();
  FeMessage::Bind(
    BindMessage {
      portal: "",
      statement: "",
      param_format_li: vec![FormatCode::Text].into(),
      param_li: vec![Some(&b"x"[..]), None].into(),
      result_format_li: vec![].into(),
    }
    .into(),
  )
  .encode(&mut buf)
  .unwrap();
  for end in 0..buf.len() {
    probe(&buf[..end]);
  }

  let mut buf = Vec::new();
  let error = ErrorResponse::error(SqlState::INVALID_PARAMETER_VALUE, "nope");
  BeMessage::ErrorResponse(Box::new(error))
    .encode(&mut buf)
    .unwrap();
  for end in 0..buf.len() {
    probe(&buf[..end]);
  }
}

#[test]
fn unknown_tags_are_rejected() {
  let raw = [b'Z', 0, 0, 0, 4];
  let mut input = raw.as_slice();
  assert!(matches!(
    FeMessage::parse(&mut input),
    Err(ProtoError::UnknownTag(b'Z'))
  ));

  let raw = [b'Q', 0, 0, 0, 4];
  let mut input = raw.as_slice();
  assert!(matches!(
    BeMessage::parse(&mut input),
    Err(ProtoError::UnknownTag(b'Q'))
  ));
}

#[test]
fn md5_password_matches_postgres() {
  let response = md5_password(b"secret", "alice", [1, 2, 3, 4]);
  assert_eq!(response.as_str(), "md598a0412b9c31436fc53776e863350083");
}

#[test]
fn sqlstate_round_trip() {
  assert_eq!(SqlState::PROTOCOL_VIOLATION.as_str(), "08P01");
  assert_eq!(
    "08P01".parse::<SqlState>().unwrap(),
    SqlState::PROTOCOL_VIOLATION
  );
  assert!(matches!(
    "08P0".parse::<SqlState>(),
    Err(ProtoError::BadValue("sqlstate"))
  ));
  assert!(matches!(
    "08P0!".parse::<SqlState>(),
    Err(ProtoError::BadValue("sqlstate"))
  ));
  let base = Error::Conflict;
  assert_eq!(SqlState::from(&base), SqlState::SERIALIZATION_FAILURE);
}

#[test]
fn startup_message_requires_final_nul_and_last_duplicate_wins() {
  let mut packet = Vec::new();
  packet.extend_from_slice(&0_u32.to_be_bytes());
  packet.extend_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
  packet.extend_from_slice(b"user\0alice\0user\0bob\0\0");
  let len = packet.len() as u32;
  packet[..4].copy_from_slice(&len.to_be_bytes());
  let FeStartupPacket::StartupMessage { param, .. } = FeStartupPacket::parse_one(&packet).unwrap()
  else {
    panic!("expected a startup message");
  };
  assert_eq!(param.get("user"), Some("bob"));

  // The same pairs without the packet-terminating NUL are malformed.
  let mut truncated = Vec::new();
  truncated.extend_from_slice(&0_u32.to_be_bytes());
  truncated.extend_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
  truncated.extend_from_slice(b"user\0alice\0");
  let len = truncated.len() as u32;
  truncated[..4].copy_from_slice(&len.to_be_bytes());
  assert!(matches!(
    FeStartupPacket::parse_one(&truncated),
    Err(ProtoError::MissingNul)
  ));
}

#[test]
fn error_response_prefers_non_localized_severity() {
  fn field(out: &mut Vec<u8>, tag: u8, value: &[u8]) {
    out.push(tag);
    out.extend_from_slice(value);
    out.push(0);
  }

  fn frame(pair_li: &[(u8, &[u8])]) -> Vec<u8> {
    let mut body = Vec::new();
    for &(tag, value) in pair_li {
      field(&mut body, tag, value);
    }
    body.push(0);
    let mut raw = vec![b'E'];
    raw.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    raw.extend_from_slice(&body);
    raw
  }

  // Localized `S` arrives after the authoritative `V`.
  let raw = frame(&[
    (b'S', b"WARNUNG"),
    (b'V', b"WARNING"),
    (b'C', b"00000"),
    (b'M', b"x"),
  ]);
  let BeMessage::ErrorResponse(response) = BeMessage::parse_frame(&raw).unwrap() else {
    panic!("expected an error response");
  };
  assert_eq!(response.severity, Severity::Warning);

  // `V` arriving before `S` makes the later localized value inert.
  let raw = frame(&[
    (b'V', b"WARNING"),
    (b'S', b"WARNUNG"),
    (b'C', b"00000"),
    (b'M', b"x"),
  ]);
  let BeMessage::ErrorResponse(response) = BeMessage::parse_frame(&raw).unwrap() else {
    panic!("expected an error response");
  };
  assert_eq!(response.severity, Severity::Warning);
}

#[test]
fn sasl_mechanism_list_rejects_empty_names() {
  let mut out = Vec::new();
  assert!(matches!(
    BeMessage::AuthenticationSasl {
      method_li: Cow::Owned(vec![""]),
    }
    .encode(&mut out),
    Err(ProtoError::BadValue("SASL method"))
  ));
  assert!(out.is_empty());
}

#[test]
fn borrowed_parse_and_bind_into_reuse_buffers_without_boxing() {
  let mut raw_parse = Vec::new();
  let oid_li = (1..=10).map(Oid::new).collect::<Vec<_>>();
  FeMessage::Parse(
    ParseMessage {
      statement: "s_into",
      query: "SELECT $1, $2, $3",
      param_oid_li: oid_li.clone().into(),
    }
    .into(),
  )
  .encode(&mut raw_parse)
  .unwrap();
  let parse_body = &raw_parse[5..];

  let mut parse = ParseMessage::default();
  decode_parse_into(&mut parse, parse_body).unwrap();
  assert_eq!(parse.statement, "s_into");
  assert_eq!(parse.query, "SELECT $1, $2, $3");
  assert_eq!(parse.param_oid_li.as_slice(), oid_li.as_slice());

  // Re-decoding into the same ParseMessage reuses the heap OID allocation cleanly.
  let ptr_after_warm = parse.param_oid_li.as_ptr();
  let cap_after_warm = parse.param_oid_li.capacity();
  let mut raw_parse_small = Vec::new();
  FeMessage::Parse(
    ParseMessage {
      statement: "s_small",
      query: "SELECT $1",
      param_oid_li: vec![Oid::new(23)].into(),
    }
    .into(),
  )
  .encode(&mut raw_parse_small)
  .unwrap();
  decode_parse_into(&mut parse, &raw_parse_small[5..]).unwrap();
  assert_eq!(parse.statement, "s_small");
  assert_eq!(parse.param_oid_li.as_slice(), &[Oid::new(23)]);
  assert_eq!(parse.param_oid_li.as_ptr(), ptr_after_warm);
  assert_eq!(parse.param_oid_li.capacity(), cap_after_warm);

  let mut raw_bind = Vec::new();
  let val_li: Vec<Option<&[u8]>> = (0..10)
    .map(|i| {
      if i % 3 == 0 {
        None
      } else {
        Some(b"val".as_slice())
      }
    })
    .collect();
  FeMessage::Bind(
    BindMessage {
      portal: "p_into",
      statement: "s_into",
      param_format_li: vec![FormatCode::Text, FormatCode::Binary, FormatCode::Text].into(),
      param_li: val_li.clone().into(),
      result_format_li: vec![FormatCode::Binary].into(),
    }
    .into(),
  )
  .encode(&mut raw_bind)
  .unwrap();

  let mut bind = BindMessage::default();
  decode_bind_into(&mut bind, &raw_bind[5..]).unwrap();
  assert_eq!(bind.portal, "p_into");
  assert_eq!(bind.statement, "s_into");
  assert_eq!(
    bind.param_format_li.as_slice(),
    &[FormatCode::Text, FormatCode::Binary, FormatCode::Text]
  );
  assert_eq!(bind.param_li.as_slice(), val_li.as_slice());
  assert_eq!(bind.result_format_li.as_slice(), &[FormatCode::Binary]);

  let fmt_ptr = bind.param_format_li.as_ptr();
  let val_ptr = bind.param_li.as_ptr();
  decode_bind_into(&mut bind, &raw_bind[5..]).unwrap();
  assert_eq!(bind.param_format_li.as_ptr(), fmt_ptr);
  assert_eq!(bind.param_li.as_ptr(), val_ptr);

  assert!(matches!(
    decode_parse_into(&mut parse, b"unterminated"),
    Err(ProtoError::MissingNul)
  ));
  assert!(matches!(
    decode_bind_into(&mut bind, b"p\0s\0"),
    Err(ProtoError::Eof { need: 2, got: 0 })
  ));
}
