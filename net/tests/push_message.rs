//! Single-pass `PgStream::push_message` encoding, cross-segment boundary fallback,
//! rollback guarantees, and unauthenticated frame cap lift.

use std::{
  borrow::Cow,
  io,
  net::{Ipv4Addr, SocketAddr},
};

use anydb_base::{Oid, SqlType};
use anydb_pg_net::{Error, PgStream, StreamCfg};
use anydb_pg_proto::{
  BeMessage, FeMessage, FieldDescription, FormatCode, MAX_UNAUTH_FRAME_LEN, ProtoError,
};
use hio::{
  current_net_core,
  tcp::{TcpListener, connect},
};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_trait::AsyncReadRent;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

async fn recv<S: AsyncReadRent>(io: &mut S, len: usize) -> io::Result<Vec<u8>> {
  let (res, buf) = io.read_exact(vec![0u8; len]).await;
  res?;
  Ok(buf)
}

fn encode_expected(msg: &BeMessage<'_>) -> Vec<u8> {
  let mut out = Vec::new();
  msg.encode(&mut out).expect("encode expected");
  out
}

#[hio::test]
async fn push_message_single_segment_and_cross_boundary_preserve_bytes() -> io::Result<()> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr: SocketAddr = listener.local_addr().map_err(io::Error::other)?;
  let cfg = StreamCfg::default();

  let row_desc = BeMessage::RowDescription(Cow::Owned(vec![
    FieldDescription::new("id", SqlType::Int4, FormatCode::Binary),
    FieldDescription::new("payload", SqlType::Text, FormatCode::Text),
    FieldDescription {
      name: "custom_tag",
      table_oid: Oid::new(42),
      column_attnum: 3,
      type_oid: Oid::new(25),
      type_len: -1,
      type_mod: -1,
      format: FormatCode::Text,
    },
  ]));
  let big_pad = vec![b'x'; 3900];
  let big_row = BeMessage::DataRow(Cow::Owned(vec![
    Some(&b"\0\0\0\x01"[..]),
    None,
    Some(big_pad.as_slice()),
  ]));
  let tail_pad = vec![b't'; 300];
  let tail_row = BeMessage::DataRow(Cow::Owned(vec![Some(tail_pad.as_slice()), None]));

  let mut want = Vec::new();
  want.extend_from_slice(&encode_expected(&row_desc));
  want.extend_from_slice(&encode_expected(&big_row));
  want.extend_from_slice(&encode_expected(&tail_row));
  let want_len = want.len();

  let rd_ref = &row_desc;
  let br_ref = &big_row;
  let tr_ref = &tail_row;
  let server = async move {
    let (stream, _peer) = listener.accept().await?;
    let mut chan = PgStream::new(stream, cfg);
    chan.push_message(rd_ref).map_err(io::Error::other)?;
    chan.push_message(br_ref).map_err(io::Error::other)?;
    assert_eq!(
      chan.write_segment_cnt(),
      1,
      "fits in first 4 KiB pooled block before boundary"
    );
    // `tail_row` crosses the 4 KiB pooled tail block boundary and must open segment 2
    // via fallback reservation without corrupting already queued frames.
    chan.push_message(tr_ref).map_err(io::Error::other)?;
    assert_eq!(chan.write_segment_cnt(), 2);
    assert_eq!(chan.pending_out(), want_len);
    chan.flush().await.map_err(io::Error::other)?;
    assert_eq!(chan.pending_out(), 0);
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    let got = recv(&mut io, want_len).await?;
    assert_eq!(got, want);
    Ok(())
  };

  let ((), ()) = hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn push_message_rolls_back_frame_too_large_and_proto_errors() -> io::Result<()> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr: SocketAddr = listener.local_addr().map_err(io::Error::other)?;
  let cfg = StreamCfg {
    max_frame: 4000,
    ..StreamCfg::default()
  };

  let kept_buf = vec![b'k'; 3900];
  let kept = BeMessage::DataRow(Cow::Owned(vec![Some(kept_buf.as_slice())]));
  let kept_bytes = encode_expected(&kept);
  let kept_len = kept_bytes.len();
  let too_large_buf = vec![b'z'; 4100];
  let too_large = BeMessage::DataRow(Cow::Owned(vec![Some(too_large_buf.as_slice())]));
  let nul_desc = BeMessage::RowDescription(Cow::Owned(vec![
    FieldDescription::new("ok_first_col", SqlType::Text, FormatCode::Text),
    FieldDescription {
      name: "bad\0col",
      table_oid: Oid::new(1),
      column_attnum: 2,
      type_oid: Oid::new(25),
      type_len: -1,
      type_mod: -1,
      format: FormatCode::Text,
    },
  ]));

  let server = async move {
    let (stream, _peer) = listener.accept().await?;
    let mut chan = PgStream::new(stream, cfg);
    chan.push_message(&kept).map_err(io::Error::other)?;
    assert_eq!(chan.pending_out(), kept_len);
    assert_eq!(chan.write_segment_cnt(), 1);

    // Oversized frame also overflows the remaining ~180 bytes of the 4 KiB pooled block:
    // it must roll back cleanly without opening segment 2 or altering `kept`.
    let err = chan.push_message(&too_large).unwrap_err();
    assert!(matches!(err, Error::FrameTooLarge(_, 4000)));
    assert_eq!(chan.pending_out(), kept_len);
    assert_eq!(chan.write_segment_cnt(), 1);

    // Embedded NUL after partial writes must roll back cleanly as well.
    let err = chan.push_message(&nul_desc).unwrap_err();
    assert!(matches!(err, Error::Proto(ProtoError::EmbeddedNul(_))));
    assert_eq!(chan.pending_out(), kept_len);
    assert_eq!(chan.write_segment_cnt(), 1);

    chan.flush().await.map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    let got = recv(&mut io, kept_len).await?;
    assert_eq!(got, kept_bytes);
    Ok(())
  };

  let ((), ()) = hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn push_message_authentication_ok_lifts_unauth_frame_cap() -> io::Result<()> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr: SocketAddr = listener.local_addr().map_err(io::Error::other)?;
  let cfg = StreamCfg {
    max_frame: 128 * 1024,
    ..StreamCfg::default()
  };
  let big_sql = "SELECT '".to_string() + &"a".repeat(MAX_UNAUTH_FRAME_LEN + 256) + "'";
  let expected_body_len = big_sql.len() + 1;
  let auth_ok_bytes = encode_expected(&BeMessage::AuthenticationOk);

  let server = async move {
    let (stream, _peer) = listener.accept().await?;
    let mut chan = PgStream::new(stream, cfg);
    chan.limit_unauth();
    chan
      .push_message(&BeMessage::AuthenticationOk)
      .map_err(io::Error::other)?;
    chan.flush().await.map_err(io::Error::other)?;
    let frame = chan
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .expect("large post-auth frame must succeed");
    assert_eq!(frame.tag, b'Q');
    assert_eq!(frame.body.len(), expected_body_len);
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    let got = recv(&mut io, auth_ok_bytes.len()).await?;
    assert_eq!(got, auth_ok_bytes);
    let mut query = Vec::new();
    FeMessage::Query { query: &big_sql }
      .encode(&mut query)
      .expect("encode query");
    io.write_all(query).await.0?;
    Ok(())
  };

  let ((), ()) = hio::try_join(server, client).await?;
  Ok(())
}
