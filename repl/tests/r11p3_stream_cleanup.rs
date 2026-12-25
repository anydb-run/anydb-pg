//! Stream ownership cleanup across every live subscriber exit path.
//!
//! A loopback publisher authenticates, starts replication and then either
//! completes the stream, fails a receive, sends a malformed `pgoutput` frame
//! or leaves the connection open while the sink triggers cancellation.

use std::{fmt, io, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_pg_net::NetCfg;
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, PgOutputColumn, PgOutputMsg, PgOutputVersion, ReplMsg, TupleData,
  TupleValue,
};
use anydb_pg_repl::{
  Error as ReplError, InboundRelation, InboundRow, InboundSink, PgReplSubscriber,
  PublishedRowFilter, Result, SslMode, SubscriberCfg,
};
use anydb_pg_server::{Incoming, Listener};
use hio::current_net_core;
use hio_exec::timeout;
use hio_sync::AbortSource;

const USER: &str = "replicator";
const DATABASE: &str = "app";
const PASSWORD: &str = "s3cret";

fn io_err(err: impl fmt::Display) -> io::Error {
  io::Error::other(err.to_string())
}

#[derive(Default)]
struct CleanupSink {
  begin_cnt: u32,
  commit_cnt: u32,
  abort_cnt: u32,
  insert_cnt: u32,
  abort_on_insert: Option<Rc<AbortSource>>,
  abort_err: Option<&'static str>,
}

impl InboundSink for CleanupSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    self.begin_cnt += 1;
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    self.commit_cnt += 1;
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    self.abort_cnt += 1;
    if let Some(msg) = self.abort_err {
      return Err(ReplError::Backend(msg.to_owned()));
    }
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
    self.insert_cnt += 1;
    if let Some(source) = &self.abort_on_insert {
      source.abort();
    }
    Ok(())
  }

  async fn update(
    &mut self,
    _relation: &InboundRelation,
    _old: Option<&InboundRow>,
    _row: &InboundRow,
  ) -> Result<()> {
    Ok(())
  }

  async fn delete(&mut self, _relation: &InboundRelation, _key: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn truncate(&mut self, _rel_id_li: &[u32], _option: u8) -> Result<()> {
    Ok(())
  }

  async fn read_row(
    &mut self,
    _relation: &InboundRelation,
    _key: &InboundRow,
  ) -> Result<Option<InboundRow>> {
    Ok(None)
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }
}

fn encode_output(msg: &PgOutputMsg<'_>) -> io::Result<Vec<u8>> {
  let mut out = Vec::new();
  msg.encode(PgOutputVersion::V4, &mut out).map_err(io_err)?;
  Ok(out)
}

fn relation() -> io::Result<Vec<u8>> {
  encode_output(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: 42,
    nspname: "public",
    relname: "t",
    replica_identity: b'd',
    col_li: vec![
      PgOutputColumn {
        flag: COLUMN_FLAG_PART_OF_KEY,
        name: "id",
        data_type: 20,
        type_modifier: -1,
      },
      PgOutputColumn {
        flag: 0,
        name: "v",
        data_type: 20,
        type_modifier: -1,
      },
    ],
  })
}

fn begin() -> io::Result<Vec<u8>> {
  encode_output(&PgOutputMsg::Begin {
    final_lsn: 10,
    commit_time: 1,
    xid: 7,
  })
}

fn insert() -> io::Result<Vec<u8>> {
  encode_output(&PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: 42,
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"1"), TupleValue::Text(b"2")],
    },
  })
}

async fn send_xlog(conn: &mut anydb_pg_net::Conn, payload: &[u8], wal_end: u64) -> io::Result<()> {
  let message = ReplMsg::XLogData {
    wal_start: 0,
    wal_end,
    send_time: 1,
    data: payload,
  };
  let mut body = Vec::new();
  message.encode(&mut body).map_err(io_err)?;
  conn.write_frame(b'd', &body).await?;
  conn.flush().await?;
  Ok(())
}

#[derive(Clone, Copy)]
enum Scenario {
  StreamEnd,
  ReceiveFailure,
  DecodeFailure,
  CancelOnInsert,
}

async fn publisher(mut conn: anydb_pg_net::Conn, scenario: Scenario) -> io::Result<()> {
  conn.read_startup().await?;
  // Trust authentication keeps the test focused on the replication stream.
  conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  let query = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing START_REPLICATION"))?;
  assert_eq!(query.tag, b'Q');
  conn.write_frame(b'W', &[0, 0, 0]).await?;
  conn.flush().await?;

  send_xlog(&mut conn, &relation()?, 1).await?;
  send_xlog(&mut conn, &begin()?, 5).await?;
  if matches!(scenario, Scenario::DecodeFailure) {
    // A truncated `Begin` frame fails decoding inside the open transaction.
    send_xlog(&mut conn, &[b'B', 0, 0], 6).await?;
    return Ok(());
  }
  send_xlog(&mut conn, &insert()?, 10).await?;

  match scenario {
    Scenario::StreamEnd => {
      conn.write_frame(b'c', &[]).await?;
      conn.flush().await?;
    }
    Scenario::ReceiveFailure => {
      conn.write_frame(b'E', &[]).await?;
      conn.flush().await?;
    }
    Scenario::DecodeFailure => {}
    Scenario::CancelOnInsert => {
      let _ = conn.read_frame().await?;
    }
  }
  Ok(())
}

async fn connect_subscriber(port: u16) -> io::Result<PgReplSubscriber> {
  let mut cfg = SubscriberCfg::new("127.0.0.1", port, USER, DATABASE, PASSWORD, "slot");
  cfg.ssl_mode = SslMode::Disable;
  PgReplSubscriber::connect(cfg)
    .await
    .map_err(|err| io::Error::other(err.to_string()))
}

async fn run_case(
  scenario: Scenario,
  abort_on_insert: bool,
) -> io::Result<(PgReplSubscriber, CleanupSink, Result<()>)> {
  run_case_with_abort_err(scenario, abort_on_insert, None).await
}

async fn run_case_with_abort_err(
  scenario: Scenario,
  abort_on_insert: bool,
  abort_err: Option<&'static str>,
) -> io::Result<(PgReplSubscriber, CleanupSink, Result<()>)> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    match listener.accept().await {
      Ok(Incoming::Conn(conn)) => publisher(*conn, scenario).await,
      _ => Err(io::Error::other("expected a replication session")),
    }
  };
  let client = async move {
    let mut sub = connect_subscriber(addr.port()).await?;
    sub
      .start_replication(0)
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    let abort_src = Rc::new(AbortSource::new());
    let abort = abort_src.token();
    let mut sink = CleanupSink {
      abort_on_insert: abort_on_insert.then(|| Rc::clone(&abort_src)),
      abort_err,
      ..CleanupSink::default()
    };
    let res = sub.run(&mut sink, &abort).await;
    Ok((sub, sink, res))
  };
  let (_, client_out) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("stream cleanup test timed out"))??;
  Ok(client_out)
}

#[hio::test]
async fn stream_end_rolls_back_the_open_transaction() -> io::Result<()> {
  let (sub, sink, res) = run_case(Scenario::StreamEnd, false).await?;
  assert!(
    matches!(res, Ok(())),
    "stream end is a clean disconnect, got {res:?}"
  );
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.insert_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(
    sink.abort_cnt, 1,
    "open transaction must roll back at stream end"
  );
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}

#[hio::test]
async fn receive_failure_rolls_back_the_open_transaction() -> io::Result<()> {
  let (sub, sink, res) = run_case(Scenario::ReceiveFailure, false).await?;
  assert!(
    matches!(res, Err(ReplError::Backend(_))),
    "the publisher error must propagate as Backend, got {res:?}"
  );
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.insert_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(
    sink.abort_cnt, 1,
    "open transaction must roll back on receive failure"
  );
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}

#[hio::test]
async fn decode_failure_rolls_back_the_open_transaction() -> io::Result<()> {
  let (sub, sink, res) = run_case(Scenario::DecodeFailure, false).await?;
  assert!(
    matches!(res, Err(ReplError::Backend(_))),
    "the malformed frame must fail decoding as Backend, got {res:?}"
  );
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(
    sink.abort_cnt, 1,
    "open transaction must roll back on decode failure"
  );
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}

#[hio::test]
async fn cancellation_rolls_back_the_open_transaction() -> io::Result<()> {
  let (sub, sink, res) = run_case(Scenario::CancelOnInsert, true).await?;
  assert!(
    matches!(res, Ok(())),
    "cancellation ends the stream cleanly, got {res:?}"
  );
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.insert_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(
    sink.abort_cnt, 1,
    "open transaction must roll back on cancellation"
  );
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}

fn data_row(field_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(field_li.len() as i16).to_be_bytes());
  for field in field_li {
    match field {
      Some(bytes) => {
        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(bytes);
      }
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
    }
  }
  out
}

fn error_frame(code: &str, message: &str) -> Vec<u8> {
  let mut out = Vec::new();
  for (tag, value) in [
    (b'S', "ERROR"),
    (b'V', "ERROR"),
    (b'C', code),
    (b'M', message),
  ] {
    out.push(tag);
    out.extend_from_slice(value.as_bytes());
    out.push(0);
  }
  out.push(0);
  out
}

async fn copy_publisher(mut conn: anydb_pg_net::Conn) -> io::Result<()> {
  conn.read_startup().await?;
  conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  loop {
    let Some(frame) = conn.read_frame().await? else {
      break;
    };
    if frame.tag != b'Q' {
      continue;
    }
    let query = String::from_utf8_lossy(frame.body);
    if query.contains("pg_class c") && query.contains("pg_attribute") {
      let row = data_row(&[
        Some(b"42"),
        Some(b"d"),
        Some(b"1"),
        Some(b"id"),
        Some(b"20"),
        Some(b"-1"),
        Some(b"t"),
      ]);
      conn.write_frame(b'D', &row).await?;
      conn.write_frame(b'Z', b"I").await?;
      conn.flush().await?;
    } else if query.contains("pg_get_publication_tables") {
      let row = data_row(&[None]);
      conn.write_frame(b'D', &row).await?;
      conn.write_frame(b'Z', b"I").await?;
      conn.flush().await?;
    } else if query.starts_with("COPY ") {
      let err = error_frame("XX000", "injected copy stream failure");
      conn.write_frame(b'E', &err).await?;
      conn.write_frame(b'Z', b"I").await?;
      conn.flush().await?;
      break;
    }
  }
  Ok(())
}

async fn run_copy_case(
  abort_err: Option<&'static str>,
) -> io::Result<(PgReplSubscriber, CleanupSink, Result<u64>)> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    match listener.accept().await {
      Ok(Incoming::Conn(conn)) => copy_publisher(*conn).await,
      _ => Err(io::Error::other("expected a copy session")),
    }
  };
  let client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", addr.port(), USER, DATABASE, PASSWORD, "slot");
    cfg.ssl_mode = SslMode::Disable;
    cfg.publication_li = vec![String::from("pub1")];
    let mut sub = PgReplSubscriber::connect(cfg)
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    let mut sink = CleanupSink {
      abort_err,
      ..CleanupSink::default()
    };
    let res = sub
      .copy_initial_table("public", "t", &PublishedRowFilter::Unrestricted, &mut sink)
      .await;
    Ok((sub, sink, res))
  };
  let (_, client_out) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("copy cleanup test timed out"))??;
  Ok(client_out)
}

#[hio::test]
async fn stream_and_abort_failure_reports_both_errors() -> io::Result<()> {
  let (sub, sink, res) = run_case_with_abort_err(
    Scenario::DecodeFailure,
    false,
    Some("injected rollback failure"),
  )
  .await?;
  assert_eq!(sink.abort_cnt, 1);
  assert_eq!(sub.applied_lsn(), 0);
  let err = res
    .err()
    .ok_or_else(|| io::Error::other("expected error"))?;
  let display = err.to_string();
  match err {
    ReplError::StreamAndAbort { stream, abort } => {
      assert!(matches!(&*stream, ReplError::Backend(_)));
      assert!(matches!(&*abort, ReplError::Backend(msg) if msg == "injected rollback failure"));
      assert!(display.contains(&stream.to_string()));
      assert!(display.contains("injected rollback failure"));
    }
    other => {
      return Err(io::Error::other(format!(
        "expected StreamAndAbort, got {other:?}"
      )));
    }
  }
  Ok(())
}

#[hio::test]
async fn stream_end_with_abort_failure_reports_abort_error() -> io::Result<()> {
  let (sub, sink, res) =
    run_case_with_abort_err(Scenario::StreamEnd, false, Some("end cleanup failure")).await?;
  assert_eq!(sink.abort_cnt, 1);
  assert_eq!(sub.applied_lsn(), 0);
  match res {
    Err(ReplError::Backend(msg)) => assert_eq!(msg, "end cleanup failure"),
    other => {
      return Err(io::Error::other(format!(
        "expected Backend abort error, got {other:?}"
      )));
    }
  }
  Ok(())
}

#[hio::test]
async fn initial_copy_and_abort_failure_reports_both_errors() -> io::Result<()> {
  let (sub, sink, res) = run_copy_case(Some("injected copy rollback failure")).await?;
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.abort_cnt, 1);
  assert_eq!(sub.applied_lsn(), 0);
  let err = res
    .err()
    .ok_or_else(|| io::Error::other("expected error"))?;
  let display = err.to_string();
  match err {
    ReplError::StreamAndAbort { stream, abort } => {
      assert!(
        matches!(&*stream, ReplError::Protocol(msg) if msg == "injected copy stream failure")
      );
      assert!(
        matches!(&*abort, ReplError::Backend(msg) if msg == "injected copy rollback failure")
      );
      assert!(display.contains("injected copy stream failure"));
      assert!(display.contains("injected copy rollback failure"));
    }
    other => {
      return Err(io::Error::other(format!(
        "expected StreamAndAbort, got {other:?}"
      )));
    }
  }
  Ok(())
}

#[hio::test]
async fn initial_copy_single_failure_keeps_primary_error() -> io::Result<()> {
  let (sub, sink, res) = run_copy_case(None).await?;
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.abort_cnt, 1);
  assert_eq!(sub.applied_lsn(), 0);
  match res {
    Err(ReplError::Protocol(msg)) => assert_eq!(msg, "injected copy stream failure"),
    other => {
      return Err(io::Error::other(format!(
        "expected Protocol error, got {other:?}"
      )));
    }
  }
  Ok(())
}
