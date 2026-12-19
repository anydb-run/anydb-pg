//! Stream ownership cleanup across every live subscriber exit path.
//!
//! A loopback publisher authenticates, starts replication and then either
//! completes the stream, fails a receive, sends a malformed `pgoutput` frame
//! or leaves the connection open while the sink triggers cancellation.

use std::{io, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_pg_net::NetCfg;
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, PgOutputColumn, PgOutputMsg, PgOutputVersion, ReplMsg, TupleData,
  TupleValue,
};
use anydb_pg_repl::{
  InboundRelation, InboundRow, InboundSink, PgReplSubscriber, Result, SslMode, SubscriberCfg,
};
use anydb_pg_server::{Incoming, Listener};
use hio::{current_net_core, time::timeout};
use hio_sync::AbortSource;

const USER: &str = "replicator";
const DATABASE: &str = "app";
const PASSWORD: &str = "s3cret";

fn io_err(err: impl core::fmt::Display) -> io::Error {
  io::Error::other(err.to_string())
}

#[derive(Default)]
struct CleanupSink {
  begin_cnt: u32,
  commit_cnt: u32,
  abort_cnt: u32,
  insert_cnt: u32,
  abort_on_insert: Option<Rc<AbortSource>>,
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

  async fn copy_row(&mut self, _raw: &[u8]) -> Result<()> {
    Ok(())
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }
}

fn encode_output(msg: &PgOutputMsg<'_>) -> io::Result<Vec<u8>> {
  let mut out = Vec::new();
  msg
    .encode(PgOutputVersion::V4, &mut out)
    .map_err(io_err)?;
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

async fn send_xlog(
  conn: &mut anydb_pg_net::Conn,
  payload: &[u8],
  wal_end: u64,
) -> io::Result<()> {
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
  assert!(res.is_ok(), "stream end is a clean disconnect");
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.insert_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(sink.abort_cnt, 1, "open transaction must roll back at stream end");
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}

#[hio::test]
async fn receive_failure_rolls_back_the_open_transaction() -> io::Result<()> {
  let (sub, sink, res) = run_case(Scenario::ReceiveFailure, false).await?;
  assert!(res.is_err(), "the publisher error must propagate");
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.insert_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(sink.abort_cnt, 1, "open transaction must roll back on receive failure");
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}

#[hio::test]
async fn decode_failure_rolls_back_the_open_transaction() -> io::Result<()> {
  let (sub, sink, res) = run_case(Scenario::DecodeFailure, false).await?;
  assert!(res.is_err(), "the malformed frame must fail decoding");
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(sink.abort_cnt, 1, "open transaction must roll back on decode failure");
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}

#[hio::test]
async fn cancellation_rolls_back_the_open_transaction() -> io::Result<()> {
  let (sub, sink, res) = run_case(Scenario::CancelOnInsert, true).await?;
  assert!(res.is_ok(), "cancellation ends the stream cleanly");
  assert_eq!(sink.begin_cnt, 1);
  assert_eq!(sink.insert_cnt, 1);
  assert_eq!(sink.commit_cnt, 0);
  assert_eq!(sink.abort_cnt, 1, "open transaction must roll back on cancellation");
  assert_eq!(sub.applied_lsn(), 0);
  Ok(())
}
