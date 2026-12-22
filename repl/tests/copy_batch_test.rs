//! Initial binary `COPY` batch rotation over a loopback publisher stream.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_pg_net::{Conn, NetCfg};
use anydb_pg_repl::{
  Error, InboundRelation, InboundRow, InboundSink, PgReplSubscriber, PublishedRowFilter, Result,
  SslMode, SubscriberCfg,
};
use anydb_pg_server::{Incoming, Listener};
use hio::current_net_core;
use hio_exec::timeout;

/// Signature of a PostgreSQL binary `COPY` stream.
const PG_COPY_SIGNATURE: [u8; 11] = *b"PGCOPY\n\xff\r\n\0";

/// Byte limit used by initial-`COPY` transaction rotation.
const COPY_TXN_BYTE_MAX: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct ByteSink {
  event_li: Vec<char>,
  row_len_li: Vec<usize>,
}

impl InboundSink for ByteSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    self.event_li.push('B');
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    self.event_li.push('C');
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, row: &InboundRow) -> Result<()> {
    self.event_li.push('I');
    let len = row
      .value_li
      .first()
      .and_then(Option::as_deref)
      .map_or(0, <[u8]>::len);
    self.row_len_li.push(len);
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

fn push_row(buf: &mut Vec<u8>, payload: &[u8]) {
  buf.extend_from_slice(&1_i16.to_be_bytes());
  buf.extend_from_slice(&(payload.len() as i32).to_be_bytes());
  buf.extend_from_slice(payload);
}

fn encode_data_row(col_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&(col_li.len() as i16).to_be_bytes());
  for col in col_li {
    match col {
      None => body.extend_from_slice(&(-1_i32).to_be_bytes()),
      Some(raw) => {
        body.extend_from_slice(&(raw.len() as i32).to_be_bytes());
        body.extend_from_slice(raw);
      }
    }
  }
  body
}

async fn write_ready(conn: &mut Conn, tag: &[u8]) -> io::Result<()> {
  conn.write_frame(b'C', tag).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;
  Ok(())
}

async fn publisher(mut conn: Conn, big_len: usize) -> io::Result<()> {
  conn.read_startup().await?;
  conn.write_frame(b'R', &0_i32.to_be_bytes()).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  // 1. Relation metadata query.
  let meta_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing metadata query"))?;
  assert_eq!(meta_q.tag, b'Q');
  let meta_row = encode_data_row(&[
    Some(b"1"),
    Some(b"d"),
    Some(b"1"),
    Some(b"v"),
    Some(b"25"),
    Some(b"-1"),
    Some(b"f"),
  ]);
  conn.write_frame(b'D', &meta_row).await?;
  write_ready(&mut conn, b"SELECT 1\0").await?;

  // 2. Publication column list query (NULL means all columns).
  let att_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing publication column query"))?;
  assert_eq!(att_q.tag, b'Q');
  let att_row = encode_data_row(&[None]);
  conn.write_frame(b'D', &att_row).await?;
  write_ready(&mut conn, b"SELECT 1\0").await?;

  // 3. Initial binary COPY query with the large row split across two frames.
  let copy_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing COPY query"))?;
  assert_eq!(copy_q.tag, b'Q');
  conn.write_frame(b'H', &[1, 0, 1, 0, 1]).await?;

  let mut first = Vec::new();
  first.extend_from_slice(&PG_COPY_SIGNATURE);
  first.extend_from_slice(&0_u32.to_be_bytes());
  first.extend_from_slice(&0_u32.to_be_bytes());
  push_row(&mut first, b"a");
  let big = vec![b'x'; big_len];
  first.extend_from_slice(&1_i16.to_be_bytes());
  first.extend_from_slice(&(big_len as i32).to_be_bytes());
  let prefix_len = 4096.min(big_len);
  first.extend_from_slice(&big[..prefix_len]);
  conn.write_frame(b'd', &first).await?;
  conn.flush().await?;

  let mut second = Vec::with_capacity(big_len - prefix_len + 2);
  second.extend_from_slice(&big[prefix_len..]);
  second.extend_from_slice(&(-1_i16).to_be_bytes());
  conn.write_frame(b'd', &second).await?;
  conn.write_frame(b'c', &[]).await?;
  write_ready(&mut conn, b"COPY 2\0").await?;
  Ok(())
}

#[hio::test]
async fn large_row_split_across_frames_still_rotates_the_copy_batch() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let big_len = COPY_TXN_BYTE_MAX + 10 - 6;

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(Error::Protocol("expected replication connection".into())),
    };
    publisher(*conn, big_len)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  };

  let client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", addr.port(), "repl", "app", "pw", "slot_a");
    cfg.binary = true;
    cfg.ssl_mode = SslMode::Disable;
    cfg.publication_li = vec![String::from("pub_a")];
    let mut sub = PgReplSubscriber::connect(cfg).await?;
    let mut sink = ByteSink::default();
    let applied = sub
      .copy_initial_table("public", "t", &PublishedRowFilter::Unrestricted, &mut sink)
      .await?;
    assert_eq!(applied, 2);
    assert_eq!(sink.row_len_li, vec![1, big_len]);
    assert_eq!(
      sink.event_li,
      vec!['B', 'I', 'I', 'C', 'B', 'C'],
      "the 4 MiB byte bound must rotate the COPY transaction before finish"
    );
    Ok::<(), Error>(())
  };

  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("copy batch test timed out"))?
  .map_err(|err| io::Error::other(err.to_string()))?;
  Ok(())
}
