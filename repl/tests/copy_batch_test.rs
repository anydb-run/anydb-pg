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
use pg_copy_wire::BinaryWriter;

/// Byte limit used by initial-`COPY` transaction rotation.
const COPY_TXN_BYTE_MAX: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct ByteSink {
  event_li: Vec<char>,
  row_len_li: Vec<usize>,
  last_col_cnt: usize,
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

  async fn relation(&mut self, relation: &InboundRelation) -> Result<()> {
    self.last_col_cnt = relation.col_li.len();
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
  BinaryWriter::write_header(&mut first);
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

async fn wide_table_publisher(
  mut conn: Conn,
  total_col_cnt: usize,
  att_list: String,
  send_copy_row: bool,
  copy_col_cnt: usize,
) -> io::Result<()> {
  conn.read_startup().await?;
  conn.write_frame(b'R', &0_i32.to_be_bytes()).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  let meta_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing metadata query"))?;
  assert_eq!(meta_q.tag, b'Q');
  for attnum in 1..=total_col_cnt {
    let att_s = attnum.to_string();
    let name_s = format!("c{attnum}");
    let row = encode_data_row(&[
      Some(b"1"),
      Some(b"d"),
      Some(att_s.as_bytes()),
      Some(name_s.as_bytes()),
      Some(b"23"),
      Some(b"-1"),
      Some(if attnum == 1 { b"t" } else { b"f" }),
    ]);
    conn.write_frame(b'D', &row).await?;
  }
  write_ready(&mut conn, b"SELECT 1200\0").await?;

  let att_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing publication column query"))?;
  assert_eq!(att_q.tag, b'Q');
  let att_row = encode_data_row(&[Some(att_list.as_bytes())]);
  conn.write_frame(b'D', &att_row).await?;
  write_ready(&mut conn, b"SELECT 1\0").await?;

  if send_copy_row {
    let copy_q = conn
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing COPY query"))?;
    assert_eq!(copy_q.tag, b'Q');
    conn.write_frame(b'H', &[1, 0, 1, 0, 1]).await?;
    let mut payload = Vec::new();
    BinaryWriter::write_header(&mut payload);
    payload.extend_from_slice(&(copy_col_cnt as i16).to_be_bytes());
    for idx in 0..copy_col_cnt {
      payload.extend_from_slice(&4_i32.to_be_bytes());
      payload.extend_from_slice(&(idx as i32).to_be_bytes());
    }
    payload.extend_from_slice(&(-1_i16).to_be_bytes());
    conn.write_frame(b'd', &payload).await?;
    conn.write_frame(b'c', &[]).await?;
    write_ready(&mut conn, b"COPY 1\0").await?;
  }
  Ok(())
}

#[hio::test]
async fn wide_table_copy_handles_1200_columns_and_rejects_duplicate_attnum() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let total_cols = 1200_usize;
  let pub_att_li: Vec<String> = (1..=1000).map(|idx| idx.to_string()).collect();
  let pub_attrs = format!("{{{}}}", pub_att_li.join(","));

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(Error::Protocol("expected replication connection".into())),
    };
    wide_table_publisher(*conn, total_cols, pub_attrs, true, 1000)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  };

  let client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", addr.port(), "repl", "app", "pw", "slot_w");
    cfg.binary = true;
    cfg.ssl_mode = SslMode::Disable;
    cfg.publication_li = vec![String::from("pub_wide")];
    let mut sub = PgReplSubscriber::connect(cfg).await?;
    let mut sink = ByteSink::default();
    let applied = sub
      .copy_initial_table(
        "public",
        "wide_t",
        &PublishedRowFilter::Unrestricted,
        &mut sink,
      )
      .await?;
    assert_eq!(applied, 1);
    assert_eq!(sink.last_col_cnt, 1000);
    Ok::<(), Error>(())
  };

  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("wide table copy test timed out"))?
  .map_err(|err| io::Error::other(err.to_string()))?;

  // Also verify duplicate attribute numbers fail in O(C) over 1200 columns.
  let dup_listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let dup_addr = dup_listener.tcp_addr()?;
  let mut dup_li: Vec<String> = (1..=1199).map(|idx| idx.to_string()).collect();
  dup_li.push(String::from("600"));
  let dup_attrs = format!("{{{}}}", dup_li.join(","));

  let dup_server = async move {
    let conn = match dup_listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(Error::Protocol("expected replication connection".into())),
    };
    wide_table_publisher(*conn, total_cols, dup_attrs, false, 0)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  };

  let dup_client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", dup_addr.port(), "repl", "app", "pw", "slot_d");
    cfg.binary = true;
    cfg.ssl_mode = SslMode::Disable;
    cfg.publication_li = vec![String::from("pub_dup")];
    let mut sub = PgReplSubscriber::connect(cfg).await?;
    let mut sink = ByteSink::default();
    let err = sub
      .copy_initial_table(
        "public",
        "wide_t",
        &PublishedRowFilter::Unrestricted,
        &mut sink,
      )
      .await
      .expect_err("duplicate attribute number must fail");
    assert!(
      err.to_string().contains("repeats attribute 600"),
      "unexpected error: {err}"
    );
    Ok::<(), Error>(())
  };

  timeout(Duration::from_secs(15), async {
    hio::try_join(dup_server, dup_client).await
  })
  .await
  .map_err(|_| io::Error::other("duplicate attnum test timed out"))?
  .map_err(|err| io::Error::other(err.to_string()))?;
  Ok(())
}

type CapturedRow = (Vec<Option<Vec<u8>>>, Vec<bool>);

#[derive(Default)]
struct RowCaptureSink {
  rows: Vec<CapturedRow>,
}

impl InboundSink for RowCaptureSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, row: &InboundRow) -> Result<()> {
    self
      .rows
      .push((row.value_li.clone(), row.binary_li.clone()));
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

async fn serve_two_col_copy(mut conn: Conn, binary: bool) -> io::Result<()> {
  conn.read_startup().await?;
  conn.write_frame(b'R', &0_i32.to_be_bytes()).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  let meta_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing metadata query"))?;
  assert_eq!(meta_q.tag, b'Q');
  for (attnum, name, key_flag) in [
    (b"1".as_slice(), b"a".as_slice(), b"t".as_slice()),
    (b"2", b"b", b"f"),
  ] {
    let row = encode_data_row(&[
      Some(b"1"),
      Some(b"d"),
      Some(attnum),
      Some(name),
      Some(b"25"),
      Some(b"-1"),
      Some(key_flag),
    ]);
    conn.write_frame(b'D', &row).await?;
  }
  write_ready(&mut conn, b"SELECT 2\0").await?;

  let att_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing publication column query"))?;
  assert_eq!(att_q.tag, b'Q');
  conn.write_frame(b'D', &encode_data_row(&[None])).await?;
  write_ready(&mut conn, b"SELECT 1\0").await?;

  let copy_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing COPY query"))?;
  assert_eq!(copy_q.tag, b'Q');
  if binary {
    conn.write_frame(b'H', &[1, 0, 2, 0, 1, 0, 1]).await?;
    let mut wire = Vec::new();
    BinaryWriter::write_header(&mut wire);
    for (c0, c1) in [
      (Some(b"1".as_slice()), Some(b"alpha".as_slice())),
      (Some(b"2"), None),
      (None, Some(b"gamma")),
      (Some(b"3"), Some(b"delta")),
    ] {
      wire.extend_from_slice(&encode_data_row(&[c0, c1]));
    }
    wire.extend_from_slice(&(-1_i16).to_be_bytes());
    let split = wire.len() / 2;
    conn.write_frame(b'd', &wire[..split]).await?;
    conn.write_frame(b'd', &wire[split..]).await?;
  } else {
    conn.write_frame(b'H', &[0, 0, 2, 0, 0, 0, 0]).await?;
    let raw = b"1\talpha\n2\t\\N\n\\N\tgamma\n3\tlast";
    let split = 11;
    conn.write_frame(b'd', &raw[..split]).await?;
    conn.write_frame(b'd', &raw[split..]).await?;
  }
  conn.write_frame(b'c', &[]).await?;
  write_ready(&mut conn, b"COPY 4\0").await?;
  Ok(())
}

#[hio::test]
async fn multi_row_binary_and_text_copy_reuses_row_buffer_across_nulls_and_chunks() -> io::Result<()>
{
  for binary in [true, false] {
    let listener = Listener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      NetCfg::default(),
    )?;
    let addr = listener.tcp_addr()?;
    let server = async move {
      let conn = match listener.accept().await {
        Ok(Incoming::Conn(conn)) => conn,
        _ => return Err(Error::Protocol("expected replication connection".into())),
      };
      serve_two_col_copy(*conn, binary)
        .await
        .map_err(|err| Error::Backend(err.to_string()))
    };
    let client = async move {
      let mut cfg = SubscriberCfg::new("127.0.0.1", addr.port(), "repl", "app", "pw", "slot_r");
      cfg.binary = binary;
      cfg.ssl_mode = SslMode::Disable;
      cfg.publication_li = vec![String::from("pub_r")];
      let mut sub = PgReplSubscriber::connect(cfg).await?;
      let mut sink = RowCaptureSink::default();
      let applied = sub
        .copy_initial_table(
          "public",
          "reuse_t",
          &PublishedRowFilter::Unrestricted,
          &mut sink,
        )
        .await?;
      assert_eq!(applied, 4);
      let expected_col1_row4 = if binary {
        b"delta".to_vec()
      } else {
        b"last".to_vec()
      };
      assert_eq!(
        sink.rows,
        vec![
          (
            vec![Some(b"1".to_vec()), Some(b"alpha".to_vec())],
            vec![binary, binary],
          ),
          (vec![Some(b"2".to_vec()), None], vec![binary, binary]),
          (vec![None, Some(b"gamma".to_vec())], vec![binary, binary]),
          (
            vec![Some(b"3".to_vec()), Some(expected_col1_row4)],
            vec![binary, binary],
          ),
        ]
      );
      Ok::<(), Error>(())
    };
    timeout(Duration::from_secs(15), async {
      hio::try_join(server, client).await
    })
    .await
    .map_err(|_| io::Error::other("multi row copy reuse test timed out"))?
    .map_err(|err| io::Error::other(err.to_string()))?;
  }
  Ok(())
}
