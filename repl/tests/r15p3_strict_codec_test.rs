//! r15p3: strict protocol rejection for unknown remote type OIDs and invalid `relreplident`.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_base::SqlType;
use anydb_pg_net::NetCfg;
use anydb_pg_proto::DynamicOidMap;
use anydb_pg_repl::{
  Error, InboundColumn, InboundRelation, InboundRow, InboundSink, PgReplSubscriber,
  PublishedRowFilter, Result, SslMode, SubscriberCfg, decode_inbound_row,
};
use anydb_pg_server::{Incoming, Listener};
use hio::current_net_core;
use hio_exec::timeout;

#[derive(Default)]
struct NoopSink;

impl InboundSink for NoopSink {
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

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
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

fn rel_with_col(sql_type: Option<SqlType>, elem_type: Option<SqlType>) -> InboundRelation {
  InboundRelation {
    rel_id: 42,
    nspname: String::from("public"),
    relname: String::from("t"),
    replica_identity: b'd',
    col_li: vec![InboundColumn {
      name: String::from("v"),
      flag: 0,
      remote_oid: 999_999,
      type_modifier: -1,
      sql_type,
      elem_type,
    }],
  }
}

#[test]
fn decode_rejects_unknown_type_and_array_elem_oid() {
  let oid_map = DynamicOidMap::new();
  for binary in [false, true] {
    let row = InboundRow {
      value_li: vec![Some(b"abc".to_vec())],
      binary_li: vec![binary],
    };
    let scalar_err = decode_inbound_row(&rel_with_col(None, None), &row, &oid_map)
      .expect_err("unknown scalar type must fail");
    assert!(matches!(scalar_err, Error::Protocol(_)));

    let array_err =
      decode_inbound_row(&rel_with_col(Some(SqlType::AnyArray), None), &row, &oid_map)
        .expect_err("unknown array element type must fail");
    assert!(matches!(array_err, Error::Protocol(_)));

    let null_row = InboundRow {
      value_li: vec![None],
      binary_li: vec![binary],
    };
    assert!(matches!(
      decode_inbound_row(&rel_with_col(None, None), &null_row, &oid_map),
      Err(Error::Protocol(_))
    ));
    assert!(matches!(
      decode_inbound_row(
        &rel_with_col(Some(SqlType::AnyArray), None),
        &null_row,
        &oid_map,
      ),
      Err(Error::Protocol(_))
    ));
  }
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

async fn run_copy_with_relreplident(
  relreplident: Option<&'static [u8]>,
) -> io::Result<Result<u64>> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("expected a connection"));
    };
    conn.read_startup().await?;
    conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    while let Some(frame) = conn.read_frame().await? {
      if frame.tag != b'Q' {
        continue;
      }
      let query = String::from_utf8_lossy(frame.body);
      if query.contains("pg_class c") && query.contains("pg_attribute") {
        let row = data_row(&[
          Some(b"42"),
          relreplident,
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
        conn.write_frame(b'D', &data_row(&[None])).await?;
        conn.write_frame(b'Z', b"I").await?;
        conn.flush().await?;
      } else if query.starts_with("COPY ") {
        conn.write_frame(b'H', &[0, 0, 0]).await?;
        conn.write_frame(b'c', &[]).await?;
        conn.write_frame(b'Z', b"I").await?;
        conn.flush().await?;
        break;
      }
    }
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", addr.port(), "repl", "app", "pw", "slot");
    cfg.ssl_mode = SslMode::Disable;
    cfg.publication_li = vec![String::from("pub1")];
    let mut sub = PgReplSubscriber::connect(cfg)
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    let mut sink = NoopSink;
    let res = sub
      .copy_initial_table("public", "t", &PublishedRowFilter::Unrestricted, &mut sink)
      .await;
    Ok::<Result<u64>, io::Error>(res)
  };

  let (_, res) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("relreplident test timed out"))??;
  Ok(res)
}

#[hio::test]
async fn copy_initial_table_rejects_invalid_relreplident() -> io::Result<()> {
  for bad in [
    None,
    Some(b"".as_slice()),
    Some(b"df".as_slice()),
    Some(b"x".as_slice()),
  ] {
    let res = run_copy_with_relreplident(bad).await?;
    assert!(
      matches!(res, Err(Error::Protocol(_))),
      "expected protocol error for relreplident={bad:?}, got {res:?}"
    );
  }
  for valid in [b"d", b"n", b"f", b"i"] {
    let res = run_copy_with_relreplident(Some(valid)).await?;
    let Ok(_) = res else {
      panic!("expected valid relreplident={valid:?} to pass, got {res:?}");
    };
  }
  Ok(())
}
