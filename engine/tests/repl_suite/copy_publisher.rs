use std::{error, io, net::Ipv4Addr};

use anydb_pg_repl::{
  InboundSink, PgReplSubscriber, PublishedRowFilter, SslMode, SubscriberCfg,
};
use anydb_pg_server::{Incoming, Listener};

type FrameMsg = (u8, Vec<u8>);

/// One remote column returned by the metadata query.
pub(crate) struct CopyColumn {
  /// Remote attribute number.
  pub attnum: i16,
  /// Remote column name.
  pub name: String,
  /// Remote type OID.
  pub remote_oid: u32,
  /// Remote type modifier.
  pub type_modifier: i32,
  /// Whether the column belongs to the replica identity.
  pub is_key: bool,
}

impl CopyColumn {
  /// Builds one metadata column with `atttypmod = -1`.
  pub(crate) fn new(attnum: i16, name: &str, remote_oid: u32, is_key: bool) -> Self {
    Self {
      attnum,
      name: name.to_owned(),
      remote_oid,
      type_modifier: -1,
      is_key,
    }
  }
}

/// Wire frames and metadata served for one initial `COPY` table sync.
pub(crate) struct CopyPublisher {
  /// Remote relation OID.
  pub rel_id: u32,
  /// Publisher schema name.
  pub schema: String,
  /// Publisher table name.
  pub table: String,
  /// Replica identity character.
  pub replica_identity: u8,
  /// Published columns in wire order.
  pub col_li: Vec<CopyColumn>,
  /// Extension type rows answered for `load_remote_extension_type`.
  pub dynamic_li: Vec<(u32, String)>,
  /// Whether the connection negotiates binary COPY.
  pub binary: bool,
  /// Frames sent in reply to the `COPY ... TO STDOUT` query.
  pub frames: Vec<FrameMsg>,
}

/// Builds the standard text COPY reply around one or more `DataRow` chunks.
pub(crate) fn text_copy_frames(body_li: &[&[u8]]) -> Vec<FrameMsg> {
  let mut frames = vec![(b'H', vec![0, 0, 0])];
  for body in body_li {
    frames.push((b'd', (*body).to_vec()));
  }
  frames.push((b'c', Vec::new()));
  frames.push((b'C', b"COPY 0\0".to_vec()));
  frames.push((b'Z', b"I".to_vec()));
  frames
}

/// Runs `copy_initial_table` against a loopback publisher serving `publisher`.
pub(crate) async fn copy_initial_table<S: InboundSink>(
  sink: &mut S,
  publisher: CopyPublisher,
) -> Result<u64, Box<dyn error::Error>> {
  let listener = Listener::bind_tcp(
    hio::current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    Default::default(),
  )?;
  let port = listener.tcp_addr()?.port();
  let schema = publisher.schema.clone();
  let table = publisher.table.clone();
  let dynamic = !publisher.dynamic_li.is_empty();
  let binary = publisher.binary;
  hio::spawn_local(async move {
    let _ = serve(listener, publisher).await;
  });
  let mut cfg = SubscriberCfg::new(
    "127.0.0.1",
    port,
    "replicator",
    "app",
    "s3cret",
    "copy_slot",
  );
  cfg.ssl_mode = SslMode::Disable;
  cfg.binary = binary;
  let mut sub = PgReplSubscriber::connect(cfg).await?;
  if dynamic {
    sub.load_remote_extension_type().await?;
  }
  let applied = sub
    .copy_initial_table(&schema, &table, &PublishedRowFilter::Unrestricted, sink)
    .await?;
  Ok(applied)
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

fn ready_reply() -> Vec<FrameMsg> {
  vec![(b'Z', b"I".to_vec())]
}

fn build_reply(cfg: &CopyPublisher, query: &str) -> io::Result<Vec<FrameMsg>> {
  let trimmed = query.trim_start();
  if trimmed.starts_with("SELECT t.oid, t.typname") {
    let mut frames = Vec::new();
    for (oid, name) in &cfg.dynamic_li {
      let oid = oid.to_string();
      frames.push((
        b'D',
        data_row(&[Some(oid.as_bytes()), Some(name.as_bytes())]),
      ));
    }
    frames.extend(ready_reply());
    return Ok(frames);
  }
  if trimmed.starts_with("SELECT c.oid, c.relreplident,") && trimmed.contains("a.attname") {
    let rel_oid = cfg.rel_id.to_string();
    let repl_ident = [cfg.replica_identity];
    let mut frames = Vec::with_capacity(cfg.col_li.len() + 1);
    for col in &cfg.col_li {
      let attnum = col.attnum.to_string();
      let remote_oid = col.remote_oid.to_string();
      let type_modifier = col.type_modifier.to_string();
      let is_key: &[u8] = if col.is_key { b"t" } else { b"f" };
      frames.push((
        b'D',
        data_row(&[
          Some(rel_oid.as_bytes()),
          Some(&repl_ident),
          Some(attnum.as_bytes()),
          Some(col.name.as_bytes()),
          Some(remote_oid.as_bytes()),
          Some(type_modifier.as_bytes()),
          Some(is_key),
        ]),
      ));
    }
    frames.extend(ready_reply());
    return Ok(frames);
  }
  if trimmed.contains("pg_get_publication_tables") && trimmed.contains("gpt.attrs") {
    return Ok(vec![
      (b'D', data_row(&[None])),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("COPY ") {
    return Ok(cfg.frames.clone());
  }
  Ok(vec![
    (b'E', b"SERROR\0C0A000\0Munexpected query\0\0".to_vec()),
    (b'Z', b"I".to_vec()),
  ])
}

async fn serve(listener: Listener, cfg: CopyPublisher) -> io::Result<()> {
  let mut conn = match listener
    .accept()
    .await
    .map_err(|err| io::Error::other(err.to_string()))?
  {
    Incoming::Conn(conn) => conn,
    _ => return Err(io::Error::other("expected a replication session")),
  };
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
    let query = String::from_utf8_lossy(frame.body)
      .trim_end_matches('\0')
      .to_owned();
    for (tag, body) in build_reply(&cfg, &query)? {
      conn.write_frame(tag, &body).await?;
    }
    conn.flush().await?;
  }
  Ok(())
}
