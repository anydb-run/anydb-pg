//! Vectored flush of a frame batch that outgrows the first write segment.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
};

use anydb_pg_net::{PgStream, StreamCfg};
use hio::{
  current_net_core,
  tcp::{TcpListener, connect},
};
use hio_buf::ReadRentExt;
use hio_trait::AsyncReadRent;

/// Body size that overflows a 4 KiB pool block once a header is prepended.
const BODY_LEN: usize = 4000;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// Reads exactly `len` bytes from the peer.
async fn recv<S: AsyncReadRent>(io: &mut S, len: usize) -> io::Result<Vec<u8>> {
  let (res, buf) = io.read_exact(vec![0u8; len]).await;
  res?;
  Ok(buf)
}

/// Encodes one tagged frame for the expected byte comparison.
fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
  let len = u32::try_from(body.len() + 4).expect("frame fits");
  let mut out = Vec::with_capacity(body.len() + 5);
  out.push(tag);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(body);
  out
}

#[hio::test]
async fn batch_spanning_two_segments_drains_with_one_pair() -> io::Result<()> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr: SocketAddr = listener.local_addr().map_err(io::Error::other)?;
  let cfg = StreamCfg {
    read_chunk: 64,
    ..StreamCfg::default()
  };

  let server = async move {
    let (stream, _peer) = listener.accept().await?;
    let mut chan = PgStream::new(stream, cfg);
    let first = vec![b'a'; BODY_LEN];
    let second = vec![b'b'; BODY_LEN];
    chan.push_frame(b'1', &first)?;
    chan.push_frame(b'2', &second)?;
    assert_eq!(
      chan.write_segment_cnt(),
      2,
      "the batch must open a second write segment"
    );
    assert_eq!(chan.pending_out(), (BODY_LEN + 5) * 2);
    chan.flush().await?;
    assert_eq!(chan.pending_out(), 0, "the flush must drain both segments");
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    let got = recv(&mut io, (BODY_LEN + 5) * 2).await?;
    let mut want = frame(b'1', &vec![b'a'; BODY_LEN]);
    want.extend_from_slice(&frame(b'2', &vec![b'b'; BODY_LEN]));
    assert_eq!(got, want);
    Ok(())
  };

  let ((), ()) = hio::try_join(server, client).await?;
  Ok(())
}
