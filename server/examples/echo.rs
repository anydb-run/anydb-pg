//! Two-core echo server over TCP and a local socket.
//!
//! Each core binds the same TCP address with address reuse, so the kernel
//! spreads connections across the per-core queues. Core zero also owns the local
//! socket. A session reads the startup packet and echoes each typed frame with a
//! `Z` tag.

use std::{
  io,
  net::Ipv4Addr,
  process::{ExitCode, Termination},
};

use anydb_net::Shutdown;
use anydb_pg_net::{Conn, NetCfg, uds_path};
use anydb_pg_server::Listener;
use hio::{CoreCtx, current_net_core, spawn_local};

/// Success value of a two-core run.
struct Pass;

impl Termination for Pass {
  fn report(self) -> ExitCode {
    ExitCode::SUCCESS
  }
}

/// Echoes startup and every following frame of one session.
async fn echo(mut conn: Conn) -> anydb_pg_net::Result<()> {
  let _startup = conn.read_startup().await?;
  while let Some(frame) = conn.read_frame().await? {
    let body = frame.body.to_vec();
    conn.write_frame(b'Z', &body).await?;
    // Flush only when no request byte is buffered, which avoids the delayed-ACK
    // round trip on an interactive connection.
    if conn.stream.buffered_in() == 0 {
      conn.flush().await?;
    }
  }
  conn.flush().await
}

#[hio::main(core_cnt = 2, mode = "each")]
async fn main(ctx: CoreCtx) -> io::Result<Pass> {
  if ctx.core_idx == 0 {
    log_init::init();
  }
  let core = current_net_core();
  let listener = Listener::bind_tcp(core.clone(), (Ipv4Addr::LOCALHOST, 5432), NetCfg::default())?;
  let stop = Shutdown::new();
  if let Err(err) = stop.arm() {
    log::warn!("echo: SIGTERM handling is unavailable: {err}");
  }
  log::info!(
    "core {} listening on {}",
    ctx.core_idx,
    listener.tcp_addr()?
  );

  // Core zero also accepts local clients on the PostgreSQL socket path.
  let uds_task = if ctx.core_idx == 0 {
    let uds = Listener::bind_uds(core, uds_path(5432), NetCfg::default())?;
    let uds_stop = stop.clone();
    Some(spawn_local(async move {
      uds.serve(uds_stop, async |conn| echo(conn).await).await
    }))
  } else {
    None
  };

  let tcp = listener
    .serve(stop.clone(), async |conn| echo(conn).await)
    .await;
  // A TCP accept failure must stop the local listener too before it is awaited.
  if tcp.is_err() {
    stop.trigger();
  }
  if let Some(task) = uds_task {
    task.await??;
  }
  tcp?;
  Ok(Pass)
}
