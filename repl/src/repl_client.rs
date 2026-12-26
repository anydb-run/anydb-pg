//! Outbound PostgreSQL logical replication client on the current hio core.
//!
//! The client dials a publisher with Happy Eyeballs, optionally upgrades the
//! connection to user-space TLS, authenticates with `SCRAM-SHA-256`, requests
//! `replication=database`, and then exchanges `CopyBoth` frames. Everything
//! stays on the calling core: the stream is `!Send` and the connector is only
//! used from the task that dials.
//!
//! The TLS upgrade deliberately keeps `enable_secret_extraction` off. An
//! offloaded kTLS socket cannot drive the post-handshake records of a long
//! lived replication stream and fails with `EIO` once the kernel owns the
//! socket, so this client stays on the userspace record path.

use core::{fmt, str::from_utf8};

use anydb_pg_net::{Error, FRAME_HEADER_LEN, PgStream, Result, StreamCfg};
use anydb_pg_proto::{
  ClientExchange, FeMessage, FeStartupPacket, ProtoError, ProtocolVersion, ReplMsg, SCRAM_SHA_256,
  SaslInitialResponse, SaslResponse, StartupParamBuilder,
};
use hio::{PlatDriver, current_net_core, tcp::connect_host, tls::TlsConnector};
use hio_conn::IoStream;
use hipstr::LocalHipStr;

/// Connection and authentication settings of one replication client.
#[derive(Clone)]
pub struct ReplCfg {
  /// Publisher host name or numeric address.
  pub host: LocalHipStr<'static>,
  /// Publisher port.
  pub port: u16,
  /// Replication user.
  pub user: LocalHipStr<'static>,
  /// Database to replicate.
  pub database: LocalHipStr<'static>,
  /// Cleartext password used for `SCRAM-SHA-256`.
  pub password: LocalHipStr<'static>,
  /// Optional `application_name`.
  pub application_name: Option<LocalHipStr<'static>>,
  /// TLS connector; `None` connects in plaintext.
  pub tls: Option<TlsConnector>,
  /// DNS name the certificate must cover; defaults to `host`.
  pub server_name: Option<LocalHipStr<'static>>,
  /// Frame channel tuning.
  pub stream: StreamCfg,
}

impl ReplCfg {
  /// Builds a plaintext configuration.
  pub fn new(
    host: impl Into<LocalHipStr<'static>>,
    port: u16,
    user: impl Into<LocalHipStr<'static>>,
    database: impl Into<LocalHipStr<'static>>,
    password: impl Into<LocalHipStr<'static>>,
  ) -> Self {
    Self {
      host: host.into(),
      port,
      user: user.into(),
      database: database.into(),
      password: password.into(),
      application_name: None,
      tls: None,
      server_name: None,
      stream: StreamCfg::default(),
    }
  }

  /// Requires TLS with `connector`.
  #[must_use]
  pub fn with_tls(mut self, connector: TlsConnector) -> Self {
    self.tls = Some(connector);
    self
  }

  /// Sets the certificate DNS name checked during the TLS handshake.
  #[must_use]
  pub fn with_server_name(mut self, name: impl Into<LocalHipStr<'static>>) -> Self {
    self.server_name = Some(name.into());
    self
  }

  /// Sets the reported `application_name`.
  #[must_use]
  pub fn with_application_name(mut self, name: impl Into<LocalHipStr<'static>>) -> Self {
    self.application_name = Some(name.into());
    self
  }
}

/// Authenticated logical replication connection.
pub struct PgReplClient {
  /// Framed transport after startup and authentication.
  stream: PgStream<IoStream<PlatDriver>>,
  /// Backend pid issued by `BackendKeyData`.
  process_id: i32,
  /// Cancellation secret issued by `BackendKeyData`.
  secret: Vec<u8>,
  /// Reusable scratch buffer for outbound replication frames.
  draft: Vec<u8>,
}

impl PgReplClient {
  /// Dials, authenticates and waits for `ReadyForQuery`.
  ///
  /// # Errors
  ///
  /// Returns the dial or TLS failure, a protocol or SCRAM failure, or the
  /// server's rejection message.
  pub async fn connect(cfg: ReplCfg) -> Result<Self> {
    let tcp = connect_host(cfg.host.as_str(), cfg.port).await?;
    tcp.set_nodelay(true)?;
    let mut io = IoStream::Tcp(tcp);

    if let Some(connector) = cfg.tls.as_ref() {
      let mut probe = PgStream::new(io, cfg.stream);
      if !probe.request_ssl().await? {
        return Err(Error::TlsDeclined);
      }
      let IoStream::Tcp(tcp) = probe.into_inner() else {
        return Err(Error::NotTcp);
      };
      let name = cfg.server_name.as_deref().unwrap_or(cfg.host.as_str());
      io = IoStream::Tls(connector.connect(name, tcp).await?);
    }

    let pool = current_net_core().shared_pool();
    let mut stream = PgStream::with_pool(io, cfg.stream, pool);
    send_startup(&mut stream, &cfg).await?;
    let (process_id, secret) = authenticate(&mut stream, &cfg).await?;
    Ok(Self {
      stream,
      process_id,
      secret,
      draft: Vec::new(),
    })
  }

  /// Backend pid issued by the publisher.
  #[inline]
  pub const fn process_id(&self) -> i32 {
    self.process_id
  }

  /// Cancellation secret issued by the publisher.
  #[inline]
  pub fn secret(&self) -> &[u8] {
    &self.secret
  }

  /// Queues one `CopyBoth` frame and flushes at the channel threshold.
  ///
  /// # Errors
  ///
  /// Returns an encoding or transport failure.
  pub async fn send(&mut self, msg: &ReplMsg<'_>) -> Result<()> {
    self.draft.clear();
    msg.encode(&mut self.draft).map_err(ProtoError::from)?;
    self.stream.write_frame(b'd', &self.draft).await?;
    Ok(())
  }

  /// Writes every queued replication frame.
  ///
  /// # Errors
  ///
  /// Returns the transport failure.
  pub async fn flush(&mut self) -> Result<()> {
    self.stream.flush().await
  }

  /// Sends `query` and consumes everything until `CopyBothResponse`.
  ///
  /// The caller passes a `START_REPLICATION ... LOGICAL ...` statement; after
  /// this returns, [`Self::recv`] / [`Self::send`] operate on the `CopyBoth`
  /// stream. `NoticeResponse`, `ParameterStatus` and `NotificationResponse`
  /// are skipped.
  ///
  /// # Errors
  ///
  /// Returns the send failure, the server's `ErrorResponse`, or any message
  /// other than a `CopyBothResponse`.
  pub async fn start_replication(&mut self, query: &str) -> Result<()> {
    let mut out = Vec::with_capacity(64);
    send_fe(&mut self.stream, &mut out, &FeMessage::Query { query }).await?;
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Err(Error::UnexpectedEof);
      };
      match frame.tag {
        // These carry no state we need, so they are skipped without copying.
        b'N' | b'S' | b'A' => {}
        b'W' => return Ok(()),
        b'E' => {
          let message = error_message(frame.body).unwrap_or("replication start rejected");
          return Err(Error::ReplRejected(message.to_owned()));
        }
        tag => return Err(Error::ReplUnexpectedTag(tag)),
      }
    }
  }

  /// Borrows the framed transport.
  ///
  /// The caller must already be in the `CopyBoth` phase; use it for commands
  /// such as `IDENTIFY_SYSTEM` or a `CREATE_REPLICATION_SLOT` round trip.
  #[inline]
  pub fn stream_mut(&mut self) -> &mut PgStream<IoStream<PlatDriver>> {
    &mut self.stream
  }

  /// Receives the next replication frame, or `None` on `CopyDone`.
  ///
  /// Parameter status and notice messages are skipped, so a caller only sees
  /// payloads produced after `START_REPLICATION`.
  ///
  /// # Errors
  ///
  /// Returns a protocol or transport failure, or the server's error response.
  pub async fn recv(&mut self) -> Result<Option<ReplMsg<'_>>> {
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Ok(None);
      };
      match frame.tag {
        b'd' => {
          return Ok(
            ReplMsg::parse(frame.body)
              .map(Some)
              .map_err(ProtoError::from)?,
          );
        }
        b'c' => return Ok(None),
        b'E' => {
          let message = error_message(frame.body).unwrap_or("replication error");
          return Err(Error::ReplRejected(message.to_owned()));
        }
        b'N' | b'S' | b'A' => {}
        tag => return Err(Error::ReplUnexpectedTag(tag)),
      }
    }
  }

  /// Copies the next frame body into an owned buffer and decodes it.
  ///
  /// Use this when the message must outlive the next read.
  ///
  /// # Errors
  ///
  /// Returns the receive or decoding failure.
  pub async fn recv_owned(&mut self) -> Result<Option<OwnedReplMsg>> {
    match self.recv().await? {
      Some(msg) => Ok(Some(OwnedReplMsg::from_msg(&msg))),
      None => Ok(None),
    }
  }

  /// Half-closes the replication stream.
  ///
  /// # Errors
  ///
  /// Returns the flush or shutdown failure.
  pub async fn close(mut self) -> Result<()> {
    self.stream.shutdown().await
  }
}

impl fmt::Debug for PgReplClient {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PgReplClient")
      .field("process_id", &self.process_id)
      .field("stream", &self.stream)
      .finish_non_exhaustive()
  }
}

/// One replication frame detached from the receive buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedReplMsg {
  /// WAL data from the publisher.
  XLogData {
    /// First WAL position covered by the payload.
    wal_start: u64,
    /// End WAL position after the payload.
    wal_end: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// `pgoutput` message bytes.
    data: Vec<u8>,
  },
  /// Publisher heartbeat.
  PrimaryKeepalive {
    /// Current end WAL position.
    wal_end: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// Whether the subscriber should answer immediately.
    reply_requested: bool,
  },
  /// Subscriber progress report.
  StandbyStatusUpdate {
    /// WAL written locally.
    write_lsn: u64,
    /// WAL flushed locally.
    flush_lsn: u64,
    /// WAL applied locally.
    apply_lsn: u64,
    /// Send time in microseconds since the PostgreSQL epoch.
    reply_time: i64,
    /// Whether the subscriber wants an immediate heartbeat.
    reply_requested: bool,
  },
  /// Subscriber hot-standby feedback.
  HotStandbyFeedback {
    /// Send time in microseconds since the PostgreSQL epoch.
    send_time: i64,
    /// Oldest running transaction.
    xmin: u32,
    /// Epoch of `xmin`.
    xmin_epoch: u32,
    /// Oldest catalog transaction.
    catalog_xmin: u32,
    /// Epoch of `catalog_xmin`.
    catalog_xmin_epoch: u32,
  },
}

impl OwnedReplMsg {
  /// Copies one borrowed frame into an owned value.
  pub fn from_msg(msg: &ReplMsg<'_>) -> Self {
    match msg {
      ReplMsg::XLogData {
        wal_start,
        wal_end,
        send_time,
        data,
      } => Self::XLogData {
        wal_start: *wal_start,
        wal_end: *wal_end,
        send_time: *send_time,
        data: data.to_vec(),
      },
      ReplMsg::PrimaryKeepalive {
        wal_end,
        send_time,
        reply_requested,
      } => Self::PrimaryKeepalive {
        wal_end: *wal_end,
        send_time: *send_time,
        reply_requested: *reply_requested,
      },
      ReplMsg::StandbyStatusUpdate {
        write_lsn,
        flush_lsn,
        apply_lsn,
        reply_time,
        reply_requested,
      } => Self::StandbyStatusUpdate {
        write_lsn: *write_lsn,
        flush_lsn: *flush_lsn,
        apply_lsn: *apply_lsn,
        reply_time: *reply_time,
        reply_requested: *reply_requested,
      },
      ReplMsg::HotStandbyFeedback {
        send_time,
        xmin,
        xmin_epoch,
        catalog_xmin,
        catalog_xmin_epoch,
      } => Self::HotStandbyFeedback {
        send_time: *send_time,
        xmin: *xmin,
        xmin_epoch: *xmin_epoch,
        catalog_xmin: *catalog_xmin,
        catalog_xmin_epoch: *catalog_xmin_epoch,
      },
    }
  }
}

/// Writes the `replication=database` startup message.
async fn send_startup(stream: &mut PgStream<IoStream<PlatDriver>>, cfg: &ReplCfg) -> Result<()> {
  let mut param = StartupParamBuilder::new();
  param.insert("user", cfg.user.as_str())?;
  param.insert("database", cfg.database.as_str())?;
  param.insert("replication", "database")?;
  param.insert("client_encoding", "UTF8")?;
  if let Some(name) = cfg.application_name.as_deref() {
    param.insert("application_name", name)?;
  }
  let packet = FeStartupPacket::StartupMessage {
    version: ProtocolVersion::new(3, 0),
    param: param.as_param(),
  };
  let mut out = Vec::with_capacity(128);
  packet.encode(&mut out)?;
  stream.write_raw(&out).await
}

/// Closed authentication state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthState {
  /// Waiting for the first authentication request.
  Init,
  /// `SASLInitialResponse` sent.
  SaslInitialSent,
  /// `SASLResponse` sent, waiting for the server proof.
  SaslFinalSent,
  /// Server proof verified.
  SaslVerified,
  /// `AuthenticationOk` received.
  AuthOk,
}

/// Runs `SCRAM-SHA-256` until `ReadyForQuery`.
async fn authenticate(
  stream: &mut PgStream<IoStream<PlatDriver>>,
  cfg: &ReplCfg,
) -> Result<(i32, Vec<u8>)> {
  let mut exchange: Option<ClientExchange> = None;
  let mut process_id = 0i32;
  let mut secret = Vec::new();
  let mut out = Vec::with_capacity(128);
  let mut state = AuthState::Init;

  loop {
    let Some(frame) = stream.read_frame().await? else {
      return Err(Error::UnexpectedEof);
    };
    if matches!(frame.tag, b'S' | b'N' | b'A') {
      continue;
    }
    // Only messages that produce a response are copied; the skips above keep
    // their borrowed payload.
    let tag = frame.tag;
    let body = frame.body.to_vec();
    match tag {
      b'R' => {
        if body.len() < 4 {
          return Err(Error::UnexpectedEof);
        }
        let code = read_i32(&body)?;
        match code {
          0 => {
            if body.len() != 4 {
              return Err(Error::Proto(ProtoError::BadValue("AuthenticationOk")));
            }
            // A SASL exchange that never reached the server-final proof must
            // not be accepted: `AuthenticationOk` alone would let a malicious
            // publisher skip mutual authentication.
            match state {
              AuthState::Init | AuthState::SaslVerified => state = AuthState::AuthOk,
              _ => {
                return Err(Error::ReplRejected(
                  "server sent AuthenticationOk before SCRAM verification".to_owned(),
                ));
              }
            }
          }
          10 => {
            if state != AuthState::Init {
              return Err(Error::ReplRejected(
                "server repeated the SASL mechanism list".to_owned(),
              ));
            }
            if !method_li(&body[4..]).any(|method| method == SCRAM_SHA_256) {
              return Err(Error::ReplRejected(
                "server does not offer SCRAM-SHA-256".to_owned(),
              ));
            }
            let client = ClientExchange::new(cfg.user.as_str(), cfg.password.as_str())?;
            let first = client.first();
            send_fe(
              stream,
              &mut out,
              &FeMessage::SaslInitialResponse(SaslInitialResponse {
                mechanism: SCRAM_SHA_256,
                data: Some(first.as_bytes()),
              }),
            )
            .await?;
            exchange = Some(client);
            state = AuthState::SaslInitialSent;
          }
          11 => {
            if state != AuthState::SaslInitialSent {
              return Err(Error::ReplRejected(
                "server sent an unexpected SASL challenge".to_owned(),
              ));
            }
            let server_first = decode_utf8(&body[4..])?;
            let client = exchange.as_mut().ok_or(Error::ReplUnexpectedTag(b'R'))?;
            let final_msg = client.final_message(server_first)?;
            send_fe(
              stream,
              &mut out,
              &FeMessage::SaslResponse(SaslResponse {
                data: final_msg.as_bytes(),
              }),
            )
            .await?;
            state = AuthState::SaslFinalSent;
          }
          12 => {
            if state != AuthState::SaslFinalSent {
              return Err(Error::ReplRejected(
                "server sent an unexpected SASL verifier".to_owned(),
              ));
            }
            let server_final = decode_utf8(&body[4..])?;
            let client = exchange.as_mut().ok_or(Error::ReplUnexpectedTag(b'R'))?;
            client.verify_server_final(server_final)?;
            state = AuthState::SaslVerified;
          }
          code => {
            return Err(Error::ReplRejected(format!(
              "unsupported authentication request {code}"
            )));
          }
        }
      }
      b'E' => {
        let message = error_message(&body).unwrap_or("startup rejected");
        return Err(Error::ReplRejected(message.to_owned()));
      }
      b'K' => {
        if state != AuthState::AuthOk {
          return Err(Error::ReplRejected(
            "server sent BackendKeyData before AuthenticationOk".to_owned(),
          ));
        }
        let secret_len = body.len().saturating_sub(4);
        if !(anydb_pg_proto::MIN_CANCEL_SECRET_LEN..=anydb_pg_proto::MAX_CANCEL_SECRET_LEN)
          .contains(&secret_len)
        {
          return Err(Error::Proto(ProtoError::BadValue("backend key secret")));
        }
        process_id = read_i32(&body)?;
        secret = body[4..].to_vec();
      }
      b'Z' => {
        if state != AuthState::AuthOk {
          return Err(Error::ReplRejected(
            "server sent ReadyForQuery before AuthenticationOk".to_owned(),
          ));
        }
        break;
      }
      tag => return Err(Error::ReplUnexpectedTag(tag)),
    }
  }
  Ok((process_id, secret))
}

/// Encodes and writes one frontend message through the frame channel.
async fn send_fe(
  stream: &mut PgStream<IoStream<PlatDriver>>,
  out: &mut Vec<u8>,
  msg: &FeMessage<'_>,
) -> Result<()> {
  out.clear();
  msg.encode(out)?;
  // `FeMessage::encode` writes the tag, the length field and the body.
  stream.write_frame(out[0], &out[FRAME_HEADER_LEN..]).await?;
  stream.flush().await
}

/// Reads a big-endian `i32` at the front of `body`.
fn read_i32(body: &[u8]) -> Result<i32> {
  let raw: [u8; 4] = body
    .get(..4)
    .and_then(|head| head.try_into().ok())
    .ok_or(Error::UnexpectedEof)?;
  Ok(i32::from_be_bytes(raw))
}

/// Iterates the SASL mechanism names of an `AuthenticationSASL` body.
fn method_li(body: &[u8]) -> impl Iterator<Item = &str> {
  body
    .split(|byte| *byte == 0)
    .take_while(|method| !method.is_empty())
    .filter_map(|method| from_utf8(method).ok())
}

/// Extracts the primary `M` field of an `ErrorResponse` body.
fn error_message(body: &[u8]) -> Option<&str> {
  let mut rest = body;
  while let Some((&field, tail)) = rest.split_first() {
    if field == 0 {
      break;
    }
    let end = tail.iter().position(|byte| *byte == 0)?;
    if field == b'M' {
      return from_utf8(&tail[..end]).ok();
    }
    rest = tail.get(end + 1..)?;
  }
  None
}

/// Decodes a UTF-8 frame field into a protocol error.
fn decode_utf8(bytes: &[u8]) -> Result<&str> {
  from_utf8(bytes).map_err(|err| Error::Proto(ProtoError::Utf8(err)))
}
