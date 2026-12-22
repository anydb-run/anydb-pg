//! Blocking-free loopback client over the real `pg/net` transport.

use core::str::from_utf8;
use std::{io, net::SocketAddr};

use anydb_pg_proto::{BeMessage, ClientExchange, FeMessage, SaslInitialResponse, SaslResponse};
use hio::{current_net_core, net::Shutdown as IoShutdown, tcp::TcpStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

use super::{DATABASE, wire::error_response};

/// One frame read by the test client.
pub struct Frame {
  /// Complete frame including tag and length.
  raw: Vec<u8>,
}

impl Frame {
  /// Message tag.
  #[inline]
  pub fn tag(&self) -> u8 {
    self.raw[0]
  }

  /// Payload after the length field.
  #[inline]
  pub fn body(&self) -> &[u8] {
    &self.raw[5..]
  }

  /// Decodes the frame as a backend message.
  pub fn be(&self) -> BeMessage<'_> {
    BeMessage::parse_frame(&self.raw).expect("valid backend frame")
  }
}

/// Blocking-free loopback client over the real `pg/net` transport.
pub struct Client<S = TcpStream> {
  /// Connected stream.
  io: S,
}

impl<S: AsyncReadRent + AsyncWriteRent> Client<S> {
  /// Wraps an already connected transport, for a TLS client.
  pub fn new(io: S) -> Self {
    Self { io }
  }

  /// Consumes the client and returns the transport.
  pub fn into_inner(self) -> S {
    self.io
  }

  /// Sends raw bytes.
  pub async fn write(&mut self, raw: &[u8]) -> io::Result<()> {
    self.io.write_all(raw.to_vec()).await.0?;
    Ok(())
  }

  /// Sends one frontend message.
  pub async fn send(&mut self, message: &FeMessage<'_>) -> io::Result<()> {
    let mut raw = Vec::new();
    message.encode(&mut raw).expect("encode frontend message");
    self.write(&raw).await
  }

  /// Sends a raw startup packet.
  pub async fn startup(&mut self, param_li: &[(&str, &str)], proto: u32) -> io::Result<()> {
    let mut body = Vec::with_capacity(64);
    body.extend_from_slice(&proto.to_be_bytes());
    for (name, value) in param_li {
      body.extend_from_slice(name.as_bytes());
      body.push(0);
      body.extend_from_slice(value.as_bytes());
      body.push(0);
    }
    body.push(0);
    let len = u32::try_from(body.len() + 4).expect("startup length");
    let mut raw = Vec::with_capacity(body.len() + 4);
    raw.extend_from_slice(&len.to_be_bytes());
    raw.extend_from_slice(&body);
    self.write(&raw).await
  }

  /// Reads one frame.
  pub async fn frame(&mut self) -> io::Result<Frame> {
    let (res, head) = self.io.read_exact(vec![0u8; 5]).await;
    res?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let (res, body) = self.io.read_exact(vec![0u8; len - 4]).await;
    res?;
    let mut raw = head;
    raw.extend_from_slice(&body);
    Ok(Frame { raw })
  }

  /// Sends `Query`.
  pub async fn query(&mut self, sql: &str) -> io::Result<()> {
    self.send(&FeMessage::Query { query: sql }).await
  }

  /// Reads frames until `ReadyForQuery` and returns them, including the ready.
  pub async fn until_ready(&mut self) -> io::Result<Vec<Frame>> {
    let mut out = Vec::new();
    loop {
      let frame = self.frame().await?;
      let ready = frame.tag() == b'Z';
      out.push(frame);
      if ready {
        return Ok(out);
      }
    }
  }

  /// Performs SCRAM login and returns the backend key and parameters.
  pub async fn login(&mut self, user: &str, password: &str, proto: u32) -> io::Result<LoginInfo> {
    self
      .login_with(&[("user", user), ("database", DATABASE)], password, proto)
      .await
  }

  /// Performs SCRAM login with an explicit startup parameter list.
  pub async fn login_with(
    &mut self,
    param_li: &[(&str, &str)],
    password: &str,
    proto: u32,
  ) -> io::Result<LoginInfo> {
    let user = param_li
      .iter()
      .find_map(|(name, value)| (*name == "user").then_some(*value))
      .unwrap_or("");
    self.startup(param_li, proto).await?;
    let mut exchange: Option<ClientExchange> = None;
    let mut info = LoginInfo::default();
    loop {
      let frame = self.frame().await?;
      match frame.tag() {
        b'R' => {
          let code = i32::from_be_bytes([
            frame.body()[0],
            frame.body()[1],
            frame.body()[2],
            frame.body()[3],
          ]);
          match code {
            10 => {
              let client = ClientExchange::new(user, password).expect("SCRAM client");
              let first = client.first();
              self
                .send(&FeMessage::SaslInitialResponse(SaslInitialResponse {
                  mechanism: "SCRAM-SHA-256",
                  data: Some(first.as_bytes()),
                }))
                .await?;
              exchange = Some(client);
            }
            11 => {
              let text = from_utf8(&frame.body()[4..]).expect("server-first UTF-8");
              let client = exchange.as_mut().expect("SASL initial");
              let final_msg = client.final_message(text).expect("client final");
              self
                .send(&FeMessage::SaslResponse(SaslResponse {
                  data: final_msg.as_bytes(),
                }))
                .await?;
            }
            12 => {
              let text = from_utf8(&frame.body()[4..]).expect("server-final UTF-8");
              exchange
                .as_mut()
                .expect("SASL exchange")
                .verify_server_final(text)
                .expect("server signature");
            }
            0 => {}
            other => panic!("unexpected authentication code {other}"),
          }
        }
        b'S' => {
          let body = frame.body();
          let (name, rest) = split_cstr(body);
          let (value, _) = split_cstr(rest);
          info.param_li.push((name.to_owned(), value.to_owned()));
        }
        b'K' => {
          info.pid = i32::from_be_bytes([
            frame.body()[0],
            frame.body()[1],
            frame.body()[2],
            frame.body()[3],
          ]);
          info.secret = frame.body()[4..].to_vec();
        }
        b'v' => {
          let body = frame.body();
          let version = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
          let count = i32::from_be_bytes([body[4], body[5], body[6], body[7]]);
          let count = usize::try_from(count).expect("option count");
          let mut rest = &body[8..];
          let mut option_li = Vec::with_capacity(count);
          for _ in 0..count {
            let (name, tail) = split_cstr(rest);
            option_li.push(name.to_owned());
            rest = tail;
          }
          info.negotiated = Some((version, option_li));
        }
        b'Z' => return Ok(info),
        b'E' => {
          let response = error_response(&frame);
          return Err(io::Error::other(format!(
            "login rejected: {} {}",
            response.sqlstate.as_str(),
            response.message
          )));
        }
        other => panic!("unexpected login tag {other:#04x}"),
      }
    }
  }
}

impl Client<TcpStream> {
  /// Dials the loopback listener.
  pub async fn dial(addr: SocketAddr) -> io::Result<Self> {
    Ok(Self::new(
      TcpStream::connect(current_net_core(), addr).await?,
    ))
  }

  /// Sends a PostgreSQL `SSLRequest` and reports whether TLS was accepted.
  pub async fn request_ssl(&mut self) -> io::Result<bool> {
    let mut req = Vec::with_capacity(8);
    req.extend_from_slice(&8u32.to_be_bytes());
    req.extend_from_slice(&0x04D2_162Fu32.to_be_bytes());
    self.write(&req).await?;
    let (res, reply) = self.io.read_exact(vec![0u8; 1]).await;
    res?;
    Ok(reply[0] == b'S')
  }

  /// Sends one `CancelRequest` from a fresh connection.
  pub async fn cancel(addr: SocketAddr, pid: i32, secret: &[u8]) -> io::Result<()> {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    let mut raw = Vec::with_capacity(16 + secret.len());
    let len = u32::try_from(12 + secret.len()).expect("cancel length");
    raw.extend_from_slice(&len.to_be_bytes());
    raw.extend_from_slice(&0x04D2_162Eu32.to_be_bytes());
    raw.extend_from_slice(&pid.to_be_bytes());
    raw.extend_from_slice(secret);
    io.write_all(raw).await.0?;
    io.shutdown(IoShutdown::Both).await?;
    Ok(())
  }
}

/// Backend key and reported parameters of a successful login.
#[derive(Debug, Default)]
pub struct LoginInfo {
  /// Backend process id.
  pub pid: i32,
  /// Cancel secret bytes.
  pub secret: Vec<u8>,
  /// Reported `ParameterStatus` pairs.
  pub param_li: Vec<(String, String)>,
  /// `NegotiateProtocolVersion` payload: the version and unknown options.
  pub negotiated: Option<(u32, Vec<String>)>,
}

impl LoginInfo {
  /// Value of one reported parameter.
  pub fn param(&self, name: &str) -> Option<&str> {
    self
      .param_li
      .iter()
      .find_map(|(key, value)| (key == name).then_some(value.as_str()))
  }
}

/// Splits one NUL-terminated string.
fn split_cstr(raw: &[u8]) -> (&str, &[u8]) {
  let end = raw.iter().position(|byte| *byte == 0).expect("NUL");
  (from_utf8(&raw[..end]).expect("UTF-8"), &raw[end + 1..])
}
