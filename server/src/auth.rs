//! SCRAM-SHA-256 login exchange.
//!
//! The verifier comes from the org-scoped `OrgRole` row resolved through
//! `SYS_META_ROLE`; the server never sees a clear-text password. Every
//! comparison inside `pg/proto` is constant time, and the SCRAM nonce is drawn
//! from the operating system CSPRNG.

use core::str::from_utf8;
use std::borrow::Cow;

use anydb_base::PgDiag;
use anydb_pg_err::SQLSTATE_INVALID_PASSWORD;
use anydb_pg_net::Conn;
use anydb_pg_proto::{
  AuthKind, BeMessage, FeMessage, SCRAM_METHOD_LI, SCRAM_SHA_256, ServerExchange, ServerSecret,
};

use crate::{
  encode,
  error::{Error, Result},
  guc,
};

/// Runs the server side of a SCRAM-SHA-256 handshake.
///
/// # Errors
///
/// Returns a protocol, transport or SCRAM failure. Authentication failures are
/// reported as [`Error::Scram`] and map to SQLSTATE `28P01`.
pub async fn scram_handshake(conn: &mut Conn, verifier: &[u8]) -> Result<()> {
  let text = guc::verifier_text(verifier).ok_or(Error::Login("invalid stored SCRAM verifier"))?;
  let secret = ServerSecret::parse(text)?;
  let mut exchange = ServerExchange::random(&secret)?;

  send(
    conn,
    &BeMessage::AuthenticationSasl {
      method_li: Cow::Borrowed(SCRAM_METHOD_LI),
    },
  )
  .await?;
  let first = exchange.client_first(&read_text(conn, AuthKind::SaslInitial).await?)?;
  send(
    conn,
    &BeMessage::AuthenticationSaslContinue {
      data: first.as_bytes(),
    },
  )
  .await?;
  let final_msg = exchange.client_final(&read_text(conn, AuthKind::SaslResponse).await?)?;
  // The final proof and the success notice travel in one flush.
  encode::send_be(
    conn,
    &BeMessage::AuthenticationSaslFinal {
      data: final_msg.as_bytes(),
    },
  )?;
  encode::send_be(conn, &BeMessage::AuthenticationOk)?;
  conn.flush().await?;
  Ok(())
}

/// Queues one authentication message and flushes it immediately.
async fn send(conn: &mut Conn, message: &BeMessage<'_>) -> Result<()> {
  encode::send_be(conn, message)?;
  conn.flush().await?;
  Ok(())
}

/// Reads one `p` frame and returns its authentication payload as text.
async fn read_text(conn: &mut Conn, auth: AuthKind) -> Result<String> {
  let Some(frame) = conn.stream.read_frame().await? else {
    return Err(Error::Login("client closed during authentication"));
  };
  if frame.tag != b'p' {
    return Err(Error::Startup("expected an authentication response"));
  }
  let message = encode::parse_fe_body(frame.tag, frame.body, auth)?;
  let text = match message {
    FeMessage::SaslInitialResponse(init) => {
      if init.mechanism != SCRAM_SHA_256 {
        return Err(Error::Login("unsupported SASL mechanism"));
      }
      if init.data.is_none() {
        return Err(Error::Login("missing SASL initial response"));
      }
      init.data
    }
    FeMessage::SaslResponse(response) => Some(response.data),
    _ => return Err(Error::Startup("unexpected authentication message")),
  };
  let text = text.ok_or(Error::Login("missing SASL response"))?;
  from_utf8(text)
    .map(str::to_owned)
    .map_err(|_| Error::Login("SASL response is not UTF-8"))
}

/// Maps a SCRAM failure to the generic password diagnostic.
#[must_use]
pub fn auth_failure(user: &str) -> PgDiag {
  PgDiag::new(
    SQLSTATE_INVALID_PASSWORD,
    format!("password authentication failed for user \"{user}\""),
  )
}
