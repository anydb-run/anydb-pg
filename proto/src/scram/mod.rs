//! Pure Rust `SCRAM-SHA-256` authentication (RFC 5802 and RFC 7677).
//!
//! The module is pure computation over byte slices: it holds no IO and no
//! runtime state, so the same code serves the server, the CLI client and
//! tests.

use core::str::from_utf8;
use std::{borrow::Cow, result::Result as StdResult};

use base64::{Engine as _, prelude::BASE64_STANDARD};

mod client;
mod exchange;
mod message;
mod secret;

pub use client::ClientExchange;
pub use exchange::ServerExchange;
pub use message::{ClientFinalMessage, ClientFirstMessage, ServerFirstMessage};
pub use secret::ServerSecret;

/// Mechanism name advertised during SASL negotiation.
pub const SCRAM_SHA_256: &str = "SCRAM-SHA-256";
/// Mechanisms this crate supports.
pub const SCRAM_METHOD_LI: &[&str] = &[SCRAM_SHA_256];
/// Raw server nonce length used by PostgreSQL.
pub const SCRAM_RAW_NONCE_LEN: usize = 18;
/// Length of `ClientKey`, `StoredKey` and `ServerKey`.
pub const SCRAM_KEY_LEN: usize = 32;
/// Default PBKDF2 iteration count.
pub const SCRAM_DEFAULT_ITERATION: u32 = 4_096;
/// Default salt length in bytes.
pub const SCRAM_SALT_LEN: usize = 16;
/// Upper bound accepted from a `server-first-message`.
pub const SCRAM_MAX_ITERATION: u32 = 1_000_000;
/// Upper bound on a SCRAM salt.
pub const SCRAM_MAX_SALT_LEN: usize = 1_024;
/// Upper bound on a SCRAM nonce.
pub const SCRAM_MAX_NONCE_LEN: usize = 4_096;

/// SCRAM handshake failure.
#[derive(Debug, thiserror::Error)]
pub enum ScramError {
  /// Message does not follow the SCRAM attribute grammar.
  #[error("invalid SCRAM message")]
  BadMessage,
  /// Base64 payload is malformed.
  #[error("invalid SCRAM base64")]
  Base64,
  /// Client requested channel binding this server does not provide.
  #[error("unsupported SCRAM channel binding")]
  ChannelBinding,
  /// Combined nonce does not match the value the server sent.
  #[error("SCRAM nonce mismatch")]
  NonceMismatch,
  /// Proof does not match the stored key.
  #[error("SCRAM authentication failed")]
  AuthFailed,
  /// The peer reported an authentication error.
  #[error("SCRAM server error: {0}")]
  ServerError(String),
  /// Iteration count must be positive and below the accepted maximum.
  #[error("invalid SCRAM iteration count")]
  BadIterationCount,
  /// Stored secret is malformed.
  #[error("invalid SCRAM server secret")]
  BadSecret,
  /// Random nonce or salt generation failed.
  #[error("SCRAM random generation failed")]
  Random,
  /// The handshake steps were called out of order.
  #[error("SCRAM handshake out of order")]
  BadState,
}

/// Result type of the SCRAM module.
pub type ScramResult<T> = StdResult<T, ScramError>;

/// Generates a random raw server nonce.
pub fn random_nonce() -> ScramResult<[u8; SCRAM_RAW_NONCE_LEN]> {
  let mut nonce = [0u8; SCRAM_RAW_NONCE_LEN];
  getrandom::fill(&mut nonce).map_err(|_| ScramError::Random)?;
  Ok(nonce)
}

/// Generates a random salt.
pub fn random_salt() -> ScramResult<[u8; SCRAM_SALT_LEN]> {
  let mut salt = [0u8; SCRAM_SALT_LEN];
  getrandom::fill(&mut salt).map_err(|_| ScramError::Random)?;
  Ok(salt)
}

/// Applies SASLprep to a password, falling back to the raw bytes when the
/// password is not UTF-8 or contains characters prohibited by RFC 4013, which
/// matches PostgreSQL's `pg_saslprep` behavior.
pub(crate) fn prepared_password(password: &[u8]) -> Cow<'_, [u8]> {
  let Ok(text) = from_utf8(password) else {
    return Cow::Borrowed(password);
  };
  match stringprep::saslprep(text) {
    Ok(Cow::Borrowed(text)) => Cow::Borrowed(text.as_bytes()),
    Ok(Cow::Owned(text)) => Cow::Owned(text.into_bytes()),
    Err(_) => Cow::Borrowed(password),
  }
}

/// Whether a nonce only contains RFC 5802 printable characters.
pub(crate) fn valid_nonce(nonce: &str) -> bool {
  !nonce.is_empty()
    && nonce.len() <= SCRAM_MAX_NONCE_LEN
    && nonce
      .bytes()
      .all(|byte| (0x21..=0x7e).contains(&byte) && byte != b',')
}

pub(crate) fn base64_encode(input: impl AsRef<[u8]>) -> String {
  BASE64_STANDARD.encode(input)
}

pub(crate) fn base64_encode_into(input: &[u8], out: &mut String) {
  BASE64_STANDARD.encode_string(input, out);
}

pub(crate) fn base64_decode(input: &[u8]) -> ScramResult<Vec<u8>> {
  BASE64_STANDARD
    .decode(input)
    .map_err(|_| ScramError::Base64)
}

pub(crate) fn base64_decode_array<const N: usize>(input: &[u8]) -> ScramResult<[u8; N]> {
  let mut buf = [0u8; N];
  let size = BASE64_STANDARD
    .decode_slice(input, &mut buf)
    .map_err(|_| ScramError::Base64)?;
  if size != N {
    return Err(ScramError::Base64);
  }
  Ok(buf)
}
