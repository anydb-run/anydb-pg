//! Server side SCRAM secret handling.

use core::fmt;

use anydb_base::crypto::{ct_eq, hmac_sha256_parts, sha256};
use itoa::Buffer;
use sha2::Sha256;

use super::{
  ScramError, ScramResult, base64_decode, base64_decode_array, base64_encode, base64_encode_into,
};

const VERIFIER_PREFIX: &str = "SCRAM-SHA-256$";

/// PostgreSQL `pg_authid.rolpassword` SCRAM verifier.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerSecret {
  iteration_count: u32,
  salt_base64: Box<str>,
  stored_key: [u8; super::SCRAM_KEY_LEN],
  server_key: [u8; super::SCRAM_KEY_LEN],
}

impl fmt::Debug for ServerSecret {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ServerSecret")
      .field("iteration_count", &self.iteration_count)
      .field("salt_base64", &self.salt_base64)
      .finish_non_exhaustive()
  }
}

impl ServerSecret {
  /// Parses `SCRAM-SHA-256$<iterations>:<salt>$<stored_key>:<server_key>`.
  pub fn parse(input: &str) -> ScramResult<Self> {
    let rest = input
      .strip_prefix(VERIFIER_PREFIX)
      .ok_or(ScramError::BadSecret)?;
    let (param, key_raw) = rest.split_once('$').ok_or(ScramError::BadSecret)?;
    let (iteration_count, salt_base64) = param.split_once(':').ok_or(ScramError::BadSecret)?;
    let (stored_key, server_key) = key_raw.split_once(':').ok_or(ScramError::BadSecret)?;
    let iteration_count = super::message::parse_iteration(iteration_count)?;
    let salt = base64_decode(salt_base64.as_bytes())?;
    if salt.is_empty() || salt.len() > super::SCRAM_MAX_SALT_LEN {
      return Err(ScramError::BadSecret);
    }
    Ok(Self {
      iteration_count,
      salt_base64: salt_base64.into(),
      stored_key: base64_decode_array(stored_key.as_bytes())?,
      server_key: base64_decode_array(server_key.as_bytes())?,
    })
  }

  /// Derives a verifier from a cleartext password and salt.
  pub fn from_password(password: &[u8], salt: &[u8], iteration_count: u32) -> ScramResult<Self> {
    if iteration_count == 0 || iteration_count > super::SCRAM_MAX_ITERATION {
      return Err(ScramError::BadIterationCount);
    }
    if salt.is_empty() || salt.len() > super::SCRAM_MAX_SALT_LEN {
      return Err(ScramError::BadSecret);
    }
    let prepared = super::prepared_password(password);
    let mut salted = [0u8; super::SCRAM_KEY_LEN];
    pbkdf2::pbkdf2_hmac::<Sha256>(prepared.as_ref(), salt, iteration_count, &mut salted);
    let client_key = hmac_sha256_parts(&salted, &[&b"Client Key"[..]]);
    let stored_key = sha256(&client_key);
    let server_key = hmac_sha256_parts(&salted, &[&b"Server Key"[..]]);
    Ok(Self {
      iteration_count,
      salt_base64: base64_encode(salt).into(),
      stored_key,
      server_key,
    })
  }

  /// Iteration count.
  #[inline]
  pub fn iteration_count(&self) -> u32 {
    self.iteration_count
  }

  /// Base64 encoded salt.
  #[inline]
  pub fn salt_base64(&self) -> &str {
    &self.salt_base64
  }

  /// Renders the PostgreSQL verifier string.
  pub fn encode(&self) -> String {
    let mut out = String::with_capacity(128);
    out.push_str(VERIFIER_PREFIX);
    out.push_str(Buffer::new().format(self.iteration_count));
    out.push(':');
    out.push_str(&self.salt_base64);
    out.push('$');
    base64_encode_into(&self.stored_key, &mut out);
    out.push(':');
    base64_encode_into(&self.server_key, &mut out);
    out
  }

  /// Verifies the client proof and derives the signature the client expects.
  ///
  /// `auth_part_li` is the `client-first-bare`, the server-first message and
  /// the client-final-without-proof, in that order, so the caller never has to
  /// concatenate them.
  pub(crate) fn finish(
    &self,
    auth_part_li: &[&[u8]],
    proof: &[u8; super::SCRAM_KEY_LEN],
  ) -> ScramResult<[u8; super::SCRAM_KEY_LEN]> {
    let client_signature = hmac_sha256_parts(&self.stored_key, auth_part_li);
    let mut client_key = [0u8; super::SCRAM_KEY_LEN];
    for (out, (proof, signature)) in client_key
      .iter_mut()
      .zip(proof.iter().zip(client_signature.iter()))
    {
      *out = proof ^ signature;
    }
    let computed = sha256(&client_key);
    if !ct_eq(&computed, &self.stored_key) {
      return Err(ScramError::AuthFailed);
    }
    Ok(hmac_sha256_parts(&self.server_key, auth_part_li))
  }
}
