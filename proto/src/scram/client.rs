//! Client side SCRAM-SHA-256 state machine.

use core::fmt;

use anydb_base::crypto::{ct_eq, hmac_sha256_parts, sha256};
use sha2::Sha256;

use super::{
  SCRAM_KEY_LEN, SCRAM_RAW_NONCE_LEN, ScramError, ScramResult, ServerFirstMessage, base64_decode,
  base64_decode_array, base64_encode, base64_encode_into, message, random_nonce, valid_nonce,
};

/// Client side of one SCRAM-SHA-256 handshake.
pub struct ClientExchange {
  username: String,
  password: String,
  nonce: String,
  client_first_bare: String,
  expected_server_signature: Option<[u8; SCRAM_KEY_LEN]>,
}

impl ClientExchange {
  /// Starts a handshake with a random client nonce.
  pub fn new(username: &str, password: &str) -> ScramResult<Self> {
    let nonce = base64_encode(random_nonce()?);
    Self::with_nonce_text(username, password, &nonce)
  }

  /// Starts a handshake with a caller supplied raw nonce.
  pub fn with_nonce(
    username: &str,
    password: &str,
    nonce: [u8; SCRAM_RAW_NONCE_LEN],
  ) -> ScramResult<Self> {
    let nonce = base64_encode(nonce);
    Self::with_nonce_text(username, password, &nonce)
  }

  /// Starts a handshake with a caller supplied nonce text.
  pub fn with_nonce_text(username: &str, password: &str, nonce: &str) -> ScramResult<Self> {
    if !valid_nonce(nonce) || username.chars().any(char::is_control) {
      return Err(ScramError::BadMessage);
    }
    let mut client_first_bare = String::with_capacity(8 + username.len() + nonce.len());
    client_first_bare.push_str("n=");
    escape_username(username, &mut client_first_bare);
    client_first_bare.push_str(",r=");
    client_first_bare.push_str(nonce);
    Ok(Self {
      username: username.to_owned(),
      password: password.to_owned(),
      nonce: nonce.to_owned(),
      client_first_bare,
      expected_server_signature: None,
    })
  }

  /// `client-first-message`.
  pub fn first(&self) -> String {
    let mut out = String::with_capacity(3 + self.client_first_bare.len());
    out.push_str("n,,");
    out.push_str(&self.client_first_bare);
    out
  }

  /// Verifies `server-first-message` and returns `client-final-message`.
  ///
  /// Can only be called once; a repeated call is rejected.
  pub fn final_message(&mut self, server_first: &str) -> ScramResult<String> {
    if self.expected_server_signature.is_some() {
      return Err(ScramError::BadState);
    }
    let server = ServerFirstMessage::parse(server_first)?;
    if !server.nonce.starts_with(&self.nonce) || server.nonce.len() <= self.nonce.len() {
      return Err(ScramError::NonceMismatch);
    }
    let salt = base64_decode(server.salt_base64.as_bytes())?;
    let prepared = super::prepared_password(self.password.as_bytes());
    let mut salted = [0u8; SCRAM_KEY_LEN];
    pbkdf2::pbkdf2_hmac::<Sha256>(
      prepared.as_ref(),
      &salt,
      server.iteration_count,
      &mut salted,
    );
    let client_key = hmac_sha256_parts(&salted, &[&b"Client Key"[..]]);
    let stored_key = sha256(&client_key);
    let server_key = hmac_sha256_parts(&salted, &[&b"Server Key"[..]]);

    // Base64 of the `n,,` GS2 header is a compile-time constant.
    const NO_CHANNEL_BINDING_B64: &str = "biws";
    let mut without_proof =
      String::with_capacity(16 + NO_CHANNEL_BINDING_B64.len() + server.nonce.len());
    without_proof.push_str("c=");
    without_proof.push_str(NO_CHANNEL_BINDING_B64);
    without_proof.push_str(",r=");
    without_proof.push_str(server.nonce);

    let auth_part_li: [&[u8]; 5] = [
      self.client_first_bare.as_bytes(),
      b",",
      server_first.as_bytes(),
      b",",
      without_proof.as_bytes(),
    ];
    let client_signature = hmac_sha256_parts(&stored_key, &auth_part_li);
    let mut proof = [0u8; SCRAM_KEY_LEN];
    for (out, (key, signature)) in proof
      .iter_mut()
      .zip(client_key.iter().zip(client_signature.iter()))
    {
      *out = key ^ signature;
    }
    self.expected_server_signature = Some(hmac_sha256_parts(&server_key, &auth_part_li));

    let mut out = without_proof;
    out.push_str(",p=");
    base64_encode_into(&proof, &mut out);
    Ok(out)
  }

  /// Verifies `server-final-message`.
  ///
  /// RFC 5802 permits optional extensions after the verifier, so any `k=value`
  /// tail is validated and ignored rather than rejected.
  pub fn verify_server_final(&mut self, input: &str) -> ScramResult<()> {
    let expected = self
      .expected_server_signature
      .as_ref()
      .ok_or(ScramError::BadState)?;
    if let Some(error) = input.strip_prefix("e=") {
      return Err(ScramError::ServerError(error.to_owned()));
    }
    let (verifier, extension) = input.split_once(',').unwrap_or((input, ""));
    let value = verifier.strip_prefix("v=").ok_or(ScramError::BadMessage)?;
    let signature = base64_decode_array::<SCRAM_KEY_LEN>(value.as_bytes())?;
    if !ct_eq(expected, &signature) {
      return Err(ScramError::AuthFailed);
    }
    if !extension.is_empty() {
      message::validate_extension(extension.split(','))?;
    }
    self.expected_server_signature = None;
    Ok(())
  }

  /// User name supplied at construction.
  #[inline]
  pub fn username(&self) -> &str {
    &self.username
  }
}

impl fmt::Debug for ClientExchange {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ClientExchange")
      .field("username", &self.username)
      .field("password", &"<redacted>")
      .field("nonce", &self.nonce)
      .finish_non_exhaustive()
  }
}

/// Escapes `=` and `,` as required by the SCRAM `saslname` grammar.
fn escape_username(username: &str, out: &mut String) {
  for ch in username.chars() {
    match ch {
      '=' => out.push_str("=3D"),
      ',' => out.push_str("=2C"),
      ch => out.push(ch),
    }
  }
}
