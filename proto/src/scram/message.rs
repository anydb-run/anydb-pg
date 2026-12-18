//! SCRAM message grammar.

use base64::{Engine as _, prelude::BASE64_STANDARD};
use itoa::Buffer;

use super::{ScramError, ScramResult, base64_decode_array, base64_encode, valid_nonce};

/// Validates but ignores SASL extensions of the form `k=value`.
pub(crate) fn validate_extension<'a>(part_iter: impl Iterator<Item = &'a str>) -> ScramResult<()> {
  for part in part_iter {
    // `m=` marks a mandatory extension this implementation does not support.
    if part.starts_with("m=") {
      return Err(ScramError::BadMessage);
    }
    let mut char_iter = part.chars();
    let Some(key) = char_iter.next() else {
      return Err(ScramError::BadMessage);
    };
    if !key.is_ascii_alphabetic() || char_iter.next() != Some('=') {
      return Err(ScramError::BadMessage);
    }
  }
  Ok(())
}

/// Parsed `client-first-message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientFirstMessage<'a> {
  /// `client-first-message-bare`, everything after the GS2 header.
  pub bare: &'a str,
  /// GS2 header including both commas, e.g. `n,,`.
  pub gs2_header: &'a str,
  /// Client nonce.
  pub nonce: &'a str,
  /// User name as sent, without `n=`, still SASL escaped.
  pub username: &'a str,
}

impl<'a> ClientFirstMessage<'a> {
  /// Parses a `client-first-message`.
  ///
  /// A non-empty authorization identity (`a=` in the GS2 header) is rejected
  /// because this server does not authorize alternate identities.
  pub fn parse(input: &'a str) -> ScramResult<Self> {
    let (flag, rest) = input.split_once(',').ok_or(ScramError::BadMessage)?;
    let (authzid, bare) = rest.split_once(',').ok_or(ScramError::BadMessage)?;
    if !authzid.is_empty() {
      return Err(ScramError::BadMessage);
    }
    match flag {
      "n" | "y" => {}
      flag if flag.starts_with("p=") => return Err(ScramError::ChannelBinding),
      _ => return Err(ScramError::BadMessage),
    }

    let gs2_len = input.len() - bare.len();
    let mut part_iter = bare.split(',');
    let username = part_iter.next().ok_or(ScramError::BadMessage)?;
    let username = username.strip_prefix("n=").ok_or(ScramError::BadMessage)?;
    let nonce = part_iter.next().ok_or(ScramError::BadMessage)?;
    let nonce = nonce.strip_prefix("r=").ok_or(ScramError::BadMessage)?;
    if !valid_nonce(nonce) {
      return Err(ScramError::BadMessage);
    }
    validate_extension(part_iter)?;

    Ok(Self {
      bare,
      gs2_header: &input[..gs2_len],
      nonce,
      username,
    })
  }

  /// Base64 channel binding data the client echoes in `client-final-message`.
  pub fn channel_binding(&self) -> String {
    base64_encode(self.gs2_header)
  }
}

/// Parsed `server-first-message`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerFirstMessage<'a> {
  /// Combined client and server nonce.
  pub nonce: &'a str,
  /// Base64 encoded salt.
  pub salt_base64: &'a str,
  /// PBKDF2 iteration count.
  pub iteration_count: u32,
}

impl<'a> ServerFirstMessage<'a> {
  /// Parses a `server-first-message`.
  ///
  /// RFC 5802 Section 7 fixes the order as `r=`, `s=`, `i=`, then optional
  /// extensions, so the attributes are consumed positionally instead of being
  /// matched anywhere in the string.
  pub fn parse(input: &'a str) -> ScramResult<Self> {
    let mut part_iter = input.split(',');
    let nonce = part_iter
      .next()
      .and_then(|part| part.strip_prefix("r="))
      .ok_or(ScramError::BadMessage)?;
    if !valid_nonce(nonce) {
      return Err(ScramError::BadMessage);
    }
    let salt_base64 = part_iter
      .next()
      .and_then(|part| part.strip_prefix("s="))
      .ok_or(ScramError::BadMessage)?;
    if salt_base64.is_empty() || salt_base64.len() > super::SCRAM_MAX_SALT_LEN * 2 {
      return Err(ScramError::BadMessage);
    }
    // Validate the encoding in a stack buffer; the client decodes it again
    // only when it derives the salted password.
    let mut salt_buf = [0_u8; super::SCRAM_MAX_SALT_LEN];
    let salt_len = BASE64_STANDARD
      .decode_slice(salt_base64.as_bytes(), &mut salt_buf)
      .map_err(|_| ScramError::Base64)?;
    if salt_len == 0 || salt_len > super::SCRAM_MAX_SALT_LEN {
      return Err(ScramError::BadMessage);
    }
    let iteration_text = part_iter
      .next()
      .and_then(|part| part.strip_prefix("i="))
      .ok_or(ScramError::BadMessage)?;
    let iteration_count = parse_iteration(iteration_text)?;
    validate_extension(part_iter)?;
    Ok(Self {
      nonce,
      salt_base64,
      iteration_count,
    })
  }
}

/// Parses a positive iteration count with no sign and no leading zero.
pub(crate) fn parse_iteration(text: &str) -> ScramResult<u32> {
  let first = text
    .as_bytes()
    .first()
    .ok_or(ScramError::BadIterationCount)?;
  if !matches!(first, b'1'..=b'9') || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return Err(ScramError::BadIterationCount);
  }
  let count = text
    .parse::<u32>()
    .map_err(|_| ScramError::BadIterationCount)?;
  if count > super::SCRAM_MAX_ITERATION {
    return Err(ScramError::BadIterationCount);
  }
  Ok(count)
}

/// Parsed `client-final-message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientFinalMessage<'a> {
  /// Message without the trailing `p=` attribute.
  pub without_proof: &'a str,
  /// Base64 channel binding data.
  pub channel_binding: &'a str,
  /// Combined nonce.
  pub nonce: &'a str,
  /// 32 byte client proof.
  pub proof: [u8; 32],
}

impl<'a> ClientFinalMessage<'a> {
  /// Parses a `client-final-message`.
  pub fn parse(input: &'a str) -> ScramResult<Self> {
    let (without_proof, proof) = input.rsplit_once(',').ok_or(ScramError::BadMessage)?;
    let mut part_iter = without_proof.split(',');
    let channel_binding = part_iter.next().ok_or(ScramError::BadMessage)?;
    let channel_binding = channel_binding
      .strip_prefix("c=")
      .ok_or(ScramError::BadMessage)?;
    let nonce = part_iter.next().ok_or(ScramError::BadMessage)?;
    let nonce = nonce.strip_prefix("r=").ok_or(ScramError::BadMessage)?;
    if !valid_nonce(nonce) {
      return Err(ScramError::BadMessage);
    }
    validate_extension(part_iter)?;

    let proof = proof.strip_prefix("p=").ok_or(ScramError::BadMessage)?;
    let proof = base64_decode_array::<32>(proof.as_bytes())?;
    Ok(Self {
      without_proof,
      channel_binding,
      nonce,
      proof,
    })
  }
}

/// Formats a `server-first-message` and returns it with the combined nonce.
pub(crate) fn build_server_first(
  client_nonce: &str,
  server_nonce: &str,
  salt_base64: &str,
  iteration_count: u32,
) -> (String, String) {
  let mut combined_nonce = String::with_capacity(client_nonce.len() + server_nonce.len());
  combined_nonce.push_str(client_nonce);
  combined_nonce.push_str(server_nonce);

  let mut text = String::with_capacity(64 + combined_nonce.len() + salt_base64.len());
  text.push_str("r=");
  text.push_str(&combined_nonce);
  text.push_str(",s=");
  text.push_str(salt_base64);
  text.push_str(",i=");
  let mut buffer = Buffer::new();
  text.push_str(buffer.format(iteration_count));
  (text, combined_nonce)
}
