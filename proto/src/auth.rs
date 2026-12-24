//! PostgreSQL MD5 password response.

use core::{fmt, str::from_utf8_unchecked};

use anydb_base::Md5;

/// Length of a `md5` password response including the `md5` prefix.
pub const MD5_PASSWORD_LEN: usize = 35;

/// Password response for `AuthenticationMd5Password`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Md5Password([u8; MD5_PASSWORD_LEN]);

impl Md5Password {
  /// Response text, e.g. `md5...`.
  pub fn as_str(&self) -> &str {
    // SAFETY: the constructor only stores `md5` and lower-case hex digits.
    unsafe { from_utf8_unchecked(&self.0) }
  }

  /// Raw response bytes.
  #[inline]
  pub const fn as_bytes(&self) -> &[u8; MD5_PASSWORD_LEN] {
    &self.0
  }
}

impl AsRef<str> for Md5Password {
  #[inline]
  fn as_ref(&self) -> &str {
    self.as_str()
  }
}

impl fmt::Display for Md5Password {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl fmt::Debug for Md5Password {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self.as_str(), f)
  }
}

/// Computes the response to `AuthenticationMd5Password`.
///
/// The formula is `md5(md5(password || user) || salt)`, hex encoded and
/// prefixed with `md5`.
pub fn md5_password(password: &[u8], user: &str, salt: [u8; 4]) -> Md5Password {
  let mut inner_hasher = Md5::new();
  inner_hasher.update(password);
  inner_hasher.update(user.as_bytes());
  let inner = inner_hasher.finalize();
  let mut hex_buf = Vec::with_capacity(32);
  pg_bytea::write_hex(&inner, &mut hex_buf);
  let mut outer_hasher = Md5::new();
  outer_hasher.update(&hex_buf);
  outer_hasher.update(&salt);
  let outer = outer_hasher.finalize();
  hex_buf.clear();
  pg_bytea::write_hex(&outer, &mut hex_buf);
  let mut response = [0_u8; MD5_PASSWORD_LEN];
  response[..3].copy_from_slice(b"md5");
  response[3..].copy_from_slice(&hex_buf);
  Md5Password(response)
}
