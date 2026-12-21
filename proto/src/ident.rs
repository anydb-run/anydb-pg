//! PostgreSQL identifier quoting.

/// Quotes one identifier unconditionally with double quotes.
///
/// Embedded double quotes are doubled so every caller shares the same
/// PostgreSQL-compatible escaping instead of keeping local copies.
#[must_use]
pub fn quote_ident(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  out
}
