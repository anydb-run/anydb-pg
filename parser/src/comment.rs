//! SQL comment stripping shared by the wire front end and the executors.
//!
//! The PostgreSQL session classifies `SET LOCAL`, `SHOW` and replication
//! commands before the parser sees them, and the embedded engine strips
//! comments before its keyword scan. Both must apply the same lexical rules so
//! a comment can never hide or split a statement differently on the two paths.
//!
//! Quoted literals, quoted identifiers and dollar-quoted bodies are copied
//! verbatim, and non-ASCII text is copied by `char` so multi-byte UTF-8 never
//! turns into mojibake (the previous byte-to-`char` cast did).

use std::borrow::Cow;

/// Removes SQL line comments and nested block comments.
///
/// Returns [`Cow::Borrowed`] when the input contains no comment opener, so the
/// front-end hot path stays allocation-free.
#[must_use]
pub fn strip_sql_comments(sql: &str) -> Cow<'_, str> {
  let raw = sql.as_bytes();
  if !sql.contains("--") && !sql.contains("/*") {
    return Cow::Borrowed(sql);
  }
  let mut out = String::with_capacity(sql.len());
  let mut idx = 0;
  let mut block_depth = 0_u32;
  let mut in_single = false;
  let mut in_escape_single = false;
  let mut in_double = false;
  let mut dollar_tag: Option<&str> = None;

  while idx < raw.len() {
    if block_depth > 0 {
      if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
        block_depth = block_depth.saturating_add(1);
        idx += 2;
      } else if raw[idx] == b'*' && raw.get(idx + 1) == Some(&b'/') {
        block_depth -= 1;
        idx += 2;
        if block_depth == 0 {
          out.push(' ');
        }
      } else {
        idx += next_char_len(sql, idx);
      }
      continue;
    }

    if let Some(tag) = dollar_tag {
      if raw[idx] == b'$' && sql[idx..].starts_with(tag) {
        out.push_str(tag);
        idx += tag.len();
        dollar_tag = None;
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      continue;
    }

    if in_single {
      if in_escape_single && raw[idx] == b'\\' {
        out.push('\\');
        idx += 1;
        if idx < raw.len() {
          let ch = sql[idx..].chars().next().unwrap_or('\0');
          out.push(ch);
          idx += ch.len_utf8();
        }
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '\'' {
        if raw.get(idx) == Some(&b'\'') {
          out.push('\'');
          idx += 1;
        } else {
          in_single = false;
          in_escape_single = false;
        }
      }
      continue;
    }

    if in_double {
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '"' {
        if raw.get(idx) == Some(&b'"') {
          out.push('"');
          idx += 1;
        } else {
          in_double = false;
        }
      }
      continue;
    }

    if raw[idx] == b'-' && raw.get(idx + 1) == Some(&b'-') {
      idx += 2;
      while idx < raw.len() && raw[idx] != b'\n' {
        idx += next_char_len(sql, idx);
      }
      if idx < raw.len() {
        out.push('\n');
        idx += 1;
      }
      continue;
    }

    if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
      block_depth = 1;
      idx += 2;
      continue;
    }

    if (raw[idx] == b'e' || raw[idx] == b'E')
      && raw.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !(raw[idx - 1].is_ascii_alphanumeric() || raw[idx - 1] == b'_'))
    {
      in_single = true;
      in_escape_single = true;
      out.push(raw[idx] as char);
      out.push('\'');
      idx += 2;
      continue;
    }

    if raw[idx] == b'\'' {
      in_single = true;
      in_escape_single = false;
      out.push('\'');
      idx += 1;
      continue;
    }

    if raw[idx] == b'"' {
      in_double = true;
      out.push('"');
      idx += 1;
      continue;
    }

    if raw[idx] == b'$'
      && let Some(tag_len) = dollar_tag_len(&sql[idx..])
    {
      let tag = &sql[idx..idx + tag_len];
      out.push_str(tag);
      idx += tag_len;
      dollar_tag = Some(tag);
      continue;
    }

    let ch = sql[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    idx += ch.len_utf8();
  }
  Cow::Owned(out)
}

/// Byte length of the next UTF-8 scalar; a malformed byte advances by one.
fn next_char_len(sql: &str, idx: usize) -> usize {
  sql[idx..].chars().next().map_or(1, char::len_utf8)
}

/// Length of a `$tag$` opening delimiter at the start of `text`.
fn dollar_tag_len(text: &str) -> Option<usize> {
  let byte_li = text.as_bytes();
  if byte_li.first() != Some(&b'$') {
    return None;
  }
  for (idx, byte) in byte_li.iter().enumerate().skip(1) {
    if *byte == b'$' {
      return Some(idx + 1);
    }
    if !(byte.is_ascii_alphanumeric() || *byte == b'_') {
      return None;
    }
  }
  None
}
