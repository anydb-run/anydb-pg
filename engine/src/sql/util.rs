//! Shared SQL helper utilities reused across embedded execution, DDL, DML, and Tier-2 modules.

use core::{
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_base::now_ms;
use anydb_pg_err::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_pg_parser::parse;
use anydb_pg_proto::{PgResult, pg_error};
use ihash::HashMap;

/// Split one rendered `search_path` value into schema names.
pub(crate) fn search_path_li(value: &str) -> Vec<String> {
  let mut out = Vec::new();
  for part in value.split(',') {
    let token = part.trim();
    if token.is_empty() {
      continue;
    }
    let quoted = matches!(token.as_bytes().first(), Some(b'\'' | b'"'));
    let name = unquote(token);
    if name.is_empty() {
      continue;
    }
    if name == "$user" {
      out.push(String::from("$user"));
    } else if quoted {
      out.push(name.to_owned());
    } else {
      out.push(name.to_ascii_lowercase());
    }
  }
  out
}

/// Effective `search_path` of one session.
///
/// An unset GUC keeps the PostgreSQL default `"$user", public`; an explicitly
/// empty value resolves to an empty path instead of silently restoring the
/// default.
pub(crate) fn effective_search_path(guc: Option<&HashMap<String, String>>) -> Vec<String> {
  match guc.and_then(|map| map.get("search_path")) {
    None => vec![String::from("$user"), String::from("public")],
    Some(raw) => search_path_li(raw),
  }
}

/// Canonical rendering of one `search_path` value.
pub(crate) fn canonical_search_path(value: &str) -> String {
  search_path_li(value)
    .into_iter()
    .map(|name| {
      if name == "$user" {
        String::from("\"$user\"")
      } else {
        name
      }
    })
    .collect::<Vec<_>>()
    .join(", ")
}

/// Removes one matching outer pair of single or double quotes when present.
pub(crate) fn unquote(value: &str) -> &str {
  let raw = value.as_bytes();
  if raw.len() >= 2 {
    let first = raw[0];
    let last = raw[raw.len() - 1];
    if (first == b'\'' && last == b'\'') || (first == b'"' && last == b'"') {
      return &value[1..value.len() - 1];
    }
  }
  value
}

/// Parses a `$tag$` dollar-quote delimiter at the start of `s`, returning its byte length.
pub(crate) fn parse_dollar_tag(s: &str) -> Option<usize> {
  let byte_li = s.as_bytes();
  if byte_li.first() != Some(&b'$') {
    return None;
  }
  for (idx, b) in byte_li.iter().enumerate().skip(1) {
    if *b == b'$' {
      return Some(idx + 1);
    }
    if !(b.is_ascii_alphanumeric() || *b == b'_') {
      return None;
    }
  }
  None
}

/// Checks whether `text` begins with the sequence of ASCII keywords `kw_li`,
/// allowing arbitrary whitespace and SQL comments between tokens.
pub(crate) fn has_kw_prefix(text: &str, kw_li: &[&str]) -> bool {
  let byte_li = text.as_bytes();
  let mut idx = 0;
  for (pos, kw) in kw_li.iter().enumerate() {
    loop {
      while idx < byte_li.len() && byte_li[idx].is_ascii_whitespace() {
        idx += 1;
      }
      if byte_li.get(idx) == Some(&b'-') && byte_li.get(idx + 1) == Some(&b'-') {
        idx += 2;
        while idx < byte_li.len() && byte_li[idx] != b'\n' {
          idx += 1;
        }
        continue;
      }
      if byte_li.get(idx) == Some(&b'/') && byte_li.get(idx + 1) == Some(&b'*') {
        idx += 2;
        let mut depth = 1_u32;
        while idx < byte_li.len() && depth > 0 {
          if byte_li[idx] == b'/' && byte_li.get(idx + 1) == Some(&b'*') {
            depth = depth.saturating_add(1);
            idx += 2;
          } else if byte_li[idx] == b'*' && byte_li.get(idx + 1) == Some(&b'/') {
            depth -= 1;
            idx += 2;
          } else {
            idx += 1;
          }
        }
        continue;
      }
      break;
    }
    let start = idx;
    while idx < byte_li.len() && (byte_li[idx].is_ascii_alphanumeric() || byte_li[idx] == b'_') {
      idx += 1;
    }
    if !text[start..idx].eq_ignore_ascii_case(kw) {
      return false;
    }
    if pos + 1 == kw_li.len() {
      return byte_li
        .get(idx)
        .is_none_or(|b| b.is_ascii_whitespace() || matches!(*b, b'(' | b'$' | b';'));
    }
  }
  true
}

/// Splits `text` on `sep` outside `'...'`, `E'...'` (with `\'`), `"..."`, `$tag$...$tag$`,
/// comments (`--`, `/* ... */`), parentheses `(...)`, and brackets `[...]`.
pub(crate) fn split_top_level(text: &str, sep: char) -> Vec<&str> {
  let byte_li = text.as_bytes();
  let mut out = Vec::new();
  let mut paren_depth = 0_u32;
  let mut bracket_depth = 0_u32;
  let mut start = 0;
  let mut idx = 0;
  while idx < byte_li.len() {
    let b = byte_li[idx];
    if b == b'-' && byte_li.get(idx + 1) == Some(&b'-') {
      idx += 2;
      while idx < byte_li.len() && byte_li[idx] != b'\n' {
        idx += 1;
      }
      continue;
    }
    if b == b'/' && byte_li.get(idx + 1) == Some(&b'*') {
      idx += 2;
      let mut block_depth = 1_u32;
      while idx < byte_li.len() && block_depth > 0 {
        if byte_li[idx] == b'/' && byte_li.get(idx + 1) == Some(&b'*') {
          block_depth = block_depth.saturating_add(1);
          idx += 2;
        } else if byte_li[idx] == b'*' && byte_li.get(idx + 1) == Some(&b'/') {
          block_depth -= 1;
          idx += 2;
        } else {
          idx += 1;
        }
      }
      continue;
    }
    if (b == b'e' || b == b'E')
      && byte_li.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !(byte_li[idx - 1].is_ascii_alphanumeric() || byte_li[idx - 1] == b'_'))
    {
      idx = skip_escape_single_quoted(text, idx + 2);
      continue;
    }
    if b == b'\'' {
      idx = skip_single_quoted(byte_li, idx + 1);
      continue;
    }
    if b == b'"' {
      idx = skip_double_quoted(byte_li, idx + 1);
      continue;
    }
    if b == b'$'
      && let Some(tag_len) = parse_dollar_tag(&text[idx..])
    {
      let tag = &byte_li[idx..idx + tag_len];
      idx += tag_len;
      while idx + tag.len() <= byte_li.len() {
        if &byte_li[idx..idx + tag.len()] == tag {
          idx += tag.len();
          break;
        }
        idx += 1;
      }
      if idx > byte_li.len() {
        idx = byte_li.len();
      }
      continue;
    }
    let ch = text[idx..].chars().next().unwrap_or('\0');
    let ch_len = ch.len_utf8();
    match ch {
      '(' => paren_depth = paren_depth.saturating_add(1),
      ')' => paren_depth = paren_depth.saturating_sub(1),
      '[' => bracket_depth = bracket_depth.saturating_add(1),
      ']' => bracket_depth = bracket_depth.saturating_sub(1),
      _ if paren_depth == 0 && bracket_depth == 0 && ch == sep => {
        out.push(&text[start..idx]);
        start = idx + ch_len;
      }
      _ => {}
    }
    idx += ch_len;
  }
  out.push(&text[start..]);
  out
}

fn skip_single_quoted(byte_li: &[u8], mut idx: usize) -> usize {
  while idx < byte_li.len() {
    if byte_li[idx] == b'\'' {
      if byte_li.get(idx + 1) == Some(&b'\'') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  byte_li.len()
}

fn skip_escape_single_quoted(text: &str, mut idx: usize) -> usize {
  let byte_li = text.as_bytes();
  while idx < byte_li.len() {
    if byte_li[idx] == b'\\' {
      idx += 1;
      if idx < byte_li.len() {
        let ch = text[idx..].chars().next().unwrap_or('\0');
        idx += ch.len_utf8();
      }
      continue;
    }
    if byte_li[idx] == b'\'' {
      if byte_li.get(idx + 1) == Some(&b'\'') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  byte_li.len()
}

fn skip_double_quoted(byte_li: &[u8], mut idx: usize) -> usize {
  while idx < byte_li.len() {
    if byte_li[idx] == b'"' {
      if byte_li.get(idx + 1) == Some(&b'"') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  byte_li.len()
}

/// Splits a multi-statement SQL string into trimmed non-empty statements.
pub(crate) fn split_sql_stmt_li(sql: &str) -> Vec<&str> {
  if let Ok(parsed) = parse(sql)
    && !parsed.stmt_li.is_empty()
  {
    let mut out: Vec<&str> = parsed
      .stmt_li
      .iter()
      .map(|id| parsed.stmt(*id).span().slice(sql).trim())
      .filter(|text| !text.is_empty())
      .collect();
    if out.is_empty() {
      out.push("");
    }
    return out;
  }
  let mut out: Vec<&str> = split_top_level(sql, ';')
    .into_iter()
    .map(str::trim)
    .filter(|text| !text.is_empty())
    .collect();
  if out.is_empty() {
    out.push("");
  }
  out
}

/// Current wall-clock timestamp in milliseconds since the Unix epoch.
pub(crate) fn unix_now_ms() -> u64 {
  now_ms()
}

/// Parses a PostgreSQL duration literal such as `'500ms'`, `'5s'`, `'2min'`, or plain milliseconds.
pub(crate) fn parse_duration_ms(value: &str) -> PgResult<u64> {
  let value = value
    .trim()
    .trim_matches(|ch: char| ch == '\'' || ch == ';');
  let invalid = || {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid value for timeout configuration: \"{value}\""),
    )
  };
  if let Some(ms) = value.strip_suffix("ms") {
    return ms.trim().parse().map_err(|_| invalid());
  }
  if let Some(sec) = value.strip_suffix('s') {
    return sec
      .trim()
      .parse::<u64>()
      .map(|sec| sec.saturating_mul(1_000))
      .map_err(|_| invalid());
  }
  if let Some(min) = value.strip_suffix("min") {
    return min
      .trim()
      .parse::<u64>()
      .map(|min| min.saturating_mul(60_000))
      .map_err(|_| invalid());
  }
  value.parse().map_err(|_| invalid())
}

/// Polls a bounded batch of fallible futures concurrently, preserving input order
/// and returning on the first error.
pub(crate) async fn join_wave<F, T, E>(fut_li: Vec<F>) -> Result<Vec<T>, E>
where
  F: Future<Output = Result<T, E>>,
{
  type PendingWave<F> = Vec<(usize, Pin<Box<F>>)>;
  let len = fut_li.len();
  let mut pending_li: PendingWave<F> = fut_li
    .into_iter()
    .enumerate()
    .map(|(idx, fut)| (idx, Box::pin(fut)))
    .collect();
  let mut out: Vec<Option<T>> = (0..len).map(|_| None).collect();
  poll_fn(|cx: &mut Context<'_>| {
    let mut idx = 0usize;
    while idx < pending_li.len() {
      let (slot_idx, fut) = &mut pending_li[idx];
      match fut.as_mut().poll(cx) {
        Poll::Ready(Ok(val)) => {
          out[*slot_idx] = Some(val);
          pending_li.swap_remove(idx);
        }
        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
        Poll::Pending => idx += 1,
      }
    }
    if pending_li.is_empty() {
      Poll::Ready(Ok(take(&mut out).into_iter().flatten().collect()))
    } else {
      Poll::Pending
    }
  })
  .await
}

/// Strips the PostgreSQL `pg_catalog.` qualifier before the engine-neutral
/// configuration lookup.
pub(crate) fn pg_config_name(raw: &str) -> &str {
  let name = raw.trim();
  match name.as_bytes().get(..11) {
    Some(prefix) if prefix.eq_ignore_ascii_case(b"pg_catalog.") => &name[11..],
    _ => name,
  }
}
