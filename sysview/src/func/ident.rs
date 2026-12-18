//! SQL identifier parsing shared by `reg*` resolution and `parse_ident`.
//!
//! Unquoted segments fold to lower case and lose surrounding whitespace;
//! double-quoted segments keep their exact spelling and unescape `""`.

use core::{iter::Peekable, mem::take, str::Chars};

use anydb_base::SchemaId;

use crate::relation::{ANYDB_SCHEMA, INFORMATION_SCHEMA, PG_CATALOG};

/// Name of a synthesized system schema, if `schema_id` names one.
pub(super) const fn system_schema_name(schema_id: SchemaId) -> Option<&'static str> {
  if schema_id.get() == 0 {
    Some(PG_CATALOG)
  } else if schema_id.get() == u64::MAX {
    Some(INFORMATION_SCHEMA)
  } else if schema_id.get() == u64::MAX - 1 {
    Some(ANYDB_SCHEMA)
  } else {
    None
  }
}

/// One dotted identifier segment and its quoting state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IdentPart {
  /// Segment text after unquoting and case folding.
  pub(super) text: String,
  /// Whether the segment was double-quoted.
  pub(super) quoted: bool,
}

impl IdentPart {
  /// Whether a catalog name matches this segment under PostgreSQL's rules.
  pub(super) fn matches(&self, candidate: &str) -> bool {
    if self.quoted {
      candidate == self.text
    } else {
      candidate.eq_ignore_ascii_case(&self.text)
    }
  }
}

/// Splits a dotted identifier into its segments.
///
/// Returns `None` for malformed input: an unterminated quote, an empty
/// segment, or more than `max` segments.
pub(super) fn ident_part_li(text: &str, max: usize) -> Option<Vec<IdentPart>> {
  let raw = text.trim();
  if raw.is_empty() {
    return None;
  }
  let mut part_li: Vec<IdentPart> = Vec::new();
  let mut current = String::new();
  let mut quoted = false;
  let mut part_quoted = false;
  let mut started = false;
  let mut chars = raw.chars().peekable();
  while let Some(ch) = chars.next() {
    match ch {
      '"' if quoted && chars.peek() == Some(&'"') => {
        let _ = chars.next();
        current.push('"');
      }
      '"' => {
        quoted = !quoted;
        if !quoted {
          part_quoted = true;
        }
        started = true;
      }
      '.' if !quoted => {
        if !started || current.is_empty() {
          return None;
        }
        part_li.push(IdentPart {
          text: take_part(&mut current, part_quoted),
          quoted: part_quoted,
        });
        part_quoted = false;
        started = false;
      }
      _ => {
        current.push(ch);
        started = true;
      }
    }
  }
  if quoted || !started {
    return None;
  }
  let text = take_part(&mut current, part_quoted);
  if text.is_empty() && !part_quoted {
    return None;
  }
  part_li.push(IdentPart {
    text,
    quoted: part_quoted,
  });
  (part_li.len() <= max).then_some(part_li)
}

/// Splits an identifier list into its optional schema and its name.
pub(super) fn split_name_part(part_li: &[IdentPart]) -> Option<(Option<&IdentPart>, &IdentPart)> {
  match part_li {
    [name] => Some((None, name)),
    [schema, name] => Some((Some(schema), name)),
    _ => None,
  }
}

/// Strips a trailing `[]` array marker.
pub(super) fn strip_array_suffix(name: &str) -> (&str, bool) {
  name
    .strip_suffix("[]")
    .map_or((name, false), |base| (base, true))
}

fn take_part(current: &mut String, quoted: bool) -> String {
  let raw = take(current);
  if quoted {
    raw
  } else {
    raw.trim().to_ascii_lowercase()
  }
}

/// Splits `name(arg_type, ...)` into the name and its argument list.
pub(super) fn split_signature(text: &str) -> Option<(&str, Option<&str>)> {
  let raw = text.trim();
  let Some(open) = raw.find('(') else {
    return Some((raw, None));
  };
  let body = raw.get(open + 1..)?.strip_suffix(')')?;
  Some((raw.get(..open)?.trim(), Some(body)))
}

/// Splits a function argument list on top-level commas.
pub(super) fn split_arg_li(args: &str) -> Vec<&str> {
  let args = args.trim();
  if args.is_empty() {
    return Vec::new();
  }
  let mut out = Vec::new();
  let mut depth = 0_usize;
  let mut start = 0_usize;
  for (index, ch) in args.char_indices() {
    match ch {
      '(' => depth += 1,
      ')' => depth = depth.saturating_sub(1),
      ',' if depth == 0 => {
        out.push(args.get(start..index).unwrap_or_default().trim());
        start = index + 1;
      }
      _ => {}
    }
  }
  out.push(args.get(start..).unwrap_or_default().trim());
  out
}

/// Parses `parse_ident` input into its identifier list.
///
/// `strict` rejects trailing junk after the final identifier; a trailing dot
/// becomes an empty final element when `strict` is false, matching PostgreSQL.
pub(super) fn parse_ident_part_li(raw: &str, strict: bool) -> Option<Vec<String>> {
  let mut out: Vec<String> = Vec::new();
  let mut chars = raw.chars().peekable();
  skip_space(&mut chars);
  chars.peek()?;
  loop {
    let mut current = String::new();
    if chars.peek() == Some(&'"') {
      let _ = chars.next();
      let mut closed = false;
      while let Some(ch) = chars.next() {
        match ch {
          '"' if chars.peek() == Some(&'"') => {
            let _ = chars.next();
            current.push('"');
          }
          '"' => {
            closed = true;
            break;
          }
          other => current.push(other),
        }
      }
      if !closed {
        return None;
      }
      skip_space(&mut chars);
      if let Some(ch) = chars.peek()
        && *ch != '.'
      {
        if strict {
          return None;
        }
        out.push(current);
        return Some(out);
      }
    } else {
      while let Some(&ch) = chars.peek() {
        if ch == '.' || ch.is_whitespace() {
          break;
        }
        if ch == '"' {
          return None;
        }
        current.push(ch);
        let _ = chars.next();
      }
      let trimmed = current.trim().to_ascii_lowercase();
      if trimmed.is_empty() {
        return None;
      }
      current = trimmed;
      skip_space(&mut chars);
      if let Some(ch) = chars.peek()
        && *ch != '.'
      {
        if strict {
          return None;
        }
        out.push(current);
        return Some(out);
      }
    }
    out.push(current);
    match chars.next() {
      None => return Some(out),
      Some('.') => {
        skip_space(&mut chars);
        if chars.peek().is_none() {
          if strict {
            return None;
          }
          out.push(String::new());
          return Some(out);
        }
      }
      Some(_) => return None,
    }
  }
}

fn skip_space(chars: &mut Peekable<Chars<'_>>) {
  while chars.peek().is_some_and(|ch| ch.is_whitespace()) {
    let _ = chars.next();
  }
}
