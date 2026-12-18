//! Constraint attribute and token scanning helpers.

use super::*;

pub(super) fn parse_constraint_attrs(
  arena: &AstArena<'_>,
  sql: &str,
  tc: &TableConstraint,
  action_tail: &str,
) -> PgResult<ConstraintAttrs> {
  let mut attrs = ConstraintAttrs::default();
  let tc_sql = tc.span.slice(sql);
  if matches!(tc.constraint, Constraint::Unique) {
    let prefix = slice_before_top_paren(tc_sql);
    let prefix_tok_li = scan_keyword_tokens(prefix);
    if has_token_seq(&prefix_tok_li, &["NULLS", "NOT", "DISTINCT"]) {
      attrs.nulls_not_distinct = true;
    }
  }
  let tc_tail = match &tc.constraint {
    Constraint::Check(expr_id) => {
      let expr_end = arena.expr(*expr_id).span().end() as usize;
      let tc_start = tc.span.start() as usize;
      let tc_end = tc.span.end() as usize;
      if expr_end >= tc_start && expr_end <= tc_end {
        let after_expr = &tc_sql[(expr_end - tc_start)..];
        slice_after_first_close_paren(after_expr)
      } else {
        slice_after_last_top_paren(tc_sql)
      }
    }
    Constraint::PrimaryKey | Constraint::Unique | Constraint::NotNull => {
      slice_after_last_top_paren(tc_sql)
    }
    Constraint::References { .. } => slice_after_fk_ref_clause(tc_sql),
    _ => "",
  };
  let mut token_li = scan_keyword_tokens(tc_tail);
  token_li.extend(scan_keyword_tokens(action_tail));
  let mut idx = 0;
  while idx < token_li.len() {
    let tok = token_li[idx].as_str();
    let next = token_li.get(idx + 1).map(String::as_str);
    match (tok, next) {
      ("NOT", Some("VALID")) => {
        attrs.not_valid = true;
        idx += 2;
      }
      ("NOT", Some("ENFORCED")) => {
        attrs.not_enforced = true;
        idx += 2;
      }
      ("ENFORCED", _) => {
        attrs.not_enforced = false;
        idx += 1;
      }
      ("NOT", Some("DEFERRABLE")) => {
        attrs.deferrable = false;
        idx += 2;
      }
      ("DEFERRABLE", _) => {
        attrs.deferrable = true;
        idx += 1;
      }
      ("INITIALLY", Some("DEFERRED")) => {
        attrs.initially_deferred = true;
        idx += 2;
      }
      ("INITIALLY", Some("IMMEDIATE")) => {
        attrs.initially_deferred = false;
        idx += 2;
      }
      ("NO", Some("INHERIT")) => {
        attrs.no_inherit = true;
        idx += 2;
      }
      _ => idx += 1,
    }
  }
  Ok(attrs)
}

pub(super) fn slice_before_top_paren(text: &str) -> &str {
  let mut in_single = false;
  let mut in_double = false;
  let bytes = text.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if in_single {
      if b == b'\'' {
        in_single = false;
      }
      i += 1;
      continue;
    }
    if in_double {
      if b == b'"' {
        in_double = false;
      }
      i += 1;
      continue;
    }
    if b == b'\'' {
      in_single = true;
    } else if b == b'"' {
      in_double = true;
    } else if b == b'(' {
      return &text[..i];
    }
    i += 1;
  }
  text
}

pub(super) fn slice_after_first_close_paren(text: &str) -> &str {
  let mut in_single = false;
  let mut in_double = false;
  let mut depth = 0_usize;
  let bytes = text.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if in_single {
      if b == b'\'' {
        in_single = false;
      }
      i += 1;
      continue;
    }
    if in_double {
      if b == b'"' {
        in_double = false;
      }
      i += 1;
      continue;
    }
    match b {
      b'\'' => in_single = true,
      b'"' => in_double = true,
      b'(' => depth += 1,
      b')' => {
        if depth == 0 {
          return text.get(i + 1..).unwrap_or_default();
        }
        depth -= 1;
      }
      _ => {}
    }
    i += 1;
  }
  ""
}

pub(super) fn slice_after_last_top_paren(text: &str) -> &str {
  let mut in_single = false;
  let mut in_double = false;
  let mut depth = 0_usize;
  let mut last_close = None;
  let bytes = text.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if in_single {
      if b == b'\'' {
        in_single = false;
      }
      i += 1;
      continue;
    }
    if in_double {
      if b == b'"' {
        in_double = false;
      }
      i += 1;
      continue;
    }
    match b {
      b'\'' => in_single = true,
      b'"' => in_double = true,
      b'(' => depth += 1,
      b')' if depth > 0 => {
        depth -= 1;
        if depth == 0 {
          last_close = Some(i + 1);
        }
      }
      _ => {}
    }
    i += 1;
  }
  last_close
    .and_then(|pos| text.get(pos..))
    .unwrap_or_default()
}

pub(super) fn slice_after_fk_ref_clause(text: &str) -> &str {
  let upper = text.to_ascii_uppercase();
  let bytes = upper.as_bytes();
  let mut in_single = false;
  let mut in_double = false;
  let mut depth = 0_usize;
  let mut i = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if in_single {
      if b == b'\'' {
        in_single = false;
      }
      i += 1;
      continue;
    }
    if in_double {
      if b == b'"' {
        in_double = false;
      }
      i += 1;
      continue;
    }
    if b == b'\'' {
      in_single = true;
    } else if b == b'"' {
      in_double = true;
    } else if b == b'(' {
      depth += 1;
    } else if b == b')' {
      depth = depth.saturating_sub(1);
    } else if depth == 0 && bytes.get(i..i + 10) == Some(b"REFERENCES") {
      return text.get(i + 10..).unwrap_or_default();
    }
    i += 1;
  }
  ""
}

pub(super) fn scan_keyword_tokens(text: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut cur = String::new();
  let mut in_single = false;
  let mut in_double = false;
  for ch in text.chars() {
    if in_single {
      if ch == '\'' {
        in_single = false;
      }
      continue;
    }
    if in_double {
      if ch == '"' {
        in_double = false;
      }
      continue;
    }
    if ch == '\'' {
      if !cur.is_empty() {
        out.push(take(&mut cur).to_ascii_uppercase());
      }
      in_single = true;
    } else if ch == '"' {
      if !cur.is_empty() {
        out.push(take(&mut cur).to_ascii_uppercase());
      }
      in_double = true;
    } else if ch.is_ascii_alphanumeric() || ch == '_' {
      cur.push(ch);
    } else if !cur.is_empty() {
      out.push(take(&mut cur).to_ascii_uppercase());
    }
  }
  if !cur.is_empty() {
    out.push(cur.to_ascii_uppercase());
  }
  out
}

pub(super) fn has_token_seq(haystack: &[String], needle: &[&str]) -> bool {
  if needle.is_empty() || haystack.len() < needle.len() {
    return false;
  }
  haystack.windows(needle.len()).any(|win| {
    win
      .iter()
      .zip(needle.iter())
      .all(|(left, right)| left == right)
  })
}
