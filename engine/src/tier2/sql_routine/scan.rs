//! Tokenizer and parser scan helpers of SQL routine definitions.

use super::*;

pub(super) fn is_expr_intro_kw(word: &str) -> bool {
  word.eq_ignore_ascii_case("select")
    || word.eq_ignore_ascii_case("distinct")
    || word.eq_ignore_ascii_case("all")
    || word.eq_ignore_ascii_case("from")
    || word.eq_ignore_ascii_case("where")
    || word.eq_ignore_ascii_case("and")
    || word.eq_ignore_ascii_case("or")
    || word.eq_ignore_ascii_case("not")
    || word.eq_ignore_ascii_case("on")
    || word.eq_ignore_ascii_case("using")
    || word.eq_ignore_ascii_case("by")
    || word.eq_ignore_ascii_case("having")
    || word.eq_ignore_ascii_case("then")
    || word.eq_ignore_ascii_case("else")
    || word.eq_ignore_ascii_case("when")
    || word.eq_ignore_ascii_case("case")
    || word.eq_ignore_ascii_case("return")
    || word.eq_ignore_ascii_case("returning")
    || word.eq_ignore_ascii_case("set")
    || word.eq_ignore_ascii_case("values")
    || word.eq_ignore_ascii_case("in")
    || word.eq_ignore_ascii_case("between")
    || word.eq_ignore_ascii_case("like")
    || word.eq_ignore_ascii_case("ilike")
    || word.eq_ignore_ascii_case("similar")
    || word.eq_ignore_ascii_case("to")
    || word.eq_ignore_ascii_case("escape")
    || word.eq_ignore_ascii_case("is")
    || word.eq_ignore_ascii_case("of")
    || word.eq_ignore_ascii_case("zone")
    || word.eq_ignore_ascii_case("placing")
    || word.eq_ignore_ascii_case("for")
    || word.eq_ignore_ascii_case("over")
    || word.eq_ignore_ascii_case("as")
    || word.eq_ignore_ascii_case("nulls")
    || word.eq_ignore_ascii_case("any")
    || word.eq_ignore_ascii_case("some")
    || word.eq_ignore_ascii_case("exists")
    || word.eq_ignore_ascii_case("within")
    || word.eq_ignore_ascii_case("into")
    || word.eq_ignore_ascii_case("limit")
    || word.eq_ignore_ascii_case("offset")
    || word.eq_ignore_ascii_case("fetch")
    || word.eq_ignore_ascii_case("filter")
    || word.eq_ignore_ascii_case("union")
    || word.eq_ignore_ascii_case("intersect")
    || word.eq_ignore_ascii_case("except")
    || word.eq_ignore_ascii_case("join")
    || word.eq_ignore_ascii_case("outer")
    || word.eq_ignore_ascii_case("inner")
    || word.eq_ignore_ascii_case("left")
    || word.eq_ignore_ascii_case("right")
    || word.eq_ignore_ascii_case("full")
    || word.eq_ignore_ascii_case("cross")
    || word.eq_ignore_ascii_case("natural")
    || word.eq_ignore_ascii_case("default")
}

pub(super) fn is_alias_terminator(bytes: &[u8], mut idx: usize) -> bool {
  while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
    idx += 1;
  }
  let Some(&b) = bytes.get(idx) else {
    return true;
  };
  if matches!(b, b',' | b';' | b')') {
    return true;
  }
  if !is_ident_start(b) {
    return false;
  }
  let start = idx;
  idx += 1;
  while idx < bytes.len() && is_ident_part(bytes[idx]) {
    idx += 1;
  }
  let Ok(word) = from_utf8(&bytes[start..idx]) else {
    return false;
  };
  word.eq_ignore_ascii_case("from")
    || word.eq_ignore_ascii_case("where")
    || word.eq_ignore_ascii_case("group")
    || word.eq_ignore_ascii_case("having")
    || word.eq_ignore_ascii_case("order")
    || word.eq_ignore_ascii_case("limit")
    || word.eq_ignore_ascii_case("offset")
    || word.eq_ignore_ascii_case("union")
    || word.eq_ignore_ascii_case("intersect")
    || word.eq_ignore_ascii_case("except")
    || word.eq_ignore_ascii_case("window")
    || word.eq_ignore_ascii_case("fetch")
    || word.eq_ignore_ascii_case("for")
    || word.eq_ignore_ascii_case("into")
    || word.eq_ignore_ascii_case("as")
}

pub(super) fn next_non_ws_byte(bytes: &[u8], mut idx: usize) -> Option<u8> {
  while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
    idx += 1;
  }
  bytes.get(idx).copied()
}

pub(super) fn is_ident_start(byte: u8) -> bool {
  byte.is_ascii_alphabetic() || byte == b'_'
}

pub(super) fn is_ident_part(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

pub(super) fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
  let mut idx = start + 1;
  while idx < bytes.len() {
    if bytes[idx] == quote {
      if bytes.get(idx + 1) == Some(&quote) {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  bytes.len()
}

pub(super) fn escape_single_quoted_end(text: &str, mut idx: usize) -> usize {
  let bytes = text.as_bytes();
  while idx < bytes.len() {
    if bytes[idx] == b'\\' {
      idx += 1;
      if idx < bytes.len() {
        let ch = text[idx..].chars().next().unwrap_or('\0');
        idx += ch.len_utf8();
      }
      continue;
    }
    if bytes[idx] == b'\'' {
      if bytes.get(idx + 1) == Some(&b'\'') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  bytes.len()
}

pub(super) fn node_list_schema_name(
  arena: &AstArena<'_>,
  node_li: anydb_pg_parser::NodeList,
) -> Option<(Option<String>, String)> {
  let mut part_out = Vec::new();
  for &id in arena.list_slice(node_li) {
    match arena.node(id) {
      Node::Ident(ident) => part_out.push(ident.name.as_str().to_ascii_lowercase()),
      Node::Name { part_li, .. } => {
        for &part in arena.list_slice(*part_li) {
          if let Node::Ident(ident) = arena.node(part) {
            part_out.push(ident.name.as_str().to_ascii_lowercase());
          }
        }
      }
      _ => {}
    }
  }
  let name = part_out.pop()?;
  let schema = part_out.pop();
  Some((schema, name))
}

pub(super) fn node_list_name(
  arena: &AstArena<'_>,
  node_li: anydb_pg_parser::NodeList,
) -> Option<String> {
  let mut name = None;
  for &id in arena.list_slice(node_li) {
    match arena.node(id) {
      Node::Ident(ident) => name = Some(ident.name.as_str().to_owned()),
      Node::Name { part_li, .. } => {
        for &part in arena.list_slice(*part_li) {
          if let Node::Ident(ident) = arena.node(part) {
            name = Some(ident.name.as_str().to_owned());
          }
        }
      }
      Node::Expr(Expr::Literal {
        lit: Literal::String { value, .. },
        ..
      }) => name = Some(value.as_str().to_owned()),
      _ => {}
    }
  }
  name
}

pub(super) fn type_and_elem_of_node(
  arena: &AstArena<'_>,
  id: anydb_pg_parser::NodeId,
  src: &str,
) -> (SqlType, Option<SqlType>) {
  let Node::Type(type_name) = arena.node(id) else {
    return (SqlType::Text, None);
  };
  // Routine signatures may name catalog types (enums, domains) that the static
  // map does not carry; those are stored as text, like their table columns.
  let base = type_name.builtin.unwrap_or_else(|| {
    resolve_exact_type_and_elem(type_name.span.slice(src)).map_or(SqlType::Text, |(ty, _)| ty)
  });
  if type_name.array_dim > 0 {
    return (SqlType::AnyArray, Some(base));
  }
  (base, None)
}

pub(super) fn starts_with_statement_keyword(text: &str) -> bool {
  let head = text
    .trim_start()
    .split(|ch: char| !ch.is_ascii_alphabetic())
    .next()
    .unwrap_or_default();
  [
    "select", "with", "values", "insert", "update", "delete", "merge",
  ]
  .iter()
  .any(|keyword| head.eq_ignore_ascii_case(keyword))
}
