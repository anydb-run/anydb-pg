//! DDL text and node helpers.

use anydb_pg_parser::{Expr, ExprAstId, Literal, Node, NodeId, NodeList, Parsed, Span, TypeName};

pub(super) fn literal_of(parsed: &Parsed<'_>, id: NodeId) -> Option<String> {
  let Node::Expr(expr) = parsed.arena.node(id) else {
    return None;
  };
  match expr {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => Some(value.to_string()),
    _ => None,
  }
}

/// Every single-quoted literal in `text`, in source order.
pub(super) fn quoted_li(text: &str) -> Vec<String> {
  let byte_li = text.as_bytes();
  let mut out = Vec::new();
  let mut idx = 0;
  while idx < byte_li.len() {
    if byte_li[idx] != b'\'' {
      idx += 1;
      continue;
    }
    idx += 1;
    let mut value = String::new();
    while idx < byte_li.len() {
      if byte_li[idx] == b'\'' {
        if byte_li.get(idx + 1) == Some(&b'\'') {
          value.push('\'');
          idx += 2;
          continue;
        }
        idx += 1;
        break;
      }
      let ch = text[idx..].chars().next().unwrap_or('\0');
      value.push(ch);
      idx += ch.len_utf8();
    }
    out.push(value);
  }
  out
}

pub(super) fn name_text<'p>(parsed: &'p Parsed<'_>, list: NodeList) -> Vec<&'p str> {
  parsed
    .arena
    .list_slice(list)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .collect()
}

pub(super) fn single_name<'p>(parsed: &'p Parsed<'_>, list: NodeList) -> Option<&'p str> {
  name_text(parsed, list).into_iter().next()
}

pub(super) fn type_text(parsed: &Parsed<'_>, ty: &TypeName) -> String {
  let mut text = name_text(parsed, ty.name).join(" ");
  for _ in 0..ty.array_dim {
    text.push_str("[]");
  }
  text
}

pub(super) fn expr_span(parsed: &Parsed<'_>, expr: ExprAstId) -> Span {
  parsed.arena.expr(expr).span()
}

pub(super) fn index_element_name<'p>(
  parsed: &'p Parsed<'_>,
  mut expr: anydb_pg_parser::ExprAstId,
) -> Option<&'p str> {
  while let Expr::Collate { expr: inner, .. } = parsed.arena.expr(expr) {
    expr = *inner;
  }
  let Expr::ColumnRef { field_li, .. } = parsed.arena.expr(expr) else {
    return None;
  };
  name_text(parsed, *field_li).into_iter().last()
}
