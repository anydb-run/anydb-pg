//! Embedded SQL token collection and output-column inference.

use anydb_base::OwnedDatum;
use anydb_pg_parser::{Lexer, Span, Tag, Token, TokenKind};

use super::{Parser, RELATION_POSITION, SELECT_BOUNDARY, token_word};
use crate::{
  ast::{ExprAst, ExprKind, IntoAst, SqlAst, SqlPiece, Target},
  error::{Error, Result},
  lex::Cursor,
};

impl<'a> Parser<'a> {
  // ------------------------------------------------------------------- SQL

  /// Collects tokens through the terminating semicolon (consumed) or up to a
  /// stop word (not consumed).
  pub(super) fn collect_sql_until(&mut self, stop_word_li: &[&str]) -> Result<SqlAst> {
    let mut token_li: Vec<Token<'a>> = Vec::new();
    let mut depth = 0i32;
    while !self.cursor.eof() {
      let at_stop = depth == 0 && stop_word_li.iter().any(|word| self.cursor.is_word(word));
      if at_stop {
        break;
      }
      if depth == 0 && self.cursor.tag() == Tag::Semicolon {
        break;
      }
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        _ => {}
      }
      token_li.push(self.cursor.cur().clone());
      self.cursor.bump()?;
    }
    self.build_sql(token_li)
  }

  pub(super) fn build_sql(&self, mut token_li: Vec<Token<'a>>) -> Result<SqlAst> {
    let into = self.extract_into(&mut token_li)?;
    let out_col_li = infer_out_col_li(&token_li, self.cursor.src());
    let mut piece_li = Vec::with_capacity(token_li.len());
    let mut idx = 0usize;
    while idx < token_li.len() {
      let token = &token_li[idx];
      let text = token.span.slice(self.cursor.src()).to_owned();
      match &token.kind {
        TokenKind::Param(index) => {
          piece_li.push(SqlPiece::Var {
            text: format!("${index}"),
            name: format!("${index}"),
            field: None,
          });
          idx += 1;
          continue;
        }
        TokenKind::NamedParam(name) => {
          piece_li.push(SqlPiece::Var {
            text: format!(":{name}"),
            name: name.to_string(),
            field: None,
          });
          idx += 1;
          continue;
        }
        _ => {}
      }
      let candidate = matches!(
        &token.kind,
        TokenKind::Ident { .. } | TokenKind::Keyword { .. }
      ) && !idx.checked_sub(1).is_some_and(|prev| {
        token_word(&token_li[prev]).is_some_and(|word| {
          RELATION_POSITION
            .iter()
            .any(|item| word.eq_ignore_ascii_case(item))
        })
      });
      if !candidate {
        piece_li.push(SqlPiece::Raw(text));
        idx += 1;
        continue;
      }
      let Some(word) = token_word(token) else {
        piece_li.push(SqlPiece::Raw(text));
        idx += 1;
        continue;
      };
      let next_is_call = token_li
        .get(idx + 1)
        .is_some_and(|next| next.tag() == Tag::LParen);
      if next_is_call {
        piece_li.push(SqlPiece::Raw(text));
        idx += 1;
        continue;
      }
      if token_li
        .get(idx + 1)
        .is_some_and(|next| next.tag() == Tag::Dot)
        && let Some(field_token) = token_li.get(idx + 2)
        && let Some(field) = token_word(field_token)
      {
        let field_text = field_token.span.slice(self.cursor.src());
        piece_li.push(SqlPiece::Var {
          text: format!("{text}.{field_text}"),
          name: word.to_owned(),
          field: Some(field.to_owned()),
        });
        idx += 3;
        continue;
      }
      piece_li.push(SqlPiece::Var {
        text,
        name: word.to_owned(),
        field: None,
      });
      idx += 1;
    }
    Ok(SqlAst {
      piece_li,
      into,
      out_col_li,
    })
  }

  /// Removes an `INTO target, ...` clause from a `SELECT` or `RETURNING`
  /// statement and returns its parsed targets.
  pub(super) fn extract_into(&self, token_li: &mut Vec<Token<'a>>) -> Result<Option<IntoAst>> {
    let Some(first) = token_li.first().and_then(token_word) else {
      return Ok(None);
    };
    let is_select = matches!(
      first.to_ascii_lowercase().as_str(),
      "select" | "with" | "values"
    );
    if !is_select {
      let returning = token_li.iter().position(|token| {
        token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("returning"))
      });
      let Some(returning) = returning else {
        return Ok(None);
      };
      if !token_li[returning..]
        .iter()
        .any(|token| token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("into")))
      {
        return Ok(None);
      }
    }
    let search_start = if is_select {
      0
    } else {
      token_li
        .iter()
        .position(|token| {
          token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("returning"))
        })
        .map_or(token_li.len(), |idx| idx + 1)
    };
    let mut depth = 0i32;
    let mut into_idx = None;
    for (idx, token) in token_li.iter().enumerate().skip(search_start) {
      match token.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        _ => {}
      }
      if depth == 0 && token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("into")) {
        into_idx = Some(idx);
        break;
      }
    }
    let Some(into_idx) = into_idx else {
      return Ok(None);
    };
    let mut start = into_idx + 1;
    let strict = token_li
      .get(start)
      .and_then(token_word)
      .is_some_and(|word| word.eq_ignore_ascii_case("strict"));
    if strict {
      start += 1;
    }
    let mut end = start;
    while end < token_li.len() {
      let Some(word) = token_word(&token_li[end]) else {
        end += 1;
        continue;
      };
      let boundary = if is_select {
        SELECT_BOUNDARY
          .iter()
          .any(|item| word.eq_ignore_ascii_case(item))
      } else {
        false
      };
      if boundary {
        break;
      }
      end += 1;
    }
    let target_li = self.parse_target_slice(&token_li[start..end])?;
    token_li.remove(into_idx);
    let remove_cnt = end.saturating_sub(into_idx + 1);
    for _ in 0..remove_cnt {
      if into_idx < token_li.len() {
        token_li.remove(into_idx);
      }
    }
    Ok(Some(IntoAst { target_li, strict }))
  }

  pub(super) fn parse_target_slice(&self, token_li: &[Token<'a>]) -> Result<Vec<Target>> {
    if token_li.is_empty() {
      return Err(Error::Unsupported("INTO without a target"));
    }
    let start = token_li[0].span.start() as usize;
    let end = token_li[token_li.len() - 1].span.end() as usize;
    let src = &self.cursor.src()[start..end];
    let mut cursor = Cursor::new(src)?;
    let mut target_li = Vec::new();
    loop {
      target_li.push(parse_target_at(&mut cursor)?);
      if !cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    if !cursor.eof() {
      return Err(cursor.syntax("unexpected token in INTO target list"));
    }
    Ok(target_li)
  }
}
fn parse_target_at(cursor: &mut Cursor<'_>) -> Result<Target> {
  let base = cursor.expect_ident()?;
  if cursor.eat_tag(Tag::Dot)? {
    let field = cursor.expect_ident()?;
    return Ok(Target::Field { base, field });
  }
  if cursor.eat_tag(Tag::LBracket)? {
    let start = cursor.span().start();
    let mut depth = 0i32;
    while !cursor.eof() {
      match cursor.tag() {
        Tag::LBracket => depth += 1,
        Tag::RBracket => {
          if depth == 0 {
            break;
          }
          depth -= 1;
        }
        _ => {}
      }
      cursor.bump()?;
    }
    let end = cursor.span().start();
    let src = cursor.src();
    // The subscript grammar is a single scalar expression.
    let text = src[start as usize..end as usize].trim();
    let index = if text.is_empty() {
      ExprAst {
        kind: ExprKind::Const(OwnedDatum::Null),
        span: Span::default(),
      }
    } else {
      parse_expr_text(src, start, end)?
    };
    cursor.expect_tag(Tag::RBracket)?;
    return Ok(Target::Index { base, index });
  }
  Ok(Target::Var(base))
}

/// Parses an expression from a byte range of `src`.
fn parse_expr_text(src: &str, start: u32, end: u32) -> Result<ExprAst> {
  let text = &src[start as usize..end as usize];
  let mut parser = Parser::new(text)?;
  parser.parse_expr()
}

/// Infers output column names from a constant dynamic-SQL string.
///
/// Lowering uses this to give a record populated by `EXECUTE '...' INTO rec`
/// the columns of that specific statement instead of the function-wide union.
pub(crate) fn infer_dynamic_out_col_li(src: &str) -> Result<Vec<String>> {
  let mut token_li = Vec::new();
  let mut lexer = Lexer::new(src);
  loop {
    let token = lexer.next_token()?;
    if token.tag() == Tag::Eof {
      break;
    }
    token_li.push(token);
  }
  Ok(infer_out_col_li(&token_li, src))
}

/// Infers the output column names of a static `SELECT` or `RETURNING`.
fn infer_out_col_li(token_li: &[Token<'_>], src: &str) -> Vec<String> {
  let Some(first) = token_li.first().and_then(token_word) else {
    return Vec::new();
  };
  let head = first.to_ascii_lowercase();
  let start = if head == "select" {
    1
  } else if head == "values" || head == "with" {
    return Vec::new();
  } else {
    let Some(idx) = token_li.iter().position(|token| {
      token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("returning"))
    }) else {
      return Vec::new();
    };
    idx + 1
  };
  let mut group_li: Vec<Vec<&Token<'_>>> = vec![Vec::new()];
  let mut depth = 0i32;
  for token in token_li.iter().skip(start) {
    match token.tag() {
      Tag::LParen => depth += 1,
      Tag::RParen => {
        if depth == 0 {
          break;
        }
        depth -= 1;
      }
      _ => {}
    }
    if depth == 0 {
      if let Some(word) = token_word(token)
        && is_select_clause(word)
      {
        break;
      }
      if token.tag() == Tag::Comma {
        group_li.push(Vec::new());
        continue;
      }
    }
    if let Some(group) = group_li.last_mut() {
      group.push(token);
    }
  }
  group_li
    .iter()
    .enumerate()
    .map(|(idx, group)| column_name(group, src, idx))
    .collect()
}

fn is_select_clause(word: &str) -> bool {
  matches!(
    word.to_ascii_lowercase().as_str(),
    "from"
      | "where"
      | "group"
      | "having"
      | "order"
      | "limit"
      | "offset"
      | "union"
      | "intersect"
      | "except"
      | "window"
      | "fetch"
      | "for"
      | "returning"
      | "into"
  )
}

fn column_name(group: &[&Token<'_>], src: &str, idx: usize) -> String {
  let _ = src;
  let mut depth = 0i32;
  let mut alias = None;
  for (pos, token) in group.iter().enumerate() {
    match token.tag() {
      Tag::LParen => depth += 1,
      Tag::RParen => depth -= 1,
      _ => {}
    }
    if depth == 0
      && token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("as"))
      && let Some(next) = group.get(pos + 1)
      && let Some(word) = token_word(next)
    {
      alias = Some(word.to_owned());
    }
  }
  if let Some(alias) = alias {
    return alias;
  }
  if group.len() == 1
    && let Some(word) = group.first().and_then(|token| token_word(token))
  {
    return word.to_owned();
  }
  if group.len() >= 2
    && group[group.len() - 2].tag() == Tag::Dot
    && let Some(word) = group.last().and_then(|token| token_word(token))
  {
    return word.to_owned();
  }
  format!("column{}", idx + 1)
}
