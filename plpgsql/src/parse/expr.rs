//! PL/pgSQL expression grammar.

use anydb_base::OwnedDatum;
use anydb_pg_parser::{Span, Tag, Token, TokenKind};

use super::{MAX_RECURSION_DEPTH, Parser, parse_number};
use crate::{
  ast::{ExprAst, ExprKind, SqlAst},
  error::{Error, Result},
  value::{BinOp, UnOp},
};

impl<'a> Parser<'a> {
  // ------------------------------------------------------------ expressions

  pub(super) fn parse_expr(&mut self) -> Result<ExprAst> {
    self.guard(|parser| parser.parse_or())
  }

  pub(super) fn parse_or(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_and()?;
    while self.cursor.eat_word("or")? {
      let rhs = self.parse_and()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(BinOp::Or, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  pub(super) fn parse_and(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_not()?;
    while self.cursor.eat_word("and")? {
      let rhs = self.parse_not()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(BinOp::And, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  pub(super) fn parse_not(&mut self) -> Result<ExprAst> {
    if self.cursor.is_word("not") {
      let start = self.cursor.span();
      self.cursor.bump()?;
      let expr = self.guard(|parser| parser.parse_not())?;
      let span = start.join(expr.span);
      return Ok(ExprAst {
        kind: ExprKind::Unary(UnOp::Not, Box::new(expr)),
        span,
      });
    }
    self.parse_comparison()
  }

  pub(super) fn parse_comparison(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_additive()?;
    loop {
      if self.cursor.eat_word("is")? {
        let negated = self.cursor.eat_word("not")?;
        if self.cursor.eat_word("null")? {
          lhs = ExprAst {
            kind: ExprKind::IsNull(Box::new(lhs), negated),
            span: self.cursor.span(),
          };
        } else if self.cursor.eat_word("true")? {
          lhs = ExprAst {
            kind: ExprKind::IsTruth(Box::new(lhs), true, negated),
            span: self.cursor.span(),
          };
        } else if self.cursor.eat_word("false")? {
          lhs = ExprAst {
            kind: ExprKind::IsTruth(Box::new(lhs), false, negated),
            span: self.cursor.span(),
          };
        } else {
          return Err(self.cursor.syntax("expected NULL, TRUE or FALSE after IS"));
        }
        continue;
      }
      let negated_op = self.cursor.is_word("not")
        && self
          .cursor
          .peek_is_word_any(&["in", "between", "like", "ilike"]);
      if negated_op {
        self.cursor.bump()?;
      }
      if self.cursor.eat_word("in")? {
        self.cursor.expect_tag(Tag::LParen)?;
        let mut list = Vec::new();
        if self.cursor.tag() != Tag::RParen {
          loop {
            list.push(self.parse_expr()?);
            if !self.cursor.eat_tag(Tag::Comma)? {
              break;
            }
          }
        }
        self.cursor.expect_tag(Tag::RParen)?;
        lhs = ExprAst {
          kind: ExprKind::InList(Box::new(lhs), list, negated_op),
          span: self.cursor.span(),
        };
        continue;
      }
      if self.cursor.eat_word("between")? {
        let lo = self.parse_additive()?;
        self.cursor.expect_word("and")?;
        let hi = self.parse_additive()?;
        lhs = ExprAst {
          kind: ExprKind::Between(Box::new(lhs), Box::new(lo), Box::new(hi), negated_op),
          span: self.cursor.span(),
        };
        continue;
      }
      let case_insensitive = if self.cursor.eat_word("like")? {
        false
      } else if self.cursor.eat_word("ilike")? {
        true
      } else {
        if negated_op {
          return Err(self.cursor.syntax("expected IN, BETWEEN or LIKE after NOT"));
        }
        let Some(op) = self.comparison_op() else {
          break;
        };
        self.cursor.bump()?;
        let rhs = self.parse_additive()?;
        let span = lhs.span.join(rhs.span);
        lhs = ExprAst {
          kind: ExprKind::Binary(op, Box::new(lhs), Box::new(rhs)),
          span,
        };
        continue;
      };
      let pattern = self.parse_additive()?;
      lhs = ExprAst {
        kind: ExprKind::Like {
          expr: Box::new(lhs),
          pattern: Box::new(pattern),
          negated: negated_op,
          case_insensitive,
        },
        span: self.cursor.span(),
      };
    }
    Ok(lhs)
  }

  pub(super) fn comparison_op(&self) -> Option<BinOp> {
    Some(match self.cursor.tag() {
      Tag::Eq => BinOp::Eq,
      Tag::NotEquals => BinOp::Ne,
      Tag::Lt => BinOp::Lt,
      Tag::LessEquals => BinOp::Le,
      Tag::Gt => BinOp::Gt,
      Tag::GreaterEquals => BinOp::Ge,
      _ => return None,
    })
  }

  pub(super) fn parse_additive(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_multiplicative()?;
    loop {
      let op = match self.cursor.tag() {
        Tag::Plus => BinOp::Add,
        Tag::Minus => BinOp::Sub,
        Tag::Operator if self.cursor.operator() == Some("||") => BinOp::Concat,
        _ => break,
      };
      self.cursor.bump()?;
      let rhs = self.parse_multiplicative()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(op, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  pub(super) fn parse_multiplicative(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_unary()?;
    loop {
      let op = match self.cursor.tag() {
        Tag::Star => BinOp::Mul,
        Tag::Slash => BinOp::Div,
        Tag::Percent => BinOp::Rem,
        _ => break,
      };
      self.cursor.bump()?;
      let rhs = self.parse_unary()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(op, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  pub(super) fn parse_unary(&mut self) -> Result<ExprAst> {
    let op = match self.cursor.tag() {
      Tag::Plus => Some(UnOp::Plus),
      Tag::Minus => Some(UnOp::Neg),
      _ => None,
    };
    if let Some(op) = op {
      let start = self.cursor.span();
      self.cursor.bump()?;
      let expr = self.guard(|parser| parser.parse_unary())?;
      let span = start.join(expr.span);
      return Ok(ExprAst {
        kind: ExprKind::Unary(op, Box::new(expr)),
        span,
      });
    }
    self.parse_power()
  }

  pub(super) fn parse_power(&mut self) -> Result<ExprAst> {
    let first = self.parse_postfix()?;
    if !self.cursor.eat_tag(Tag::Caret)? {
      return Ok(first);
    }
    let saved_depth = self.depth;
    let outcome = self.parse_power_tail(first);
    self.depth = saved_depth;
    outcome
  }

  fn parse_power_tail(&mut self, first: ExprAst) -> Result<ExprAst> {
    type PowerTailItem = (Vec<(Span, UnOp)>, ExprAst);
    let mut tail: Vec<PowerTailItem> = Vec::new();
    loop {
      self.depth = self.depth.saturating_add(1);
      if self.depth > MAX_RECURSION_DEPTH {
        return Err(Error::DepthLimit);
      }
      let mut unary = Vec::new();
      while let Some(op) = match self.cursor.tag() {
        Tag::Plus => Some(UnOp::Plus),
        Tag::Minus => Some(UnOp::Neg),
        _ => None,
      } {
        self.depth = self.depth.saturating_add(1);
        if self.depth > MAX_RECURSION_DEPTH {
          return Err(Error::DepthLimit);
        }
        unary.push((self.cursor.span(), op));
        self.cursor.bump()?;
      }
      let rhs = self.parse_postfix()?;
      tail.push((unary, rhs));
      if !self.cursor.eat_tag(Tag::Caret)? {
        break;
      }
    }
    let Some((last_unary, mut acc)) = tail.pop() else {
      return Ok(first);
    };
    for (u_span, u_op) in last_unary.into_iter().rev() {
      let span = u_span.join(acc.span);
      acc = ExprAst {
        kind: ExprKind::Unary(u_op, Box::new(acc)),
        span,
      };
    }
    while let Some((unary, lhs)) = tail.pop() {
      let pow_span = lhs.span.join(acc.span);
      acc = ExprAst {
        kind: ExprKind::Binary(BinOp::Pow, Box::new(lhs), Box::new(acc)),
        span: pow_span,
      };
      for (u_span, u_op) in unary.into_iter().rev() {
        let span = u_span.join(acc.span);
        acc = ExprAst {
          kind: ExprKind::Unary(u_op, Box::new(acc)),
          span,
        };
      }
    }
    let span = first.span.join(acc.span);
    Ok(ExprAst {
      kind: ExprKind::Binary(BinOp::Pow, Box::new(first), Box::new(acc)),
      span,
    })
  }

  pub(super) fn parse_postfix(&mut self) -> Result<ExprAst> {
    let mut expr = self.parse_primary()?;
    loop {
      if self.cursor.eat_tag(Tag::LBracket)? {
        let index = self.parse_expr()?;
        self.cursor.expect_tag(Tag::RBracket)?;
        expr = ExprAst {
          kind: ExprKind::Index(Box::new(expr), Box::new(index)),
          span: self.cursor.span(),
        };
        continue;
      }
      if self.cursor.eat_tag(Tag::Dot)? {
        let field = self.cursor.expect_ident()?;
        expr = ExprAst {
          kind: ExprKind::Field(Box::new(expr), field),
          span: self.cursor.span(),
        };
        continue;
      }
      if self.cursor.eat_tag(Tag::Typecast)? {
        let type_name = self.collect_cast_type()?;
        if type_name.is_empty() {
          return Err(self.cursor.syntax("expected a type after ::"));
        }
        expr = ExprAst {
          kind: ExprKind::Cast(Box::new(expr), type_name),
          span: self.cursor.span(),
        };
        continue;
      }
      break;
    }
    Ok(expr)
  }

  /// Collects exactly the PostgreSQL type syntax after `::`.
  ///
  /// Only a schema-qualified base name, the recognised multi-word types,
  /// one typmod and array suffixes are consumed; any other keyword or
  /// identifier marks the end of the type and the start of the next
  /// expression or statement token.
  pub(super) fn collect_cast_type(&mut self) -> Result<String> {
    let start = self.cursor.span().start();
    if !matches!(self.cursor.tag(), Tag::Ident | Tag::Keyword) {
      return Ok(String::new());
    }
    let mut end = self.cursor.span().end();
    let mut base = self.cursor.word().unwrap_or_default().to_ascii_lowercase();
    self.cursor.bump()?;
    // `schema.type` or `catalog.schema.type`.
    while self.cursor.tag() == Tag::Dot
      && matches!(self.cursor.peek_tag(), Tag::Ident | Tag::Keyword)
    {
      self.cursor.bump()?;
      end = self.cursor.span().end();
      base = self.cursor.word().unwrap_or_default().to_ascii_lowercase();
      self.cursor.bump()?;
    }
    match base.as_str() {
      "double" if self.cursor.is_word("precision") => {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
      "character" | "char" | "nchar" | "bit" if self.cursor.is_word("varying") => {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
      "national" => {
        if self.cursor.is_word("character") || self.cursor.is_word("char") {
          end = self.cursor.span().end();
          self.cursor.bump()?;
          if self.cursor.is_word("varying") {
            end = self.cursor.span().end();
            self.cursor.bump()?;
          }
        }
      }
      "time" | "timestamp" => {
        end = self.consume_typmod(end)?;
        if self.cursor.is_word("with") || self.cursor.is_word("without") {
          end = self.cursor.span().end();
          self.cursor.bump()?;
          if self.cursor.is_word("time") {
            end = self.cursor.span().end();
            self.cursor.bump()?;
          }
          if self.cursor.is_word("zone") {
            end = self.cursor.span().end();
            self.cursor.bump()?;
          }
        }
      }
      "interval" => {
        while matches!(
          self.cursor.word(),
          Some("year" | "month" | "day" | "hour" | "minute" | "second" | "to")
        ) {
          end = self.cursor.span().end();
          self.cursor.bump()?;
        }
      }
      _ => {}
    }
    // A typmod `(p)` or `(p, s)` may follow any base type.
    end = self.consume_typmod(end)?;
    // One or more array suffixes: `[]` or `[n]`.
    while self.cursor.tag() == Tag::LBracket {
      end = self.cursor.span().end();
      self.cursor.bump()?;
      while !matches!(self.cursor.tag(), Tag::RBracket | Tag::Eof | Tag::Semicolon) {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
      if self.cursor.tag() == Tag::RBracket {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
    }
    Ok(self.cursor.src()[start as usize..end as usize].to_owned())
  }

  /// Consumes one balanced parenthesised typmod, returning the new end offset.
  pub(super) fn consume_typmod(&mut self, mut end: u32) -> Result<u32> {
    if self.cursor.tag() != Tag::LParen {
      return Ok(end);
    }
    let mut depth = 0i32;
    loop {
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        Tag::Eof | Tag::Semicolon => return Ok(end),
        _ => {}
      }
      end = self.cursor.span().end();
      self.cursor.bump()?;
      if depth == 0 {
        break;
      }
    }
    Ok(end)
  }

  pub(super) fn parse_primary(&mut self) -> Result<ExprAst> {
    let span = self.cursor.span();
    if !self.cursor.is_quoted()
      && self.cursor.is_word("exists")
      && self.cursor.peek_tag() == Tag::LParen
    {
      self.cursor.bump()?;
      self.cursor.expect_tag(Tag::LParen)?;
      if !self.subquery_ahead() {
        return Err(self.cursor.syntax("expected a subquery after EXISTS"));
      }
      let query = self.collect_subquery()?;
      let end = self.cursor.span();
      self.cursor.expect_tag(Tag::RParen)?;
      return Ok(ExprAst {
        kind: ExprKind::Exists(query),
        span: span.join(end),
      });
    }
    match self.cursor.cur().kind.clone() {
      TokenKind::Number { text, kind } => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Const(parse_number(text, kind)?),
          span,
        })
      }
      TokenKind::String { value, .. } => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Const(OwnedDatum::Text(value.to_string().into())),
          span,
        })
      }
      TokenKind::Param(index) => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Arg(index),
          span,
        })
      }
      TokenKind::NamedParam(name) => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Var(name.to_string()),
          span,
        })
      }
      TokenKind::LParen => {
        self.cursor.bump()?;
        if self.subquery_ahead() {
          let query = self.collect_subquery()?;
          let end = self.cursor.span();
          self.cursor.expect_tag(Tag::RParen)?;
          return Ok(ExprAst {
            kind: ExprKind::Query(query),
            span: span.join(end),
          });
        }
        let expr = self.parse_expr()?;
        self.cursor.expect_tag(Tag::RParen)?;
        Ok(expr)
      }
      TokenKind::LBracket => {
        // A bracket at operand position is an array constructor, so nested
        // `ARRAY[[1, 2], [3, 4]]` parses like PostgreSQL.
        self.cursor.bump()?;
        let mut item_li = Vec::new();
        if self.cursor.tag() != Tag::RBracket {
          loop {
            item_li.push(self.parse_expr()?);
            if !self.cursor.eat_tag(Tag::Comma)? {
              break;
            }
          }
        }
        let end = self.cursor.span();
        self.cursor.expect_tag(Tag::RBracket)?;
        Ok(ExprAst {
          kind: ExprKind::Array(item_li),
          span: span.join(end),
        })
      }
      _ => {
        let Some(word) = self.cursor.word().map(str::to_owned) else {
          return Err(self.cursor.syntax("expected an expression"));
        };
        if !self.cursor.is_quoted() {
          if word.eq_ignore_ascii_case("null") {
            self.cursor.bump()?;
            return Ok(ExprAst {
              kind: ExprKind::Const(OwnedDatum::Null),
              span,
            });
          }
          if word.eq_ignore_ascii_case("true") || word.eq_ignore_ascii_case("false") {
            self.cursor.bump()?;
            return Ok(ExprAst {
              kind: ExprKind::Const(OwnedDatum::Bool(word.eq_ignore_ascii_case("true"))),
              span,
            });
          }
          if word.eq_ignore_ascii_case("case") {
            return self.parse_case_expr();
          }
          if word.eq_ignore_ascii_case("array") && self.cursor.peek_tag() == Tag::LBracket {
            self.cursor.bump()?;
            self.cursor.expect_tag(Tag::LBracket)?;
            let mut item_li = Vec::new();
            if self.cursor.tag() != Tag::RBracket {
              loop {
                item_li.push(self.parse_expr()?);
                if !self.cursor.eat_tag(Tag::Comma)? {
                  break;
                }
              }
            }
            let end = self.cursor.span();
            self.cursor.expect_tag(Tag::RBracket)?;
            return Ok(ExprAst {
              kind: ExprKind::Array(item_li),
              span: span.join(end),
            });
          }
        }
        self.cursor.bump()?;
        if self.cursor.eat_tag(Tag::LParen)? {
          let mut arg_li = Vec::new();
          if self.cursor.tag() != Tag::RParen {
            loop {
              arg_li.push(self.parse_expr()?);
              if !self.cursor.eat_tag(Tag::Comma)? {
                break;
              }
            }
          }
          self.cursor.expect_tag(Tag::RParen)?;
          return Ok(ExprAst {
            kind: ExprKind::Call(word, arg_li),
            span: span.join(self.cursor.span()),
          });
        }
        Ok(ExprAst {
          kind: ExprKind::Var(word),
          span,
        })
      }
    }
  }

  /// Whether the current token opens a parenthesized scalar subquery.
  pub(super) fn subquery_ahead(&self) -> bool {
    !self.cursor.is_quoted()
      && self.cursor.word().is_some_and(|word| {
        ["select", "with", "values"]
          .iter()
          .any(|start| word.eq_ignore_ascii_case(start))
      })
  }

  /// Collects the tokens of one scalar subquery up to its closing `)`.
  pub(super) fn collect_subquery(&mut self) -> Result<SqlAst> {
    let mut token_li: Vec<Token<'a>> = Vec::new();
    let mut depth = 0i32;
    while !self.cursor.eof() {
      match self.cursor.tag() {
        Tag::RParen if depth == 0 => break,
        Tag::RParen => depth -= 1,
        Tag::LParen => depth += 1,
        _ => {}
      }
      token_li.push(self.cursor.cur().clone());
      self.cursor.bump()?;
    }
    self.build_sql(token_li)
  }

  pub(super) fn parse_case_expr(&mut self) -> Result<ExprAst> {
    let start = self.cursor.span();
    self.cursor.expect_word("case")?;
    let operand = if self.cursor.is_word("when") {
      None
    } else {
      Some(Box::new(self.parse_expr()?))
    };
    let mut when_li = Vec::new();
    while self.cursor.eat_word("when")? {
      let cond = self.parse_expr()?;
      self.cursor.expect_word("then")?;
      let result = self.parse_expr()?;
      when_li.push((cond, result));
    }
    let else_expr = if self.cursor.eat_word("else")? {
      Some(Box::new(self.parse_expr()?))
    } else {
      None
    };
    self.cursor.expect_word("end")?;
    Ok(ExprAst {
      kind: ExprKind::Case {
        operand,
        when_li,
        else_expr,
      },
      span: start.join(self.cursor.span()),
    })
  }
}
