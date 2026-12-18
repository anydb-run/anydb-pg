//! PostgreSQL 19 SELECT and set-operation parsing.

use anydb_base::{LockStrength, LockWait};
use smallvec::SmallVec;

use super::Parser;
use crate::{
  Cte, Distinct, Expr, ExprAstId, FromItem, FromKind, Ident, Limit, Node, NodeId, NodeList,
  SelectCore, SelectStmt, SelectTarget, SetExpr, SetOp, Stmt, StmtId, WithClause,
  error::{Error, Result},
  keyword::word,
  token::Tag,
};

mod clause;
mod from;

impl<'a> Parser<'a> {
  /// Parses a statement and stores it in the arena.
  pub(crate) fn parse_select_stmt_id(&mut self) -> Result<StmtId> {
    self.guard(|parser| parser.parse_select_stmt())
  }

  /// Parses `WITH ...`, a set expression and the trailing query clauses.
  fn parse_select_stmt(&mut self) -> Result<StmtId> {
    let start = self.cur.span.start();
    if !self.is_kw(word::WITH) {
      return self.parse_select_after_with(None, start);
    }
    self.parse_select_with_cte(start)
  }

  /// Parses a `SELECT` statement that starts with a `WITH` clause.
  #[inline(never)]
  fn parse_select_with_cte(&mut self, start: u32) -> Result<StmtId> {
    let with_start = self.cur.span.start();
    self.bump()?;
    let with = Some(self.parse_with(with_start)?);
    self.parse_select_after_with(with, start)
  }

  /// Parses the query body once a `WITH` clause has been consumed.
  pub(crate) fn parse_select_after_with(
    &mut self,
    with: Option<WithClause>,
    start: u32,
  ) -> Result<StmtId> {
    let body = self.parse_set_expr(0)?;
    self.finish_select_stmt(with, body, start)
  }

  /// Parses trailing query clauses and stores the completed `SelectStmt`.
  #[inline(never)]
  fn finish_select_stmt(
    &mut self,
    with: Option<WithClause>,
    body: NodeId,
    start: u32,
  ) -> Result<StmtId> {
    let mut order_li = NodeList::EMPTY;
    if self.eat_kw(word::ORDER)? {
      self.expect_kw(word::BY)?;
      order_li = self.parse_order_by()?;
    }
    let mut limit = None;
    let mut offset = None;
    let mut fetch = None;
    let mut locking_li: SmallVec<[NodeId; 2]> = SmallVec::new();
    loop {
      if self.is_kw(word::LIMIT) {
        let start = self.cur.span.start();
        if limit.is_some() || fetch.is_some() {
          return Err(Error::semantic(
            self.src,
            start as usize,
            "multiple LIMIT clauses not allowed",
          ));
        }
        self.bump()?;
        limit = Some(if self.eat_kw(word::ALL)? {
          Limit::All
        } else {
          Limit::Expr(self.parse_expr()?)
        });
      } else if self.is_kw(word::OFFSET) {
        let start = self.cur.span.start();
        if offset.is_some() {
          return Err(Error::semantic(
            self.src,
            start as usize,
            "multiple OFFSET clauses not allowed",
          ));
        }
        self.bump()?;
        offset = Some(self.parse_expr()?);
        let _ = self.eat_kw(word::ROW)?;
        let _ = self.eat_kw(word::ROWS)?;
      } else if self.is_kw(word::FETCH) {
        let start = self.cur.span.start();
        if limit.is_some() || fetch.is_some() {
          return Err(Error::semantic(
            self.src,
            start as usize,
            "multiple LIMIT clauses not allowed",
          ));
        }
        fetch = Some(self.parse_fetch()?);
      } else if self.is_kw(word::FOR) {
        locking_li.push(self.parse_locking()?);
      } else {
        break;
      }
    }
    if let Some(fetch_clause) = fetch
      && fetch_clause.with_ties
    {
      if order_li.is_empty() {
        return Err(Error::semantic(
          self.src,
          fetch_clause.span.start() as usize,
          "WITH TIES cannot be specified without ORDER BY clause",
        ));
      }
      if let Some(&lock_id) = locking_li.first()
        && let Node::Locking(lock) = self.arena.node(lock_id)
      {
        let option = if lock.wait == LockWait::SkipLocked {
          "SKIP LOCKED"
        } else {
          match lock.strength {
            LockStrength::Update => "FOR UPDATE",
            LockStrength::NoKeyUpdate => "FOR NO KEY UPDATE",
            LockStrength::Share => "FOR SHARE",
            LockStrength::KeyShare => "FOR KEY SHARE",
          }
        };
        return Err(Error::semantic(
          self.src,
          fetch_clause.span.start() as usize,
          format!("{option} and WITH TIES options cannot be used together"),
        ));
      }
    }
    let stmt = SelectStmt {
      with,
      body,
      order_li,
      limit,
      offset,
      fetch,
      locking_li: self.arena.push_list(locking_li),
      span: self.span_from(start),
    };
    Ok(self.arena.push_stmt(Stmt::Select(Box::new(stmt))))
  }

  /// Parses a `WITH [RECURSIVE]` list.
  pub(crate) fn parse_with(&mut self, start: u32) -> Result<WithClause> {
    self.guard(|parser| parser.parse_with_inner(start))
  }

  /// Parses a `WITH` list below the nesting-depth guard.
  fn parse_with_inner(&mut self, start: u32) -> Result<WithClause> {
    let recursive = self.eat_kw(word::RECURSIVE)?;
    let mut cte_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      cte_li.push(self.parse_single_cte()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(WithClause {
      recursive,
      cte_li: self.arena.push_list(cte_li),
      span: self.span_from(start),
    })
  }

  /// Parses one CTE entry `name [(cols)] AS [[NOT] MATERIALIZED] (stmt)`.
  #[inline(never)]
  fn parse_single_cte(&mut self) -> Result<NodeId> {
    let cte_start = self.cur.span.start();
    let header = self.parse_cte_header()?;
    let query = self.parse_stmt()?;
    self.finish_single_cte(cte_start, header, query)
  }

  /// Parses the CTE header up through the opening `(`.
  #[inline(never)]
  fn parse_cte_header(&mut self) -> Result<CteHeader<'a>> {
    let name = self.parse_ident()?;
    let mut column_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? {
      loop {
        let column = self.parse_ident()?;
        column_li.push(self.arena.push_ident(column));
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    self.expect_kw(word::AS)?;
    let materialized = if self.eat_kw(word::NOT)? {
      self.expect_kw(word::MATERIALIZED)?;
      Some(false)
    } else if self.eat_kw(word::MATERIALIZED)? {
      Some(true)
    } else {
      None
    };
    self.expect_tag(Tag::LParen)?;
    let column_li = self.arena.push_list(column_li);
    Ok(CteHeader {
      name,
      column_li,
      materialized,
    })
  }

  /// Parses the closing `)` and `SEARCH`/`CYCLE` clauses of one CTE.
  #[inline(never)]
  fn finish_single_cte(
    &mut self,
    cte_start: u32,
    header: CteHeader<'a>,
    query: StmtId,
  ) -> Result<NodeId> {
    self.expect_tag(Tag::RParen)?;
    self.parse_cte_search_cycle()?;
    Ok(self.arena.push(Node::Cte(Cte {
      name: header.name,
      column_li: header.column_li,
      materialized: header.materialized,
      query,
      span: self.span_from(cte_start),
    })))
  }

  /// Parses optional `SEARCH` and `CYCLE` clauses after a recursive CTE.
  #[inline(never)]
  fn parse_cte_search_cycle(&mut self) -> Result<()> {
    while self.is_kw(word::SEARCH) || self.is_kw(word::CYCLE) {
      if self.eat_kw(word::SEARCH)? {
        if !self.eat_word(word::DEPTH)? {
          self.expect_word(word::BREADTH)?;
        }
        self.expect_kw(word::FIRST)?;
        self.expect_kw(word::BY)?;
        while !self.is_kw(word::SET) && !self.at_stmt_end() {
          self.bump()?;
        }
        self.expect_kw(word::SET)?;
        let _ = self.parse_name()?;
      } else {
        self.expect_kw(word::CYCLE)?;
        while !self.is_kw(word::SET) && !self.at_stmt_end() {
          self.bump()?;
        }
        self.expect_kw(word::SET)?;
        let _ = self.parse_ident_any()?;
        if self.eat_word(word::TO)? {
          let _ = self.parse_literal()?;
        }
        if self.eat_kw(word::DEFAULT)? {
          let _ = self.parse_literal()?;
        }
        self.expect_word(word::USING)?;
        let _ = self.parse_name()?;
      }
    }
    Ok(())
  }

  /// Parses a set expression, with `INTERSECT` binding tighter than the rest.
  fn parse_set_expr(&mut self, min_bp: u8) -> Result<NodeId> {
    self.guard(|parser| parser.parse_set_expr_inner(min_bp))
  }

  /// Parses a set expression below the nesting-depth guard.
  fn parse_set_expr_inner(&mut self, min_bp: u8) -> Result<NodeId> {
    let start = self.cur.span.start();
    let left = self.parse_set_primary()?;
    if !self.is_kw(word::UNION) && !self.is_kw(word::EXCEPT) && !self.is_kw(word::INTERSECT) {
      return Ok(left);
    }
    self.parse_set_op_tail(start, left, min_bp)
  }

  /// Parses trailing `UNION` / `EXCEPT` / `INTERSECT` operators out of line.
  #[inline(never)]
  fn parse_set_op_tail(&mut self, start: u32, mut left: NodeId, min_bp: u8) -> Result<NodeId> {
    loop {
      let (op, bp) = if self.is_kw(word::UNION) {
        (SetOp::Union, 1)
      } else if self.is_kw(word::EXCEPT) {
        (SetOp::Except, 1)
      } else if self.is_kw(word::INTERSECT) {
        (SetOp::Intersect, 2)
      } else {
        break;
      };
      if bp < min_bp {
        break;
      }
      self.bump()?;
      let all = if self.eat_kw(word::ALL)? {
        true
      } else {
        self.eat_kw(word::DISTINCT)?;
        false
      };
      let right = self.parse_set_expr(bp + 1)?;
      left = self.arena.push(Node::SetExpr(SetExpr::SetOp {
        op,
        all,
        left,
        right,
        span: self.span_from(start),
      }));
    }
    Ok(left)
  }

  /// Parses one set-expression operand.
  fn parse_set_primary(&mut self) -> Result<NodeId> {
    if self.is_kw(word::SELECT) {
      return self.parse_select_core();
    }
    self.parse_set_primary_other()
  }

  /// Parses parenthesized, `VALUES`, or `TABLE` set-expression operands out of line.
  #[inline(never)]
  fn parse_set_primary_other(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    if self.eat_tag(Tag::LParen)? {
      let query = self.parse_select_stmt_id()?;
      self.expect_tag(Tag::RParen)?;
      return Ok(self.arena.push(Node::SetExpr(SetExpr::Paren {
        query,
        span: self.span_from(start),
      })));
    }
    if self.eat_kw(word::VALUES)? {
      return self.parse_value(start);
    }
    if self.is_kw(word::TABLE) {
      let core = self.parse_table_core(start)?;
      return Ok(self.arena.push(Node::SetExpr(SetExpr::Select(core))));
    }
    Err(self.unexpected())
  }

  /// Parses `TABLE [ONLY] name` as a `SELECT * FROM name` core.
  #[inline(never)]
  fn parse_table_core(&mut self, start: u32) -> Result<SelectCore> {
    self.expect_kw(word::TABLE)?;
    self.eat_kw(word::ONLY)?;
    let relation = self.parse_name()?;
    let _ = self.eat_tag(Tag::Star)?;
    let from_node = self.arena.push(Node::From(FromItem {
      kind: FromKind::Relation(relation),
      alias: None,
      sample: None,
      lateral: false,
      with_ordinality: false,
      span: self.span_from(start),
    }));
    let star_span = self.cur.span;
    let star = self.arena.push(Node::Star(star_span));
    let field_li = self.arena.push_list([star]);
    let target = self.arena.push_expr(Expr::ColumnRef {
      field_li,
      span: star_span,
    });
    let wrapped = self.arena.push(Node::Target(SelectTarget {
      expr: target,
      alias: None,
      span: star_span,
    }));
    let target_li = self.arena.push_list([wrapped]);
    let from_li = self.arena.push_list([from_node]);
    Ok(SelectCore {
      distinct: Distinct::All,
      target_li,
      into: None,
      from_li,
      where_clause: None,
      group_li: NodeList::EMPTY,
      group_distinct: false,
      having: None,
      window_li: NodeList::EMPTY,
      qualify: None,
      span: self.span_from(start),
    })
  }

  /// Parses `(row), (row), ...` after `VALUES`.
  #[inline(never)]
  fn parse_value(&mut self, start: u32) -> Result<NodeId> {
    let mut row_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let row_start = self.cur.span.start();
      self.expect_tag(Tag::LParen)?;
      let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
      if !self.eat_tag(Tag::RParen)? {
        loop {
          element_li.push(self.parse_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      let element_li = self.arena.push_list(element_li);
      let row = self.arena.push_expr(Expr::Row {
        element_li,
        span: self.span_from(row_start),
      });
      row_li.push(row.node());
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    let row_li = self.arena.push_list(row_li);
    Ok(self.arena.push(Node::SetExpr(SetExpr::Values {
      row_li,
      span: self.span_from(start),
    })))
  }

  /// Parses one `SELECT` core and stores it as `SetExpr::Select`.
  fn parse_select_core(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    self.expect_kw(word::SELECT)?;
    let distinct = self.parse_select_distinct()?;
    let target_li = if self.at_select_target_end() {
      NodeList::EMPTY
    } else {
      self.parse_target_li()?
    };
    self.finish_select_core(start, distinct, target_li)
  }

  /// Parses `DISTINCT [ON (...)]` / `ALL` after `SELECT`.
  #[inline(never)]
  fn parse_select_distinct(&mut self) -> Result<Distinct> {
    if self.eat_kw(word::DISTINCT)? {
      if self.eat_kw(word::ON)? {
        self.expect_tag(Tag::LParen)?;
        let mut expr_li: SmallVec<[NodeId; 4]> = SmallVec::new();
        loop {
          expr_li.push(self.parse_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
        Ok(Distinct::On(self.arena.push_list(expr_li)))
      } else {
        Ok(Distinct::Distinct)
      }
    } else {
      self.eat_kw(word::ALL)?;
      Ok(Distinct::All)
    }
  }

  /// Parses `INTO`, `FROM`, `WHERE`, `GROUP BY`, `HAVING`, `WINDOW`, `QUALIFY`
  /// after the `SELECT` target list.
  #[inline(never)]
  fn finish_select_core(
    &mut self,
    start: u32,
    distinct: Distinct,
    target_li: NodeList,
  ) -> Result<NodeId> {
    let into = if self.eat_kw(word::INTO)? {
      self.eat_word(word::TEMP)?;
      self.eat_word(word::TEMPORARY)?;
      self.eat_word(word::UNLOGGED)?;
      self.eat_word(word::TABLE)?;
      Some(self.parse_name()?)
    } else {
      None
    };
    let from_li = if self.eat_kw(word::FROM)? {
      self.parse_from_list()?
    } else {
      NodeList::EMPTY
    };
    let where_clause = if self.eat_kw(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let mut group_li = NodeList::EMPTY;
    let mut group_distinct = false;
    if self.eat_kw(word::GROUP)? {
      self.expect_kw(word::BY)?;
      group_distinct = if self.eat_kw(word::DISTINCT)? {
        true
      } else {
        self.eat_kw(word::ALL)?;
        false
      };
      group_li = self.parse_group_by()?;
    }
    let having = if self.eat_kw(word::HAVING)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let window_li = if self.eat_kw(word::WINDOW)? {
      self.parse_window_clause()?
    } else {
      NodeList::EMPTY
    };
    let qualify = if self.is_soft_kw(word::QUALIFY) {
      self.bump()?;
      Some(self.parse_expr()?)
    } else {
      None
    };
    let core = SelectCore {
      distinct,
      target_li,
      into,
      from_li,
      where_clause,
      group_li,
      group_distinct,
      having,
      window_li,
      qualify,
      span: self.span_from(start),
    };
    Ok(self.arena.push(Node::SetExpr(SetExpr::Select(core))))
  }

  /// Whether the current token cannot start an output column.
  fn at_select_target_end(&self) -> bool {
    matches!(
      self.current_keyword(),
      word::FROM
        | word::INTO
        | word::WHERE
        | word::GROUP
        | word::HAVING
        | word::WINDOW
        | word::ORDER
        | word::LIMIT
        | word::OFFSET
        | word::FETCH
        | word::FOR
        | word::UNION
        | word::INTERSECT
        | word::EXCEPT
        | word::RETURNING
    ) || matches!(self.tag(), Tag::Semicolon | Tag::Eof | Tag::RParen)
  }

  /// Parses a comma-separated target list.
  pub(crate) fn parse_target_li(&mut self) -> Result<NodeList> {
    let mut target_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    loop {
      target_li.push(self.parse_target()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(target_li))
  }

  /// Parses one output column.
  fn parse_target(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let expr = if self.tag() == Tag::Star {
      self.parse_target_star()?
    } else {
      self.parse_expr()?
    };
    self.finish_target(expr, start)
  }

  /// Parses a bare `*` target item out of line.
  #[inline(never)]
  fn parse_target_star(&mut self) -> Result<ExprAstId> {
    let star_span = self.cur.span;
    self.bump()?;
    let star = self.arena.push(Node::Star(star_span));
    let field_li = self.arena.push_list([star]);
    Ok(self.arena.push_expr(Expr::ColumnRef {
      field_li,
      span: star_span,
    }))
  }

  /// Parses an optional target alias and pushes `Node::Target`.
  #[inline(never)]
  fn finish_target(&mut self, expr: ExprAstId, start: u32) -> Result<NodeId> {
    let alias = if self.eat_kw(word::AS)? {
      Some(self.parse_col_label()?)
    } else {
      self.parse_bare_label()?
    };
    Ok(self.arena.push(Node::Target(SelectTarget {
      expr,
      alias,
      span: self.span_from(start),
    })))
  }
}

/// Parsed CTE name, optional column list, and materialization hint.
struct CteHeader<'a> {
  name: Ident<'a>,
  column_li: NodeList,
  materialized: Option<bool>,
}
