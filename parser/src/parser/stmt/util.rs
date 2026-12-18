//! Vacuum, analyze, call, refresh, listen, discard and utility statements.

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  AnalyzeStmt, CallStmt, CloseStmt, ClusterStmt, CommentStmt, CursorDirection, DeclareStmt,
  DiscardKind, DiscardStmt, FetchStmt, Ident, ListenStmt, Node, NodeId, NodeList, NotifyStmt,
  RefreshMatViewStmt, ReindexKind, ReindexStmt, Stmt, StmtId, StmtOption, TruncateStmt,
  UnlistenStmt, VacuumStmt,
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses `VACUUM [(options)] [table [(columns)] [, ...]]`.
  pub(super) fn parse_vacuum(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let option_li = if self.tag() == Tag::LParen {
      let option_li = self.parse_paren_option_li()?;
      self.arena.push_list(option_li)
    } else {
      self.parse_bare_option_li(&[
        word::FULL,
        word::FREEZE,
        word::VERBOSE,
        word::ANALYZE,
        word::ANALYSE,
      ])?
    };
    let table_li = self.parse_relation_li()?;
    Ok(self.arena.push_stmt(Stmt::Vacuum(VacuumStmt {
      option_li,
      table_li,
      span: self.span_from(start),
    })))
  }

  /// Parses `ANALYZE [(options)] [table [(columns)] [, ...]]`.
  pub(super) fn parse_analyze(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let option_li = if self.tag() == Tag::LParen {
      let option_li = self.parse_paren_option_li()?;
      self.arena.push_list(option_li)
    } else {
      self.parse_bare_option_li(&[word::VERBOSE])?
    };
    let table_li = self.parse_relation_li()?;
    Ok(self.arena.push_stmt(Stmt::Analyze(AnalyzeStmt {
      option_li,
      table_li,
      span: self.span_from(start),
    })))
  }

  /// Collects bare option words up to the first relation or the statement end.
  fn parse_bare_option_li(&mut self, allow_li: &[&str]) -> Result<NodeList> {
    let mut option_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    loop {
      let Some(text) = self.current_word() else {
        break;
      };
      if !allow_li.contains(&text.as_str()) {
        break;
      }
      let start = self.cur.span.start();
      let name = self.parse_ident_any()?;
      let span = self.span_from(start);
      option_li.push(self.arena.push(Node::Option(StmtOption {
        name,
        value: None,
        span,
      })));
      let _ = self.eat_tag(Tag::Comma)?;
    }
    Ok(self.arena.push_list(option_li))
  }

  /// Parses a comma-separated relation list with optional column lists.
  fn parse_relation_li(&mut self) -> Result<NodeList> {
    let mut table_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.at_stmt_end() || !matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        break;
      }
      let start = self.cur.span.start();
      let part_li = self.parse_name_any()?;
      let _ = self.eat_tag(Tag::Star)?;
      let mut col_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      if self.eat_tag(Tag::LParen)? && !self.eat_tag(Tag::RParen)? {
        loop {
          let ident = self.parse_ident_any()?;
          col_li.push(self.arena.push_ident(ident));
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      let col_li = self.arena.push_list(col_li);
      table_li.push(self.arena.push(Node::RelationTarget {
        part_li,
        col_li,
        span: self.span_from(start),
      }));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(table_li))
  }

  /// Parses `DECLARE name [BINARY] [INSENSITIVE] [[NO] SCROLL] CURSOR [{WITH|WITHOUT} HOLD] FOR query`.
  pub(super) fn parse_declare(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let ident = self.parse_ident_any()?;
    let name_id = self.arena.push_ident(ident);
    let name = self.arena.push_list([name_id]);
    let mut binary = false;
    let mut insensitive = false;
    let mut scroll = None;
    loop {
      if self.eat_word(word::BINARY)? {
        binary = true;
      } else if self.eat_word("insensitive")? {
        insensitive = true;
      } else if self.eat_word("asensitive")? {
        // `ASENSITIVE` is PostgreSQL's default cursor sensitivity.
      } else if self.eat_word("scroll")? {
        scroll = Some(true);
      } else if self.eat_word(word::NO)? {
        self.expect_word("scroll")?;
        scroll = Some(false);
      } else {
        break;
      }
    }
    self.expect_word(word::CURSOR)?;
    let with_hold = if self.eat_word(word::WITH)? {
      self.expect_word("hold")?;
      Some(true)
    } else if self.eat_word(word::WITHOUT)? {
      self.expect_word("hold")?;
      Some(false)
    } else {
      None
    };
    self.expect_word(word::FOR)?;
    let query = self.parse_stmt()?;
    Ok(self.arena.push_stmt(Stmt::Declare(Box::new(DeclareStmt {
      name,
      binary,
      insensitive,
      scroll,
      with_hold,
      query,
      span: self.span_from(start),
    }))))
  }

  /// Parses `FETCH | MOVE [direction [FROM | IN]] cursor_name`.
  pub(super) fn parse_fetch_stmt(&mut self, start: u32, move_only: bool) -> Result<StmtId> {
    self.bump()?;
    let direction = if self.starts_signed_i64() {
      CursorDirection::Count(self.parse_signed_i64()?)
    } else if self.eat_word(word::NEXT)? {
      CursorDirection::Next
    } else if self.eat_word("prior")? {
      CursorDirection::Prior
    } else if self.eat_word(word::FIRST)? {
      CursorDirection::First
    } else if self.eat_word(word::LAST)? {
      CursorDirection::Last
    } else if self.eat_word("absolute")? {
      CursorDirection::Absolute(self.parse_signed_i64()?)
    } else if self.eat_word("relative")? {
      CursorDirection::Relative(self.parse_signed_i64()?)
    } else if self.eat_word(word::ALL)? {
      CursorDirection::All
    } else if self.eat_word("forward")? {
      if self.eat_word(word::ALL)? {
        CursorDirection::ForwardAll
      } else if self.starts_signed_i64() {
        CursorDirection::Forward(Some(self.parse_signed_i64()?))
      } else {
        CursorDirection::Forward(None)
      }
    } else if self.eat_word("backward")? {
      if self.eat_word(word::ALL)? {
        CursorDirection::BackwardAll
      } else if self.starts_signed_i64() {
        CursorDirection::Backward(Some(self.parse_signed_i64()?))
      } else {
        CursorDirection::Backward(None)
      }
    } else {
      CursorDirection::Next
    };
    if !self.eat_word(word::FROM)? {
      let _ = self.eat_word(word::IN)?;
    }
    let ident = self.parse_ident_any()?;
    let name_id = self.arena.push_ident(ident);
    let name = self.arena.push_list([name_id]);
    Ok(self.arena.push_stmt(Stmt::Fetch(FetchStmt {
      move_only,
      direction,
      name,
      span: self.span_from(start),
    })))
  }

  /// Parses `CLOSE {cursor_name | ALL}`.
  pub(super) fn parse_close(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let name = if self.eat_word(word::ALL)? {
      None
    } else {
      let ident = self.parse_ident_any()?;
      let name_id = self.arena.push_ident(ident);
      Some(self.arena.push_list([name_id]))
    };
    Ok(self.arena.push_stmt(Stmt::Close(CloseStmt {
      name,
      span: self.span_from(start),
    })))
  }

  /// Parses `CLUSTER [(options)] [VERBOSE] [table [USING index]]`.
  pub(super) fn parse_cluster(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let option_li = if self.tag() == Tag::LParen {
      let li = self.parse_paren_option_li()?;
      self.arena.push_list(li)
    } else {
      NodeList::EMPTY
    };
    let verbose = self.eat_word(word::VERBOSE)?;
    let (table, index) = if !self.at_stmt_end() && matches!(self.tag(), Tag::Ident | Tag::Keyword) {
      let table = self.parse_name_any()?;
      let index = if self.eat_word(word::USING)? {
        Some(self.parse_name_any()?)
      } else {
        None
      };
      (table, index)
    } else {
      (NodeList::EMPTY, None)
    };
    Ok(self.arena.push_stmt(Stmt::Cluster(ClusterStmt {
      option_li,
      verbose,
      table,
      index,
      span: self.span_from(start),
    })))
  }

  /// Parses `REINDEX [(options)] {INDEX | TABLE | SCHEMA | DATABASE | SYSTEM} [CONCURRENTLY] [name]`.
  pub(super) fn parse_reindex(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let option_li = if self.tag() == Tag::LParen {
      let li = self.parse_paren_option_li()?;
      self.arena.push_list(li)
    } else {
      NodeList::EMPTY
    };
    let kind = if self.eat_word(word::INDEX)? {
      ReindexKind::Index
    } else if self.eat_word(word::TABLE)? {
      ReindexKind::Table
    } else if self.eat_word(word::SCHEMA)? {
      ReindexKind::Schema
    } else if self.eat_word(word::DATABASE)? {
      ReindexKind::Database
    } else if self.eat_word(word::SYSTEM)? {
      ReindexKind::System
    } else {
      return Err(self.unexpected());
    };
    let concurrently = self.eat_word(word::CONCURRENTLY)?;
    let target = if !self.at_stmt_end() && matches!(self.tag(), Tag::Ident | Tag::Keyword) {
      self.parse_name_any()?
    } else {
      NodeList::EMPTY
    };
    Ok(self.arena.push_stmt(Stmt::Reindex(ReindexStmt {
      option_li,
      kind,
      concurrently,
      target,
      span: self.span_from(start),
    })))
  }

  /// Whether the current token starts a signed 64-bit integer literal.
  fn starts_signed_i64(&self) -> bool {
    matches!(self.tag(), Tag::Plus | Tag::Minus | Tag::Number)
  }

  /// Parses a signed 64-bit integer literal.
  fn parse_signed_i64(&mut self) -> Result<i64> {
    let neg = if self.eat_tag(Tag::Minus)? {
      true
    } else {
      let _ = self.eat_tag(Tag::Plus)?;
      false
    };
    let text = match self.cur.kind {
      TokenKind::Number { text, .. } => text,
      _ => return Err(self.unexpected()),
    };
    if neg && text == "9223372036854775808" {
      self.bump()?;
      return Ok(i64::MIN);
    }
    let value = text.parse::<i64>().map_err(|_| self.unexpected())?;
    self.bump()?;
    if neg { Ok(-value) } else { Ok(value) }
  }

  /// Parses `CALL name [(args)]`.
  pub(super) fn parse_call(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let function = self.parse_name_any()?;
    let mut arg_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? && !self.eat_tag(Tag::RParen)? {
      loop {
        if matches!(self.tag(), Tag::Ident | Tag::Keyword)
          && matches!(self.peek()?.tag(), Tag::EqualsGreater | Tag::ColonEquals)
        {
          self.bump()?;
          self.bump()?;
        }
        arg_li.push(self.parse_value_expr()?.node());
        while self.eat_tag(Tag::Colon)? {
          arg_li.push(self.parse_expr()?.node());
        }
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let arg_li = self.arena.push_list(arg_li);
    Ok(self.arena.push_stmt(Stmt::Call(CallStmt {
      function,
      arg_li,
      span: self.span_from(start),
    })))
  }

  /// Parses `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]`.
  pub(super) fn parse_refresh_mat_view(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.expect_word(word::MATERIALIZED)?;
    self.expect_word(word::VIEW)?;
    let concurrently = self.eat_kw(word::CONCURRENTLY)?;
    let name = self.parse_name()?;
    let with_data = if self.eat_kw(word::WITH)? {
      let data = !self.eat_kw(word::NO)?;
      self.expect_word(word::DATA)?;
      Some(data)
    } else {
      None
    };
    Ok(
      self
        .arena
        .push_stmt(Stmt::RefreshMaterializedView(RefreshMatViewStmt {
          concurrently,
          name,
          with_data,
          span: self.span_from(start),
        })),
    )
  }

  /// Parses `UNLISTEN { channel | * }`.
  pub(super) fn parse_unlisten(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let star = self.eat_tag(Tag::Star)?;
    let name = if star {
      NodeList::EMPTY
    } else {
      let ident = self.parse_ident_any()?;
      let id = self.arena.push_ident(ident);
      self.arena.push_list([id])
    };
    Ok(self.arena.push_stmt(Stmt::Unlisten(UnlistenStmt {
      name,
      star,
      span: self.span_from(start),
    })))
  }

  /// Parses `DISCARD { ALL | PLANS | SEQUENCES | TEMP | TEMPORARY }`.
  pub(super) fn parse_discard(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let kind = if self.eat_kw(word::ALL)? {
      DiscardKind::All
    } else if self.eat_word(word::PLANS)? {
      DiscardKind::Plan
    } else if self.eat_word(word::SEQUENCES)? || self.eat_word(word::SEQUENCE)? {
      DiscardKind::Sequence
    } else if self.eat_word(word::TEMP)? || self.eat_word(word::TEMPORARY)? {
      DiscardKind::Temporary
    } else {
      return Err(self.unexpected());
    };
    Ok(self.arena.push_stmt(Stmt::Discard(DiscardStmt {
      kind,
      span: self.span_from(start),
    })))
  }

  /// Parses `TRUNCATE [TABLE] [ONLY] name [, ...] [RESTART|CONTINUE IDENTITY] [CASCADE|RESTRICT]`.
  pub(super) fn parse_truncate_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.eat_word(word::TABLE)?;
    let mut table_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let mut only_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let only = self.eat_word(word::ONLY)?;
      let target = self.parse_name_node()?;
      if only {
        only_li.push(target);
      }
      table_li.push(target);
      let _ = self.eat_tag(Tag::Star)?;
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    let mut restart_identity = false;
    let mut cascade = false;
    if self.eat_word(word::RESTART)? {
      restart_identity = true;
      self.expect_word(word::IDENTITY)?;
    } else if self.eat_word(word::CONTINUE)? {
      self.expect_word(word::IDENTITY)?;
    }
    if self.eat_word(word::CASCADE)? {
      cascade = true;
    } else {
      self.eat_word(word::RESTRICT)?;
    }
    let table_li = self.arena.push_list(table_li);
    let only_li = self.arena.push_list(only_li);
    Ok(self.arena.push_stmt(Stmt::Truncate(TruncateStmt {
      table_li,
      only_li,
      restart_identity,
      cascade,
      span: self.span_from(start),
    })))
  }

  /// Parses `COMMENT ON <kind> <object> IS { string | NULL }`.
  pub(super) fn parse_comment_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.expect_word(word::ON)?;
    let mut word_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.is_kw(word::IS) && !self.at_stmt_end() {
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        word_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    self.expect_kw(word::IS)?;
    let comment = if self.is_kw(word::NULL) {
      self.bump()?;
      None
    } else {
      Some(self.parse_expr()?)
    };
    let split = word_li.len().min(1);
    let mut kind_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut object_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    for (index, id) in word_li.into_iter().enumerate() {
      if index < split {
        kind_li.push(id);
      } else {
        object_li.push(id);
      }
    }
    let kind = self.arena.push_list(kind_li);
    let object = self.arena.push_list(object_li);
    Ok(self.arena.push_stmt(Stmt::Comment(CommentStmt {
      kind,
      object,
      comment,
      span: self.span_from(start),
    })))
  }

  /// Parses `LISTEN channel`.
  pub(super) fn parse_listen_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let ident = self.parse_ident_any()?;
    let id = self.arena.push_ident(ident);
    let channel = self.arena.push_list([id]);
    Ok(self.arena.push_stmt(Stmt::Listen(ListenStmt {
      channel,
      span: self.span_from(start),
    })))
  }

  /// Parses `NOTIFY channel [, payload]`.
  pub(super) fn parse_notify_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let ident = self.parse_ident_any()?;
    let id = self.arena.push_ident(ident);
    let channel = self.arena.push_list([id]);
    let payload = if self.eat_tag(Tag::Comma)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    Ok(self.arena.push_stmt(Stmt::Notify(NotifyStmt {
      channel,
      payload,
      span: self.span_from(start),
    })))
  }

  /// Parses a string literal used as a prepared-transaction identifier.
  pub(super) fn parse_transaction_gid(&mut self) -> Result<NodeList> {
    match &self.cur.kind {
      TokenKind::String { .. } => {
        let expr = self.parse_literal()?;
        Ok(self.arena.push_list([expr.node()]))
      }
      _ => self.parse_name(),
    }
  }

  /// Builds an identifier node for an interned keyword spelling.
  pub(crate) fn ident_from_static(&mut self, text: &'static str) -> Ident<'a> {
    let span = self.cur.span;
    Ident {
      name: LocalHipStr::borrowed(text),
      quoted: false,
      span,
    }
  }
}
