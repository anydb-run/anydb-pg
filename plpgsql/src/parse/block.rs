//! PL/pgSQL block, declaration and statement grammar.

use anydb_base::OwnedDatum;
use anydb_pg_parser::{Tag, TokenKind};

use super::{Parser, SQL_STARTER, empty_sql};
use crate::{
  ast::{
    AliasAst, BlockAst, DeclAst, DiagItem, ExprAst, ExprKind, HandlerAst, IntoAst, QueryAst,
    RaiseAst, RaiseLevel, RaiseOption, SqlPiece, Stmt, Target,
  },
  error::{Error, Result},
};

impl<'a> Parser<'a> {
  // ----------------------------------------------------------------- block

  pub(super) fn parse_block(&mut self, label: Option<String>, nested: bool) -> Result<BlockAst> {
    self.guard(|parser| parser.parse_block_inner(label, nested))
  }

  pub(super) fn parse_block_inner(
    &mut self,
    label: Option<String>,
    nested: bool,
  ) -> Result<BlockAst> {
    let decl_li = if self.cursor.eat_word("declare")? {
      self.parse_decl_li()?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("begin")?;
    let stmt_li = self.parse_stmt_li(&["end", "exception"])?;
    let handler_li = if self.cursor.eat_word("exception")? {
      self.parse_handler_li()?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("end")?;
    let end_label = if self.cursor.word().is_some() && self.cursor.tag() != Tag::Semicolon {
      Some(self.label_ident()?)
    } else {
      None
    };
    self.check_end_label(label.as_deref(), end_label.as_deref())?;
    if nested {
      self.cursor.expect_tag(Tag::Semicolon)?;
    } else {
      let _ = self.cursor.eat_tag(Tag::Semicolon)?;
    }
    Ok(BlockAst {
      label,
      decl_li,
      stmt_li,
      handler_li,
    })
  }

  /// Reads one label, folding unquoted spellings to lower case.
  ///
  /// PostgreSQL compares unquoted labels case-insensitively, so `<<Outer>>`
  /// and `END outer` name the same label. Quoted labels keep their exact
  /// spelling.
  pub(super) fn label_ident(&mut self) -> Result<String> {
    let quoted = self.cursor.is_quoted();
    let name = self.cursor.expect_ident()?;
    Ok(if quoted {
      name
    } else {
      name.to_ascii_lowercase()
    })
  }

  /// Validates an optional `END label` against its block or loop label.
  pub(super) fn check_end_label(&self, label: Option<&str>, end_label: Option<&str>) -> Result<()> {
    match (label, end_label) {
      (Some(label), Some(end_label)) if label != end_label => Err(self.cursor.syntax(&format!(
        "end label \"{end_label}\" differs from block's label \"{label}\""
      ))),
      (None, Some(end_label)) => Err(self.cursor.syntax(&format!(
        "end label \"{end_label}\" specified for unlabeled block"
      ))),
      _ => Ok(()),
    }
  }

  pub(super) fn parse_handler_li(&mut self) -> Result<Vec<HandlerAst>> {
    let mut handler_li = Vec::new();
    while self.cursor.eat_word("when")? {
      let mut cond_li = Vec::new();
      loop {
        cond_li.push(self.parse_condition()?);
        if !self.cursor.eat_word("or")? {
          break;
        }
      }
      self.cursor.expect_word("then")?;
      let body = self.parse_stmt_li(&["when", "end"])?;
      handler_li.push(HandlerAst { cond_li, body });
    }
    Ok(handler_li)
  }

  pub(super) fn parse_condition(&mut self) -> Result<String> {
    if self.cursor.eat_word("sqlstate")? {
      let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() else {
        return Err(self.cursor.syntax("expected a SQLSTATE string"));
      };
      self.cursor.bump()?;
      return Ok(value.to_string());
    }
    let name = self.cursor.expect_ident()?.to_ascii_lowercase();
    Ok(name)
  }

  pub(super) fn parse_decl_li(&mut self) -> Result<Vec<DeclAst>> {
    let mut decl_li = Vec::new();
    while !self.cursor.eof() && !self.cursor.is_word("begin") {
      decl_li.push(self.parse_decl()?);
    }
    Ok(decl_li)
  }

  pub(super) fn parse_decl(&mut self) -> Result<DeclAst> {
    let name = self.cursor.expect_ident()?;
    if self.cursor.eat_word("alias")? {
      self.cursor.expect_word("for")?;
      let alias = match &self.cursor.cur().kind {
        TokenKind::Param(value) => {
          let index = *value;
          self.cursor.bump()?;
          AliasAst::Param(index)
        }
        _ => AliasAst::Var(self.cursor.expect_ident()?),
      };
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(DeclAst {
        name,
        type_name: String::new(),
        constant: false,
        not_null: false,
        default: None,
        alias: Some(alias),
      });
    }
    if self.cursor.is_word("cursor") {
      return Err(Error::Unsupported("explicit cursors are not supported"));
    }
    let constant = self.cursor.eat_word("constant")?;
    if self.cursor.eat_word("collate")? {
      self.cursor.bump()?;
    }
    let type_name = self.collect_type(&["default", "not", "collate"])?;
    if type_name.is_empty() {
      return Err(self.cursor.syntax("expected a variable type"));
    }
    let not_null = if self.cursor.eat_word("not")? {
      self.cursor.expect_word("null")?;
      true
    } else {
      false
    };
    if self.cursor.eat_word("collate")? {
      self.cursor.bump()?;
    }
    let default = if self.cursor.eat_word("default")?
      || self.cursor.eat_tag(Tag::ColonEquals)?
      || self.cursor.eat_tag(Tag::Eq)?
    {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(DeclAst {
      name,
      type_name,
      constant,
      not_null,
      default,
      alias: None,
    })
  }

  // ------------------------------------------------------------ statements

  pub(super) fn parse_stmt_li(&mut self, stop_word_li: &[&str]) -> Result<Vec<Stmt>> {
    let mut stmt_li = Vec::new();
    while !self.cursor.eof() && !stop_word_li.iter().any(|word| self.cursor.is_word(word)) {
      stmt_li.push(self.parse_stmt()?);
    }
    Ok(stmt_li)
  }

  pub(super) fn parse_stmt(&mut self) -> Result<Stmt> {
    self.guard(|parser| parser.parse_stmt_inner())
  }

  pub(super) fn parse_stmt_inner(&mut self) -> Result<Stmt> {
    if self.cursor.operator() == Some("<<") {
      return self.parse_labeled_stmt();
    }
    let Some(word) = self.cursor.word().map(str::to_ascii_lowercase) else {
      return self.parse_assign_or_sql();
    };
    if self.cursor.is_quoted() {
      return self.parse_assign_or_sql();
    }
    match word.as_str() {
      "if" => self.parse_if(),
      "case" => self.parse_case_stmt(),
      "loop" => self.parse_loop(None),
      "while" => self.parse_while(None),
      "for" => self.parse_for(None),
      "foreach" => self.parse_foreach(None),
      "exit" => self.parse_exit(),
      "continue" => self.parse_continue(),
      "return" => self.parse_return(),
      "raise" => self.parse_raise(),
      "execute" => self.parse_execute(),
      "get" => self.parse_get_diag(),
      "perform" => self.parse_perform(),
      "commit" => self.parse_txn(true),
      "rollback" => self.parse_txn(false),
      "null" => {
        self.cursor.bump()?;
        self.cursor.expect_tag(Tag::Semicolon)?;
        Ok(Stmt::Null)
      }
      "begin" | "declare" => {
        let block = self.parse_block(None, true)?;
        Ok(Stmt::Block(Box::new(block)))
      }
      "open" | "fetch" | "close" | "move" | "assert" => Err(Error::Unsupported(
        "statement is not implemented by this PL/pgSQL engine",
      )),
      _ => self.parse_assign_or_sql(),
    }
  }

  pub(super) fn parse_labeled_stmt(&mut self) -> Result<Stmt> {
    self.cursor.bump()?;
    let label = self.label_ident()?;
    if self.cursor.operator() == Some(">>") {
      self.cursor.bump()?;
    } else {
      return Err(self.cursor.syntax("expected >> after a label"));
    }
    if self.cursor.is_word("loop") {
      self.parse_loop(Some(label))
    } else if self.cursor.is_word("while") {
      self.parse_while(Some(label))
    } else if self.cursor.is_word("for") {
      self.parse_for(Some(label))
    } else if self.cursor.is_word("foreach") {
      self.parse_foreach(Some(label))
    } else if self.cursor.is_word("begin") || self.cursor.is_word("declare") {
      let block = self.parse_block(Some(label), true)?;
      Ok(Stmt::Block(Box::new(block)))
    } else {
      Err(
        self
          .cursor
          .syntax("a label must precede LOOP, WHILE, FOR or BEGIN"),
      )
    }
  }

  pub(super) fn parse_if(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("if")?;
    let cond = self.parse_expr()?;
    self.cursor.expect_word("then")?;
    let mut branch_li = vec![(cond, self.parse_stmt_li(&["elsif", "else", "end"])?)];
    while self.cursor.eat_word("elsif")? {
      let cond = self.parse_expr()?;
      self.cursor.expect_word("then")?;
      branch_li.push((cond, self.parse_stmt_li(&["elsif", "else", "end"])?));
    }
    let else_li = if self.cursor.eat_word("else")? {
      self.parse_stmt_li(&["end"])?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("end")?;
    self.cursor.expect_word("if")?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::If { branch_li, else_li })
  }

  pub(super) fn parse_case_stmt(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("case")?;
    let operand = if self.cursor.is_word("when") {
      None
    } else {
      Some(self.parse_expr()?)
    };
    let mut when_li = Vec::new();
    while self.cursor.eat_word("when")? {
      let mut cond_li = vec![self.parse_expr()?];
      while self.cursor.eat_tag(Tag::Comma)? {
        cond_li.push(self.parse_expr()?);
      }
      self.cursor.expect_word("then")?;
      let body = self.parse_stmt_li(&["when", "else", "end"])?;
      when_li.push((cond_li, body));
    }
    let else_li = if self.cursor.eat_word("else")? {
      self.parse_stmt_li(&["end"])?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("end")?;
    self.cursor.expect_word("case")?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Case {
      operand: operand.map(Box::new),
      when_li,
      else_li,
    })
  }

  pub(super) fn parse_loop(&mut self, label: Option<String>) -> Result<Stmt> {
    self.cursor.expect_word("loop")?;
    let body = self.parse_stmt_li(&["end"])?;
    self.expect_end_loop(label.as_deref())?;
    Ok(Stmt::Loop { label, body })
  }

  pub(super) fn parse_while(&mut self, label: Option<String>) -> Result<Stmt> {
    self.cursor.expect_word("while")?;
    let cond = self.parse_expr()?;
    self.cursor.expect_word("loop")?;
    let body = self.parse_stmt_li(&["end"])?;
    self.expect_end_loop(label.as_deref())?;
    Ok(Stmt::While {
      label: label.map(Box::new),
      cond: Box::new(cond),
      body,
    })
  }

  pub(super) fn expect_end_loop(&mut self, label: Option<&str>) -> Result<()> {
    self.cursor.expect_word("end")?;
    self.cursor.expect_word("loop")?;
    let end_label = if self.cursor.word().is_some() && self.cursor.tag() != Tag::Semicolon {
      Some(self.label_ident()?)
    } else {
      None
    };
    self.check_end_label(label, end_label.as_deref())?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(())
  }

  pub(super) fn parse_for(&mut self, label: Option<String>) -> Result<Stmt> {
    self.cursor.expect_word("for")?;
    let var = self.cursor.expect_ident()?;
    self.cursor.expect_word("in")?;
    let reverse = self.cursor.eat_word("reverse")?;
    if !reverse && self.cursor.is_word("execute") {
      self.cursor.bump()?;
      let sql = self.parse_expr()?;
      let using_li = self.parse_using_opt()?;
      self.cursor.expect_word("loop")?;
      let body = self.parse_stmt_li(&["end"])?;
      self.expect_end_loop(label.as_deref())?;
      return Ok(Stmt::ForQuery {
        label: label.map(Box::new),
        rec: Box::new(var),
        query: Box::new(QueryAst {
          stmt: empty_sql(),
          sql: Some(sql),
        }),
        using_li,
        body,
      });
    }
    if !reverse
      && self.cursor.word().is_some_and(|word| {
        matches!(
          word.to_ascii_lowercase().as_str(),
          "select" | "with" | "values"
        )
      })
    {
      let stmt = self.collect_sql_until(&["loop"])?;
      self.cursor.expect_word("loop")?;
      let body = self.parse_stmt_li(&["end"])?;
      self.expect_end_loop(label.as_deref())?;
      return Ok(Stmt::ForQuery {
        label: label.map(Box::new),
        rec: Box::new(var),
        query: Box::new(QueryAst { stmt, sql: None }),
        using_li: Vec::new(),
        body,
      });
    }
    let lo = self.parse_expr()?;
    self.cursor.expect_tag(Tag::DotDot)?;
    let hi = self.parse_expr()?;
    let step = if self.cursor.eat_word("by")? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_word("loop")?;
    let body = self.parse_stmt_li(&["end"])?;
    self.expect_end_loop(label.as_deref())?;
    Ok(Stmt::ForRange {
      label: label.map(Box::new),
      var: Box::new(var),
      reverse,
      lo: Box::new(lo),
      hi: Box::new(hi),
      step: step.map(Box::new),
      body,
    })
  }

  pub(super) fn parse_foreach(&mut self, label: Option<String>) -> Result<Stmt> {
    self.cursor.expect_word("foreach")?;
    let var = self.cursor.expect_ident()?;
    if self.cursor.eat_word("slice")? {
      let slice = self.parse_expr()?;
      if !matches!(
        slice.kind,
        ExprKind::Const(OwnedDatum::Int4(0) | OwnedDatum::Int8(0))
      ) {
        return Err(Error::Unsupported("FOREACH SLICE > 0 is not supported"));
      }
    }
    self.cursor.expect_word("in")?;
    self.cursor.expect_word("array")?;
    let array = self.parse_expr()?;
    self.cursor.expect_word("loop")?;
    let body = self.parse_stmt_li(&["end"])?;
    self.expect_end_loop(label.as_deref())?;
    Ok(Stmt::Foreach {
      label: label.map(Box::new),
      var: Box::new(var),
      array: Box::new(array),
      body,
    })
  }

  pub(super) fn parse_exit(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("exit")?;
    let label = if self.cursor.word().is_some() && !self.cursor.is_word("when") {
      Some(self.label_ident()?)
    } else {
      None
    };
    let when = if self.cursor.eat_word("when")? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Exit {
      label,
      when: when.map(Box::new),
    })
  }

  pub(super) fn parse_continue(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("continue")?;
    let label = if self.cursor.word().is_some() && !self.cursor.is_word("when") {
      Some(self.label_ident()?)
    } else {
      None
    };
    let when = if self.cursor.eat_word("when")? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Continue {
      label,
      when: when.map(Box::new),
    })
  }

  pub(super) fn parse_return(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("return")?;
    if self.cursor.eat_word("next")? {
      let expr = if self.cursor.tag() == Tag::Semicolon {
        None
      } else {
        Some(self.parse_expr()?)
      };
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::ReturnNext(expr.map(Box::new)));
    }
    if self.cursor.eat_word("query")? {
      if self.cursor.eat_word("execute")? {
        let sql = self.parse_expr()?;
        let using_li = self.parse_using_opt()?;
        self.cursor.expect_tag(Tag::Semicolon)?;
        return Ok(Stmt::ReturnQueryExecute {
          sql: Box::new(sql),
          using_li,
        });
      }
      let stmt = self.collect_sql_until(&[])?;
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::ReturnQuery(Box::new(QueryAst { stmt, sql: None })));
    }
    if self.cursor.tag() == Tag::Semicolon {
      self.cursor.bump()?;
      return Ok(Stmt::Return(None));
    }
    let expr = self.parse_expr()?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Return(Some(Box::new(expr))))
  }

  pub(super) fn parse_raise(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("raise")?;
    if self.cursor.tag() == Tag::Semicolon {
      self.cursor.bump()?;
      return Ok(Stmt::Raise(Box::new(RaiseAst {
        level: RaiseLevel::Exception,
        rethrow: true,
        sqlstate: None,
        format: None,
        arg_li: Vec::new(),
        option_li: Vec::new(),
      })));
    }
    let level = if self.cursor.eat_word("debug")? {
      RaiseLevel::Debug
    } else if self.cursor.eat_word("log")? {
      RaiseLevel::Log
    } else if self.cursor.eat_word("info")? {
      RaiseLevel::Info
    } else if self.cursor.eat_word("notice")? {
      RaiseLevel::Notice
    } else if self.cursor.eat_word("warning")? {
      RaiseLevel::Warning
    } else {
      let _ = self.cursor.eat_word("exception")?;
      RaiseLevel::Exception
    };
    let mut sqlstate = None;
    let mut format = None;
    if self.cursor.eat_word("sqlstate")? {
      let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() else {
        return Err(self.cursor.syntax("expected a SQLSTATE string"));
      };
      sqlstate = Some(value.to_string());
      self.cursor.bump()?;
      if self.cursor.eat_word("using")? {
        // `RAISE SQLSTATE ... USING ...` has no format string.
        return Ok(Stmt::Raise(Box::new(self.parse_raise_using(
          level,
          sqlstate,
          format,
          Vec::new(),
          true,
        )?)));
      }
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::Raise(Box::new(RaiseAst {
        level,
        rethrow: false,
        sqlstate,
        format,
        arg_li: Vec::new(),
        option_li: Vec::new(),
      })));
    }
    if !self.cursor.is_word("using") && self.cursor.tag() != Tag::Semicolon {
      format = Some(self.parse_expr()?);
    }
    let mut arg_li = Vec::new();
    while self.cursor.eat_tag(Tag::Comma)? {
      arg_li.push(self.parse_expr()?);
    }
    let using = self.cursor.eat_word("using")?;
    Ok(Stmt::Raise(Box::new(self.parse_raise_using(
      level, sqlstate, format, arg_li, using,
    )?)))
  }

  pub(super) fn parse_raise_using(
    &mut self,
    level: RaiseLevel,
    sqlstate: Option<String>,
    format: Option<ExprAst>,
    arg_li: Vec<ExprAst>,
    using: bool,
  ) -> Result<RaiseAst> {
    let mut option_li = Vec::new();
    if using {
      loop {
        let option = self.parse_raise_option()?;
        self.cursor.expect_tag(Tag::Eq)?;
        let expr = self.parse_expr()?;
        option_li.push((option, expr));
        if !self.cursor.eat_tag(Tag::Comma)? {
          break;
        }
      }
    }
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(RaiseAst {
      level,
      rethrow: false,
      sqlstate,
      format,
      arg_li,
      option_li,
    })
  }

  pub(super) fn parse_raise_option(&mut self) -> Result<RaiseOption> {
    let name = self.cursor.expect_ident()?.to_ascii_lowercase();
    Ok(match name.as_str() {
      "message" => RaiseOption::Message,
      "detail" => RaiseOption::Detail,
      "hint" => RaiseOption::Hint,
      "errcode" => RaiseOption::Errcode,
      "column" => RaiseOption::Column,
      "constraint" => RaiseOption::Constraint,
      "datatype" => RaiseOption::Datatype,
      "table" => RaiseOption::Table,
      "schema" => RaiseOption::Schema,
      _ => return Err(self.cursor.syntax("unknown RAISE USING option")),
    })
  }

  pub(super) fn parse_execute(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("execute")?;
    let sql = self.parse_expr()?;
    let into = if self.cursor.eat_word("into")? {
      Some(self.parse_into_rest()?)
    } else {
      None
    };
    let using_li = self.parse_using_opt()?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Execute {
      sql: Box::new(sql),
      into,
      using_li,
    })
  }

  pub(super) fn parse_using_opt(&mut self) -> Result<Vec<ExprAst>> {
    let mut using_li = Vec::new();
    if !self.cursor.eat_word("using")? {
      return Ok(using_li);
    }
    loop {
      using_li.push(self.parse_expr()?);
      if self.cursor.eat_word("as")? {
        let _ = self.cursor.expect_ident()?;
      }
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(using_li)
  }

  pub(super) fn parse_get_diag(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("get")?;
    let stacked = if self.cursor.eat_word("stacked")? {
      true
    } else {
      let _ = self.cursor.eat_word("current")?;
      false
    };
    self.cursor.expect_word("diagnostics")?;
    let mut assign_li = Vec::new();
    loop {
      let target = self.parse_target()?;
      self.cursor.expect_tag(Tag::Eq)?;
      let item = self.parse_diag_item()?;
      assign_li.push((target, item));
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::GetDiag { stacked, assign_li })
  }

  pub(super) fn parse_diag_item(&mut self) -> Result<DiagItem> {
    let name = self.cursor.expect_ident()?.to_ascii_uppercase();
    Ok(match name.as_str() {
      "RETURNED_SQLSTATE" => DiagItem::ReturnedSqlstate,
      "MESSAGE_TEXT" => DiagItem::MessageText,
      "PG_EXCEPTION_DETAIL" => DiagItem::ExceptionDetail,
      "PG_EXCEPTION_HINT" => DiagItem::ExceptionHint,
      "PG_EXCEPTION_CONTEXT" => DiagItem::ExceptionContext,
      "COLUMN_NAME" => DiagItem::ColumnName,
      "CONSTRAINT_NAME" => DiagItem::ConstraintName,
      "PG_DATATYPE_NAME" => DiagItem::DatatypeName,
      "TABLE_NAME" => DiagItem::TableName,
      "SCHEMA_NAME" => DiagItem::SchemaName,
      "ROW_COUNT" => DiagItem::RowCount,
      _ => return Err(self.cursor.syntax("unknown diagnostics item")),
    })
  }

  pub(super) fn parse_perform(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("perform")?;
    let mut stmt = self.collect_sql_until(&[])?;
    // `PERFORM expr` executes the expression as `SELECT expr`.
    stmt.piece_li.insert(0, SqlPiece::Raw("SELECT".to_owned()));
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Perform(Box::new(QueryAst { stmt, sql: None })))
  }

  pub(super) fn parse_txn(&mut self, commit: bool) -> Result<Stmt> {
    if commit {
      self.cursor.expect_word("commit")?;
    } else {
      self.cursor.expect_word("rollback")?;
    }
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(if commit { Stmt::Commit } else { Stmt::Rollback })
  }

  pub(super) fn parse_assign_or_sql(&mut self) -> Result<Stmt> {
    if self.cursor.word().is_some_and(|word| {
      SQL_STARTER
        .iter()
        .any(|item| word.eq_ignore_ascii_case(item))
    }) {
      let stmt = self.collect_sql_until(&[])?;
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::Sql(Box::new(stmt)));
    }
    let target = self.parse_target()?;
    if !self.cursor.eat_tag(Tag::ColonEquals)? && !self.cursor.eat_tag(Tag::Eq)? {
      return Err(self.cursor.syntax("expected := in assignment"));
    }
    let expr = self.parse_expr()?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Assign {
      target: Box::new(target),
      expr: Box::new(expr),
    })
  }

  pub(super) fn parse_target(&mut self) -> Result<Target> {
    let base = self.cursor.expect_ident()?;
    if self.cursor.eat_tag(Tag::Dot)? {
      let field = self.cursor.expect_ident()?;
      return Ok(Target::Field { base, field });
    }
    if self.cursor.eat_tag(Tag::LBracket)? {
      let index = self.parse_expr()?;
      self.cursor.expect_tag(Tag::RBracket)?;
      return Ok(Target::Index { base, index });
    }
    Ok(Target::Var(base))
  }

  pub(super) fn parse_into_rest(&mut self) -> Result<IntoAst> {
    let strict = self.cursor.eat_word("strict")?;
    let mut target_li = Vec::new();
    loop {
      target_li.push(self.parse_target()?);
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(IntoAst { target_li, strict })
  }
}
