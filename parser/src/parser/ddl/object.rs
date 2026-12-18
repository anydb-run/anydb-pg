//! Views, sequences, types, roles, policies, triggers and functions.

use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  FunctionArg, FunctionDef, Ident, Node, NodeId, NodeList, PolicyDef, RoleDef, SequenceDef,
  SequenceOwner, SequenceSpec, TriggerDef, TriggerTiming, TypeDef, TypeDefKind, ViewDef,
  error::{ErrorKind, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

mod function;

impl<'a> Parser<'a> {
  /// Parses `CREATE [MATERIALIZED] VIEW` after the keyword.
  pub(super) fn parse_create_view(&mut self, materialized: bool) -> Result<ViewDef> {
    let start = self.cur.span.start();
    self.expect_word(word::VIEW)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let column_li = self.parse_paren_name_li()?;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.eat_word(word::USING)? {
        let _ = self.parse_name_any()?;
      } else if self.eat_word(word::WITH)? {
        if self.tag() == Tag::LParen {
          option_li.extend(self.parse_paren_option_li()?);
        }
      } else if self.eat_word(word::TABLESPACE)? {
        let _ = self.parse_name_any()?;
      } else {
        break;
      }
    }
    self.expect_kw(word::AS)?;
    let query = Some(self.parse_stmt()?);
    let mut with_data = None;
    if self.eat_word(word::WITH)? {
      if self.eat_word(word::NO)? {
        self.expect_word(word::DATA)?;
        with_data = Some(false);
      } else if self.eat_word(word::DATA)? {
        with_data = Some(true);
      } else {
        self.eat_word(word::CASCADED)?;
        self.eat_word(word::LOCAL)?;
        self.expect_word(word::CHECK)?;
        let _ = self.eat_word(word::OPTION)?;
      }
    }
    Ok(ViewDef {
      name,
      if_not_exists,
      column_li,
      materialized,
      query,
      with_data,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE SEQUENCE`.
  pub(super) fn parse_create_sequence(&mut self) -> Result<SequenceDef> {
    let start = self.cur.span.start();
    self.expect_word(word::SEQUENCE)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let spec = self.parse_sequence_spec()?;
    let option_li = self.parse_tolerant_word_li()?;
    Ok(SequenceDef {
      name,
      if_not_exists,
      option_li,
      spec,
      span: self.span_from(start),
    })
  }

  /// Parses the modelled `CREATE SEQUENCE` options.
  ///
  /// Unknown option words stop the structured pass so the caller keeps their
  /// verbatim text in `option_li`.
  fn parse_sequence_spec(&mut self) -> Result<SequenceSpec> {
    let mut spec = SequenceSpec::default();
    loop {
      if self.eat_kw(word::AS)? {
        spec.data_type = Some(self.parse_type_name()?);
      } else if self.eat_kw(word::INCREMENT)? {
        let _ = self.eat_kw(word::BY)?;
        spec.increment = Some(self.parse_expr()?);
      } else if self.eat_kw(word::MINVALUE)? {
        spec.min_value = Some(self.parse_expr()?);
      } else if self.eat_kw(word::MAXVALUE)? {
        spec.max_value = Some(self.parse_expr()?);
      } else if self.eat_kw(word::START)? {
        let _ = self.eat_kw(word::WITH)?;
        spec.start = Some(self.parse_expr()?);
      } else if self.eat_kw(word::CACHE)? {
        spec.cache = Some(self.parse_expr()?);
      } else if self.eat_kw(word::CYCLE)? {
        spec.cycle = Some(true);
      } else if self.eat_kw(word::OWNED)? {
        self.expect_kw(word::BY)?;
        if self.eat_kw(word::NONE)? {
          spec.owned_by = Some(SequenceOwner::NoOwner);
        } else {
          spec.owned_by = Some(SequenceOwner::Column(self.parse_name_any()?));
        }
      } else if self.is_kw(word::NO) {
        let no_kw = self.peek_keyword_text()?;
        let handled = match no_kw {
          Some(text) if text == word::MINVALUE => {
            self.bump()?;
            self.bump()?;
            spec.no_min_value = true;
            true
          }
          Some(text) if text == word::MAXVALUE => {
            self.bump()?;
            self.bump()?;
            spec.no_max_value = true;
            true
          }
          Some(text) if text == word::CYCLE => {
            self.bump()?;
            self.bump()?;
            spec.cycle = Some(false);
            true
          }
          _ => false,
        };
        if !handled {
          break;
        }
      } else {
        break;
      }
    }
    Ok(spec)
  }

  /// Keyword spelling of the lookahead token, without consuming it.
  fn peek_keyword_text(&mut self) -> Result<Option<&'static str>> {
    Ok(match &self.peek()?.kind {
      TokenKind::Keyword { text, .. } => Some(text),
      _ => None,
    })
  }

  /// Parses `CREATE TYPE`.
  pub(super) fn parse_create_type(&mut self) -> Result<TypeDef> {
    let start = self.cur.span.start();
    self.expect_word(word::TYPE)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let kind = if self.eat_word(word::AS)? {
      if self.eat_word(word::ENUM)? {
        self.expect_tag(Tag::LParen)?;
        if !self.eat_tag(Tag::RParen)? {
          loop {
            let label = self.parse_literal()?;
            element_li.push(label.node());
            if !self.eat_tag(Tag::Comma)? {
              break;
            }
          }
          self.expect_tag(Tag::RParen)?;
        }
        TypeDefKind::Enum
      } else if self.eat_word(word::RANGE)? {
        self.skip_balanced_paren()?;
        TypeDefKind::Range
      } else if self.tag() == Tag::LParen {
        self.bump()?;
        if !self.eat_tag(Tag::RParen)? {
          loop {
            element_li.push(self.parse_column_def()?);
            if !self.eat_tag(Tag::Comma)? {
              break;
            }
          }
          self.expect_tag(Tag::RParen)?;
        }
        TypeDefKind::Composite
      } else {
        self.skip_statement_tail()?;
        TypeDefKind::Generic
      }
    } else if self.tag() == Tag::LParen {
      self.skip_balanced_paren()?;
      TypeDefKind::Generic
    } else {
      TypeDefKind::Shell
    };
    Ok(TypeDef {
      name,
      if_not_exists,
      kind,
      base_type: None,
      element_li: self.arena.push_list(element_li),
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE DOMAIN`.
  pub(super) fn parse_create_domain(&mut self) -> Result<TypeDef> {
    let start = self.cur.span.start();
    self.expect_word(word::DOMAIN)?;
    let name = self.parse_name()?;
    self.eat_word(word::AS)?;
    let base_type = Some(self.parse_type_name()?);
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end() {
      let constraint_start = self.cur.span.start();
      let constraint = self.parse_column_constraint()?;
      element_li.push(self.arena.push(Node::Constraint {
        node: constraint,
        span: self.span_from(constraint_start),
      }));
    }
    Ok(TypeDef {
      name,
      if_not_exists: false,
      kind: TypeDefKind::Domain,
      base_type,
      element_li: self.arena.push_list(element_li),
      option_li: NodeList::EMPTY,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE ROLE` or `CREATE USER` after the keyword.
  pub(super) fn parse_create_role(&mut self) -> Result<RoleDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    self.eat_word(word::WITH)?;
    let option_li = self.parse_tolerant_word_li()?;
    Ok(RoleDef {
      name,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE POLICY`.
  pub(super) fn parse_create_policy(&mut self) -> Result<PolicyDef> {
    let start = self.cur.span.start();
    self.expect_word(word::POLICY)?;
    let name = self.parse_name_any()?;
    self.expect_kw(word::ON)?;
    let table = self.parse_name()?;
    let mut permissive = None;
    let mut command = None;
    let mut role_li = NodeList::EMPTY;
    let mut using = None;
    let mut check = None;
    loop {
      if self.eat_word(word::AS)? {
        if self.eat_word(word::PERMISSIVE)? {
          permissive = Some(true);
        } else {
          self.expect_word(word::RESTRICTIVE)?;
          permissive = Some(false);
        }
      } else if self.eat_kw(word::FOR)? {
        command = Some(if self.eat_kw(word::ALL)? {
          PolicyCommand::All
        } else if self.eat_kw(word::SELECT)? {
          PolicyCommand::Select
        } else if self.eat_kw(word::INSERT)? {
          PolicyCommand::Insert
        } else if self.eat_kw(word::UPDATE)? {
          PolicyCommand::Update
        } else {
          self.expect_kw(word::DELETE)?;
          PolicyCommand::Delete
        });
      } else if self.eat_kw(word::TO)? {
        role_li = self.parse_name_node_li()?;
      } else if self.eat_word(word::USING)? {
        self.expect_tag(Tag::LParen)?;
        using = Some(self.parse_expr()?);
        self.expect_tag(Tag::RParen)?;
      } else if self.is_kw(word::WITH) {
        self.bump()?;
        self.expect_word(word::CHECK)?;
        self.expect_tag(Tag::LParen)?;
        check = Some(self.parse_expr()?);
        self.expect_tag(Tag::RParen)?;
      } else {
        break;
      }
    }
    Ok(PolicyDef {
      name,
      table,
      permissive,
      command,
      role_li,
      using,
      check,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE [OR REPLACE] [CONSTRAINT] TRIGGER`.
  pub(super) fn parse_create_trigger(&mut self, or_replace: bool) -> Result<TriggerDef> {
    let start = self.cur.span.start();
    let is_constraint = self.eat_kw(word::CONSTRAINT)?;
    self.expect_word(word::TRIGGER)?;
    let name = self.parse_name_any()?;
    let timing = if self.eat_kw(word::BEFORE)? {
      Some(TriggerTiming::Before)
    } else if self.eat_kw(word::AFTER)? {
      Some(TriggerTiming::After)
    } else if self.eat_word(word::INSTEAD)? {
      self.expect_kw(word::OF)?;
      Some(TriggerTiming::InsteadOf)
    } else {
      None
    };
    let mut event_li: SmallVec<[NodeId; 6]> = SmallVec::new();
    let mut update_col_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let event = if self.eat_kw(word::INSERT)? {
        self.push_word_ident(word::INSERT)
      } else if self.eat_kw(word::UPDATE)? {
        let node = self.push_word_ident(word::UPDATE);
        if self.eat_kw(word::OF)? {
          let cols = self.parse_column_name_li()?;
          update_col_li.extend_from_slice(self.arena.list_slice(cols));
        }
        node
      } else if self.eat_kw(word::DELETE)? {
        self.push_word_ident(word::DELETE)
      } else if self.eat_word(word::TRUNCATE)? {
        self.push_word_ident(word::TRUNCATE)
      } else {
        break;
      };
      event_li.push(event);
      if !self.eat_kw(word::OR)? {
        break;
      }
    }
    self.expect_kw(word::ON)?;
    let table = self.parse_name()?;
    let mut for_each_row = false;
    let mut when = None;
    let mut referencing_old = None;
    let mut referencing_new = None;
    let mut referencing_has_row = false;
    let mut from_table = None;
    let mut deferrable = None;
    let mut initially_deferred = None;
    loop {
      if self.eat_kw(word::FOR)? {
        self.eat_word(word::EACH)?;
        if self.eat_kw(word::ROW)? {
          for_each_row = true;
        } else {
          self.expect_word(word::STATEMENT)?;
        }
      } else if self.eat_kw(word::WHEN)? {
        self.expect_tag(Tag::LParen)?;
        when = Some(self.parse_expr()?);
        self.expect_tag(Tag::RParen)?;
      } else if self.eat_word(word::REFERENCING)? {
        let mut parsed_any = false;
        loop {
          let is_old = if self.eat_word(word::OLD)? {
            true
          } else if self.eat_word(word::NEW)? {
            false
          } else {
            break;
          };
          parsed_any = true;
          let is_row = if self.eat_word(word::ROW)? {
            true
          } else {
            self.expect_kw(word::TABLE)?;
            false
          };
          let _ = self.eat_kw(word::AS)?;
          let alias = self.parse_ident()?;
          let alias_id = self.arena.push_ident(alias);
          if is_row {
            referencing_has_row = true;
          }
          if is_old {
            if referencing_old.is_some() {
              return Err(self.unexpected());
            }
            referencing_old = Some(alias_id);
          } else {
            if referencing_new.is_some() {
              return Err(self.unexpected());
            }
            referencing_new = Some(alias_id);
          }
        }
        if !parsed_any {
          return Err(self.unexpected());
        }
      } else if self.eat_word(word::FROM)? {
        from_table = Some(self.parse_name()?);
      } else if self.eat_word(word::DEFERRABLE)? {
        deferrable = Some(true);
      } else if self.eat_kw(word::NOT)? {
        self.expect_word(word::DEFERRABLE)?;
        deferrable = Some(false);
      } else if self.eat_kw(word::INITIALLY)? {
        if self.eat_word(word::DEFERRED)? {
          initially_deferred = Some(true);
        } else {
          self.expect_word(word::IMMEDIATE)?;
          initially_deferred = Some(false);
        }
      } else {
        break;
      }
    }
    self.expect_kw(word::EXECUTE)?;
    if !self.eat_kw(word::FUNCTION)? {
      self.expect_word(word::PROCEDURE)?;
    }
    let function = self.parse_name()?;
    let mut arg_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? && !self.eat_tag(Tag::RParen)? {
      loop {
        arg_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    Ok(TriggerDef {
      or_replace,
      is_constraint,
      name,
      table,
      timing,
      event_li: self.arena.push_list(event_li),
      update_col_li: self.arena.push_list(update_col_li),
      for_each_row,
      referencing_old,
      referencing_new,
      referencing_has_row,
      from_table,
      deferrable,
      initially_deferred,
      function,
      arg_li: self.arena.push_list(arg_li),
      when,
      span: self.span_from(start),
    })
  }
}
