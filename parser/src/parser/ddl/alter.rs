//! ALTER and DROP statements.

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  AlterAction, AlterActionDetail, AlterActionKind, AlterDefaultPrivileges, AlterExtensionAction,
  AlterExtensionDef, AlterObject, AlterStmt, AlterTable, AlterTrigger, AlterTriggerAction,
  DatabaseDef, DefaultPrivilegeObject, DropBehavior, DropKind, DropStmt, EnumAnchor, ExprAstId,
  FunctionDef, GenericDef, Ident, Node, NodeId, NodeList, ReassignOwnedStmt, RlsToggle, RoleDef,
  SchemaDef, Stmt, StmtId, TriggerEnable, TriggerTarget,
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

/// Kind, name, definition and structured detail of one parsed action branch.
type AlterActionParts = (AlterActionKind, NodeList, Option<NodeId>, AlterActionDetail);

mod drop_stmt;
mod sequence;
mod table;

impl<'a> Parser<'a> {
  /// Parses `ALTER`.
  pub(crate) fn parse_alter_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::ALTER)?;
    let mut if_exists = false;
    let object = if self.is_soft_kw(word::ORG) {
      let (org, flag) = self.parse_alter_org()?;
      if_exists = flag;
      AlterObject::Org(org)
    } else {
      match self.current_keyword() {
        word::DATABASE => AlterObject::Database(self.parse_alter_database()?),
        word::EXTENSION => AlterObject::Extension(self.parse_alter_extension()?),
        word::SCHEMA => AlterObject::Schema(self.parse_alter_schema()?),
        word::TABLE => {
          let (table, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::Table(table)
        }
        word::INDEX => {
          let (index, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::Index(index)
        }
        word::VIEW | word::MATERIALIZED => {
          self.eat_word(word::MATERIALIZED)?;
          let (view, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::View(view)
        }
        word::SEQUENCE => {
          let (sequence, flag) = self.parse_alter_sequence()?;
          if_exists = flag;
          AlterObject::Sequence(sequence)
        }
        word::TYPE | word::DOMAIN => {
          let (ty, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::Type(ty)
        }
        word::ROLE | word::USER => AlterObject::Role(self.parse_alter_role()?),
        word::POLICY => {
          let policy = self.parse_create_policy()?;
          self.skip_statement_tail()?;
          AlterObject::Policy(policy)
        }
        word::TRIGGER => AlterObject::Trigger(self.parse_alter_trigger()?),
        word::FUNCTION | word::PROCEDURE | word::ROUTINE | word::AGGREGATE => {
          AlterObject::Function(self.parse_alter_function()?)
        }
        word::PUBLICATION => AlterObject::Publication(self.parse_alter_publication()?),
        word::SUBSCRIPTION => AlterObject::Subscription(self.parse_alter_subscription()?),
        word::DEFAULT => AlterObject::DefaultPrivileges(self.parse_alter_default_privileges()?),
        _ => {
          let kind = self.collect_kind_word_li()?;
          self.skip_statement_tail()?;
          AlterObject::Generic(GenericDef {
            kind,
            span: self.span_from(start),
          })
        }
      }
    };
    Ok(self.arena.push_stmt(Stmt::Alter(Box::new(AlterStmt {
      object,
      if_exists,
      span: self.span_from(start),
    }))))
  }

  /// Parses `ALTER TRIGGER name ON relation { RENAME TO new_name | ... }`.
  fn parse_alter_trigger(&mut self) -> Result<AlterTrigger> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    self.expect_kw(word::ON)?;
    let table = self.parse_name()?;
    let action = if self.eat_word(word::RENAME)? {
      self.expect_kw(word::TO)?;
      AlterTriggerAction::Rename(self.parse_name_any()?)
    } else {
      self.skip_statement_tail()?;
      AlterTriggerAction::Generic
    };
    Ok(AlterTrigger {
      name,
      table,
      action,
      span: self.span_from(start),
    })
  }

  /// Parses `ALTER EXTENSION name { UPDATE [TO ver] | SET SCHEMA s | ... }`.
  fn parse_alter_extension(&mut self) -> Result<AlterExtensionDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    let action = if self.eat_word(word::UPDATE)? {
      let ver = if self.eat_kw(word::TO)? {
        Some(self.parse_expr()?)
      } else {
        None
      };
      AlterExtensionAction::Update(ver)
    } else if self.eat_kw(word::SET)? && self.eat_kw(word::SCHEMA)? {
      AlterExtensionAction::SetSchema(self.parse_name_any()?)
    } else {
      self.skip_statement_tail()?;
      AlterExtensionAction::Generic
    };
    Ok(AlterExtensionDef {
      name,
      action,
      span: self.span_from(start),
    })
  }

  /// Parses the body of `ALTER DATABASE`.
  fn parse_alter_database(&mut self) -> Result<DatabaseDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    self.eat_word(word::WITH)?;
    let mut option_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut owner = None;
    while !self.at_stmt_end() {
      if self.is_kw(word::OWNER) && self.peek_is_word(word::TO)? {
        self.bump()?;
        self.bump()?;
        owner = Some(self.parse_name_any()?);
      } else if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        option_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    Ok(DatabaseDef {
      name,
      option_li: self.arena.push_list(option_li),
      owner,
      span: self.span_from(start),
    })
  }

  /// Parses the body of `ALTER SCHEMA`.
  fn parse_alter_schema(&mut self) -> Result<SchemaDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    let owner = if self.is_kw(word::OWNER) && self.peek_is_word(word::TO)? {
      self.bump()?;
      self.bump()?;
      Some(self.parse_name_any()?)
    } else {
      self.skip_statement_tail()?;
      None
    };
    Ok(SchemaDef {
      name,
      if_not_exists: false,
      authorization: NodeList::EMPTY,
      owner,
      span: self.span_from(start),
    })
  }

  /// Parses the body of `ALTER ROLE`.
  fn parse_alter_role(&mut self) -> Result<RoleDef> {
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

  /// Parses the body of `ALTER FUNCTION`.
  fn parse_alter_function(&mut self) -> Result<FunctionDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name()?;
    let mut arg_li = NodeList::EMPTY;
    let mut arg_list_present = false;
    if self.tag() == Tag::LParen {
      arg_list_present = true;
      self.bump()?;
      arg_li = self.parse_routine_arg_li()?;
    }
    let mut owner = None;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while !self.at_stmt_end() {
      if self.is_kw(word::OWNER) && self.peek_is_word(word::TO)? {
        self.bump()?;
        self.bump()?;
        owner = Some(self.parse_name_any()?);
      } else if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        option_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    Ok(FunctionDef {
      or_replace: false,
      name,
      arg_li,
      arg_list_present,
      owner,
      return_type: None,
      returns_set: false,
      language: NodeList::EMPTY,
      body: None,
      link_symbol: None,
      strict: false,
      security_definer: false,
      volatility: 2,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }
}
