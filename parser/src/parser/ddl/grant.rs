//! Privilege statements: `GRANT` and `REVOKE`.

use smallvec::SmallVec;

use super::Parser;
use crate::{
  DropBehavior, GrantFamily, GrantObject, GrantStmt, Node, NodeId, Privilege, PrivilegeSet, Stmt,
  StmtId, error::Result, keyword::word, token::Tag,
};

impl<'a> Parser<'a> {
  /// Parses `GRANT`/`REVOKE`.
  pub(crate) fn parse_grant_stmt(&mut self, revoke: bool, start: u32) -> Result<StmtId> {
    self.bump()?;
    let mut grant_option = false;
    if revoke && self.eat_word(word::GRANT)? {
      self.expect_kw(word::OPTION)?;
      // `REVOKE GRANT OPTION FOR` differs from a plain REVOKE.
      grant_option = true;
    }
    let _ = self.eat_kw(word::FOR)?;
    let mut privilege_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut privilege_set = PrivilegeSet::default();
    while !self.at_stmt_end()
      && !self.is_kw(word::ON)
      && !self.is_kw(word::TO)
      && !self.is_kw(word::FROM)
    {
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        if let Some(kind) = privilege_kind(ident.as_str()) {
          privilege_set.insert(kind);
        }
        privilege_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    let mut object = None;
    let mut all_in_schema = None;
    let mut object_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if self.eat_kw(word::ON)? {
      let (kind, family) = self.parse_grant_object_kind()?;
      object = Some(kind);
      all_in_schema = family;
      while !self.at_stmt_end() && !self.is_kw(word::TO) && !self.is_kw(word::FROM) {
        if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
          // One object is one possibly schema-qualified name; splitting the
          // parts into separate list entries would turn `s.t` into `s` and `t`.
          let name_start = self.cur.span.start();
          let part_li = self.parse_name()?;
          if kind == GrantObject::Function {
            let arg_li = if self.tag() == Tag::LParen {
              self.bump()?;
              Some(self.parse_routine_arg_li()?)
            } else {
              None
            };
            let span = self.span_from(name_start);
            object_li.push(self.arena.push(Node::RoutineName {
              part_li,
              arg_li,
              span,
            }));
          } else {
            object_li.push(self.arena.push(Node::Name {
              part_li,
              span: self.span_from(name_start),
            }));
          }
        } else {
          self.bump()?;
        }
      }
    }
    if !self.eat_kw(word::TO)? {
      let _ = self.eat_kw(word::FROM)?;
    }
    let mut role_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end() {
      if self.eat_word(word::WITH)? {
        if self.eat_word(word::GRANT)? {
          self.expect_kw(word::OPTION)?;
          grant_option = true;
        }
      } else if self.eat_word(word::GRANTED)? {
        self.eat_word(word::BY)?;
        let _ = self.bump()?;
      } else if self.is_kw(word::CASCADE) || self.is_kw(word::RESTRICT) {
        // Consumed after the loop so `behavior` is recorded.
        break;
      } else if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        role_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    let behavior = if self.eat_word(word::CASCADE)? {
      Some(DropBehavior::Cascade)
    } else if self.eat_word(word::RESTRICT)? {
      Some(DropBehavior::Restrict)
    } else {
      None
    };
    let privilege_li = self.arena.push_list(privilege_li);
    let object_li = self.arena.push_list(object_li);
    let role_li = self.arena.push_list(role_li);
    Ok(self.arena.push_stmt(Stmt::Grant(GrantStmt {
      revoke,
      privilege_li,
      privilege_set,
      object,
      all_in_schema,
      object_li,
      role_li,
      grant_option,
      behavior,
      span: self.span_from(start),
    })))
  }

  /// Parses the object kind after `ON` in `GRANT`.
  ///
  /// Returns the legacy kind (kept as `Generic` for `ALL ... IN SCHEMA`) and
  /// the schema-wide family when the grant covers one.
  fn parse_grant_object_kind(&mut self) -> Result<(GrantObject, Option<GrantFamily>)> {
    let object = match self.current_keyword() {
      word::TABLE => GrantObject::Table,
      word::SCHEMA => GrantObject::Schema,
      word::DATABASE => GrantObject::Database,
      word::SEQUENCE => GrantObject::Sequence,
      word::FUNCTION | word::PROCEDURE | word::ROUTINE => GrantObject::Function,
      word::TYPE => GrantObject::Type,
      word::DOMAIN => GrantObject::Domain,
      word::LANGUAGE => GrantObject::Language,
      _ => GrantObject::Generic,
    };
    let mut all_in_schema = None;
    if !matches!(object, GrantObject::Generic) {
      self.bump()?;
    } else if self.is_kw(word::ALL) {
      self.bump()?;
      all_in_schema = match self.current_keyword() {
        word::TABLES => Some(GrantFamily::Table),
        word::SEQUENCES => Some(GrantFamily::Sequence),
        word::FUNCTIONS => Some(GrantFamily::Function),
        word::ROUTINES => Some(GrantFamily::Routine),
        _ => None,
      };
      self.bump()?;
      self.eat_word(word::IN)?;
      self.eat_word(word::SCHEMA)?;
    }
    Ok((object, all_in_schema))
  }
}

/// Maps one privilege word onto its [`Privilege`] kind.
///
/// `PRIVILEGES` only trails `ALL` and maps to no kind of its own; unknown
/// words are role or object names and stay out of the set.
fn privilege_kind(text: &str) -> Option<Privilege> {
  if text.eq_ignore_ascii_case(word::SELECT) {
    Some(Privilege::Select)
  } else if text.eq_ignore_ascii_case(word::INSERT) {
    Some(Privilege::Insert)
  } else if text.eq_ignore_ascii_case(word::UPDATE) {
    Some(Privilege::Update)
  } else if text.eq_ignore_ascii_case(word::DELETE) {
    Some(Privilege::Delete)
  } else if text.eq_ignore_ascii_case(word::TRUNCATE) {
    Some(Privilege::Truncate)
  } else if text.eq_ignore_ascii_case(word::REFERENCES) {
    Some(Privilege::References)
  } else if text.eq_ignore_ascii_case(word::TRIGGER) {
    Some(Privilege::Trigger)
  } else if text.eq_ignore_ascii_case(word::EXECUTE) {
    Some(Privilege::Execute)
  } else if text.eq_ignore_ascii_case(word::USAGE) {
    Some(Privilege::Usage)
  } else if text.eq_ignore_ascii_case(word::CREATE) {
    Some(Privilege::Create)
  } else if text.eq_ignore_ascii_case(word::CONNECT) {
    Some(Privilege::Connect)
  } else if text.eq_ignore_ascii_case(word::TEMPORARY) || text.eq_ignore_ascii_case(word::TEMP) {
    Some(Privilege::Temporary)
  } else if text.eq_ignore_ascii_case(word::ALL) {
    Some(Privilege::All)
  } else {
    None
  }
}
