//! Publications, subscriptions and their ALTER forms.

use smallvec::SmallVec;

use super::Parser;
use crate::{
  AlterOrg, AlterPublication, AlterSubscription, ExprAstId, Node, NodeId, NodeList, OrgAction,
  PublicationAction, PublicationDef, PublicationTable, SubscriptionAction, SubscriptionDef,
  error::Result, keyword::word, token::Tag,
};

/// Publication objects collected from one `FOR` or `ALTER` action.
#[derive(Default)]
struct PublicationObject {
  /// `TABLE` entries.
  table_li: SmallVec<[NodeId; 4]>,
  /// `TABLES IN SCHEMA` entries.
  schema_li: SmallVec<[NodeId; 4]>,
  /// `EXCEPT (TABLE ...)` entries.
  except_li: SmallVec<[NodeId; 4]>,
  /// Whether `ALL TABLES` was present.
  all_relation: bool,
  /// Whether `ALL SEQUENCES` was present.
  all_sequence: bool,
}

impl<'a> Parser<'a> {
  /// Parses `CREATE PUBLICATION`.
  pub(super) fn parse_create_publication(&mut self) -> Result<PublicationDef> {
    let start = self.cur.span.start();
    self.expect_kw(word::PUBLICATION)?;
    let name = self.parse_name()?;
    let object = if self.eat_kw(word::FOR)? {
      self.parse_publication_object_li()?
    } else {
      PublicationObject::default()
    };
    let option_li = self.parse_with_option_li()?;
    Ok(PublicationDef {
      name,
      all_relation: object.all_relation,
      all_sequence: object.all_sequence,
      table_li: self.arena.push_list(object.table_li),
      schema_li: self.arena.push_list(object.schema_li),
      except_li: self.arena.push_list(object.except_li),
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE SUBSCRIPTION`.
  pub(super) fn parse_create_subscription(&mut self) -> Result<SubscriptionDef> {
    let start = self.cur.span.start();
    self.expect_kw(word::SUBSCRIPTION)?;
    let name = self.parse_name()?;
    self.expect_kw(word::CONNECTION)?;
    let conninfo = Some(self.parse_connection_string()?);
    self.expect_kw(word::PUBLICATION)?;
    let publication_li = self.parse_name_node_li()?;
    let option_li = self.parse_with_option_li()?;
    Ok(SubscriptionDef {
      name,
      conninfo,
      publication_li,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses the single-quoted connection string of a subscription.
  fn parse_connection_string(&mut self) -> Result<ExprAstId> {
    if !matches!(self.tag(), Tag::String) {
      return Err(self.unexpected());
    }
    self.parse_literal()
  }

  /// Parses an optional `WITH (...)` option list.
  fn parse_with_option_li(&mut self) -> Result<NodeList> {
    if self.eat_kw(word::WITH)? && self.tag() == Tag::LParen {
      let option_li = self.parse_paren_option_li()?;
      return Ok(self.arena.push_list(option_li));
    }
    Ok(NodeList::EMPTY)
  }

  /// Parses one comma-separated publication object list.
  ///
  /// Continuation items inherit the kind of the preceding explicit object:
  /// bare names after `TABLES IN SCHEMA` stay schemas, bare names after
  /// `TABLE` stay tables.
  fn parse_publication_object_li(&mut self) -> Result<PublicationObject> {
    let mut object = PublicationObject::default();
    let mut schema_context = false;
    loop {
      if self.is_kw(word::ALL) {
        self.bump()?;
        if self.eat_kw(word::TABLES)? {
          object.all_relation = true;
          if self.eat_kw(word::EXCEPT)? {
            self.expect_tag(Tag::LParen)?;
            loop {
              let _ = self.eat_kw(word::TABLE)?;
              let table = self.parse_publication_table()?;
              object.except_li.push(table);
              if !self.eat_tag(Tag::Comma)? {
                break;
              }
            }
            self.expect_tag(Tag::RParen)?;
          }
        } else {
          self.expect_kw(word::SEQUENCES)?;
          object.all_sequence = true;
        }
        schema_context = false;
      } else if self.is_kw(word::TABLES) && self.peek_is_kw(word::IN)? {
        self.bump()?;
        self.expect_kw(word::IN)?;
        self.expect_kw(word::SCHEMA)?;
        object.schema_li.push(self.parse_publication_schema()?);
        schema_context = true;
      } else if self.is_kw(word::CURRENT_SCHEMA) {
        let start = self.cur.span.start();
        self.bump()?;
        let id = self.push_word_ident(word::CURRENT_SCHEMA);
        let part_li = self.arena.push_list([id]);
        let span = self.span_from(start);
        object
          .schema_li
          .push(self.arena.push(Node::Name { part_li, span }));
        schema_context = true;
      } else {
        let explicit_table = self.eat_kw(word::TABLE)?;
        if !explicit_table && schema_context {
          object.schema_li.push(self.parse_publication_schema()?);
        } else {
          object.table_li.push(self.parse_publication_table()?);
          schema_context = false;
        }
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(object)
  }

  /// Parses one `TABLES IN SCHEMA` name with its optional column list.
  fn parse_publication_schema(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let part_li = self.parse_name_any()?;
    let _ = self.parse_paren_name_li()?;
    Ok(self.arena.push(Node::Name {
      part_li,
      span: self.span_from(start),
    }))
  }

  /// Parses one `TABLE` publication object.
  fn parse_publication_table(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let _ = self.eat_kw(word::ONLY)?;
    let table = if self.tag() == Tag::LParen {
      self.bump()?;
      let name = self.parse_name_any()?;
      self.expect_tag(Tag::RParen)?;
      name
    } else {
      self.parse_name_any()?
    };
    let _ = self.eat_tag(Tag::Star)?;
    let column_li = self.parse_paren_name_li()?;
    let where_clause = if self.eat_kw(word::WHERE)? {
      self.expect_tag(Tag::LParen)?;
      let expr = self.parse_expr()?;
      self.expect_tag(Tag::RParen)?;
      Some(expr)
    } else {
      None
    };
    Ok(self.arena.push(Node::PublicationTable(PublicationTable {
      table,
      column_li,
      where_clause,
      span: self.span_from(start),
    })))
  }

  /// Parses `ALTER ORG`.
  pub(super) fn parse_alter_org(&mut self) -> Result<(AlterOrg, bool)> {
    let start = self.cur.span.start();
    self.bump()?;
    let mut if_exists = false;
    if self.eat_kw(word::IF)? {
      self.expect_kw(word::EXISTS)?;
      if_exists = true;
    }
    let name = self.parse_name_any()?;
    let mut option_li = NodeList::EMPTY;
    let mut new_name = None;
    let action = if self.eat_kw(word::SET)? {
      let li = self.parse_paren_option_li()?;
      option_li = self.arena.push_list(li);
      OrgAction::Set
    } else if self.eat_word(word::RENAME)? {
      self.expect_kw(word::TO)?;
      new_name = Some(self.parse_name_any()?);
      OrgAction::Rename
    } else {
      return Err(self.unexpected());
    };
    Ok((
      AlterOrg {
        name,
        action,
        option_li,
        new_name,
        span: self.span_from(start),
      },
      if_exists,
    ))
  }

  /// Parses `ALTER PUBLICATION`.
  pub(super) fn parse_alter_publication(&mut self) -> Result<AlterPublication> {
    let start = self.cur.span.start();
    self.expect_kw(word::PUBLICATION)?;
    let name = self.parse_name()?;
    let mut object = PublicationObject::default();
    let mut option_li = NodeList::EMPTY;
    let mut owner = None;
    let mut new_name = None;
    let action = if self.eat_kw(word::ADD)? {
      object = self.parse_publication_object_li()?;
      PublicationAction::AddTable
    } else if self.eat_kw(word::SET)? {
      if self.tag() == Tag::LParen {
        let li = self.parse_paren_option_li()?;
        option_li = self.arena.push_list(li);
        PublicationAction::SetOption
      } else {
        object = self.parse_publication_object_li()?;
        PublicationAction::SetTable
      }
    } else if self.eat_kw(word::DROP)? {
      object = self.parse_publication_object_li()?;
      PublicationAction::DropTable
    } else if self.eat_word(word::OWNER)? {
      self.expect_kw(word::TO)?;
      owner = Some(self.parse_name_any()?);
      PublicationAction::Owner
    } else if self.eat_word(word::RENAME)? {
      self.expect_kw(word::TO)?;
      new_name = Some(self.parse_name_any()?);
      PublicationAction::Rename
    } else {
      return Err(self.unexpected());
    };
    Ok(AlterPublication {
      name,
      action,
      all_relation: object.all_relation,
      all_sequence: object.all_sequence,
      table_li: self.arena.push_list(object.table_li),
      schema_li: self.arena.push_list(object.schema_li),
      except_li: self.arena.push_list(object.except_li),
      option_li,
      owner,
      new_name,
      span: self.span_from(start),
    })
  }

  /// Parses `ALTER SUBSCRIPTION`.
  pub(super) fn parse_alter_subscription(&mut self) -> Result<AlterSubscription> {
    let start = self.cur.span.start();
    self.expect_kw(word::SUBSCRIPTION)?;
    let name = self.parse_name()?;
    let mut conninfo = None;
    let mut publication_li = NodeList::EMPTY;
    let mut option_li = NodeList::EMPTY;
    let mut owner = None;
    let mut new_name = None;
    let action = if self.eat_kw(word::CONNECTION)? {
      conninfo = Some(self.parse_connection_string()?);
      SubscriptionAction::Connection
    } else if self.eat_kw(word::SET)? {
      if self.tag() == Tag::LParen {
        let li = self.parse_paren_option_li()?;
        option_li = self.arena.push_list(li);
        SubscriptionAction::SetOption
      } else {
        self.expect_kw(word::PUBLICATION)?;
        publication_li = self.parse_name_node_li()?;
        option_li = self.parse_with_option_li()?;
        SubscriptionAction::SetPublication
      }
    } else if self.eat_kw(word::REFRESH)? {
      self.expect_kw(word::PUBLICATION)?;
      option_li = self.parse_with_option_li()?;
      SubscriptionAction::RefreshPublication
    } else if self.eat_word(word::ENABLE)? {
      SubscriptionAction::Enable
    } else if self.eat_word(word::DISABLE)? {
      SubscriptionAction::Disable
    } else if self.eat_word(word::OWNER)? {
      self.expect_kw(word::TO)?;
      owner = Some(self.parse_name_any()?);
      SubscriptionAction::Owner
    } else if self.eat_word(word::RENAME)? {
      self.expect_kw(word::TO)?;
      new_name = Some(self.parse_name_any()?);
      SubscriptionAction::Rename
    } else {
      return Err(self.unexpected());
    };
    Ok(AlterSubscription {
      name,
      action,
      conninfo,
      publication_li,
      option_li,
      owner,
      new_name,
      span: self.span_from(start),
    })
  }
}
