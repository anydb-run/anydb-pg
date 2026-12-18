//! Org, replication and `EXPLAIN` binding.

use anydb_base::SqlType;
use anydb_pg_parser::{
  AlterObject, AlterStmt, AstArena, CopyValue, CreateObject, CreateStmt, DropKind, DropStmt,
  ExplainStmt, Node, NodeId, NodeList, Stmt, StmtId, TruncateStmt,
};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{DdlKind, DdlNode, ExplainNode, PlanId, PlanNode},
};

use super::{Binder, OutCol, ResolvedRelation, name_text};

impl<C: CatalogView> Binder<'_, C> {
  #[inline(never)]
  pub(crate) fn bind_create(
    &mut self,
    arena: &AstArena<'_>,
    create: &CreateStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let (kind, name, relation_name_li) = match &create.object {
      CreateObject::Org(def) => (
        DdlKind::CreateOrg,
        name_text(arena, def.name).join("."),
        Vec::new(),
      ),
      CreateObject::Publication(def) => {
        let relation_name_li = self.validate_publication(arena, def.table_li, def.schema_li)?;
        (
          DdlKind::CreatePublication,
          name_text(arena, def.name).join("."),
          relation_name_li,
        )
      }
      CreateObject::Subscription(def) => (
        DdlKind::CreateSubscription,
        name_text(arena, def.name).join("."),
        Vec::new(),
      ),
      CreateObject::Extension(def) => (
        DdlKind::CreateExtension,
        name_text(arena, def.name).join("."),
        Vec::new(),
      ),
      CreateObject::Table(def) => {
        self.reject_virtual_target(arena, def.name, "cannot create a table in a system schema")?;
        return Err(Error::Unsupported("CREATE TABLE"));
      }
      CreateObject::Index(def) => {
        self.reject_virtual_target(arena, def.table, "cannot index a system or billing view")?;
        return Err(Error::Unsupported("CREATE INDEX"));
      }
      _ => return Err(Error::Unsupported("CREATE statement family")),
    };
    self.ddl(kind, &name, relation_name_li)
  }

  #[inline(never)]
  pub(crate) fn bind_alter(
    &mut self,
    arena: &AstArena<'_>,
    alter: &AlterStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let (kind, name_li, relation_name_li) = match &alter.object {
      AlterObject::Org(def) => (DdlKind::AlterOrg, name_text(arena, def.name), Vec::new()),
      AlterObject::Publication(def) => {
        let relation_name_li = self.validate_publication(arena, def.table_li, def.schema_li)?;
        (
          DdlKind::AlterPublication,
          name_text(arena, def.name),
          relation_name_li,
        )
      }
      AlterObject::Subscription(def) => (
        DdlKind::AlterSubscription,
        name_text(arena, def.name),
        Vec::new(),
      ),
      AlterObject::Extension(def) => (
        DdlKind::AlterExtension,
        name_text(arena, def.name),
        Vec::new(),
      ),
      AlterObject::Table(def)
      | AlterObject::Index(def)
      | AlterObject::View(def)
      | AlterObject::Sequence(def)
      | AlterObject::Type(def) => {
        let name_li = name_text(arena, def.name);
        self.reject_virtual_target_list(
          arena,
          name_li.clone(),
          "cannot alter a system or billing view",
        )?;
        return Err(Error::Unsupported("ALTER relation"));
      }
      _ => return Err(Error::Unsupported("ALTER statement family")),
    };
    let name = name_li.join(".");
    self.ddl(kind, &name, relation_name_li)
  }

  #[inline(never)]
  pub(crate) fn bind_drop(
    &mut self,
    arena: &AstArena<'_>,
    drop: &DropStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let kind = match drop.kind {
      DropKind::Org => DdlKind::DropOrg,
      DropKind::Publication => DdlKind::DropPublication,
      DropKind::Subscription => DdlKind::DropSubscription,
      DropKind::Extension => DdlKind::DropExtension,
      _ => {
        for &node_id in arena.list_slice(drop.name_li) {
          let Some(part_li) = relation_name_part_li(arena, node_id) else {
            continue;
          };
          self.reject_virtual_target_list(
            arena,
            part_li,
            "cannot drop a system or billing view",
          )?;
        }
        return Err(Error::Unsupported("DROP statement family"));
      }
    };
    let name = name_text(arena, drop.name_li).join(".");
    self.ddl(kind, &name, Vec::new())
  }

  /// Binds `TRUNCATE`, rejecting every system and billing view first.
  #[inline(never)]
  pub(crate) fn bind_truncate(
    &mut self,
    arena: &AstArena<'_>,
    truncate: &TruncateStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    for &node_id in arena.list_slice(truncate.table_li) {
      let name_li = match arena.node(node_id) {
        Node::Name { part_li, .. } => *part_li,
        Node::Ident(_) => continue,
        _ => continue,
      };
      self.reject_virtual_target_list(
        arena,
        name_text(arena, name_li),
        "cannot truncate a system or billing view",
      )?;
    }
    Err(Error::Unsupported("TRUNCATE"))
  }

  /// Rejects a single name that resolves to a virtual relation.
  fn reject_virtual_target(
    &self,
    arena: &AstArena<'_>,
    name_li: NodeList,
    reason: &'static str,
  ) -> Result<()> {
    self.reject_virtual_target_list(arena, name_text(arena, name_li), reason)
  }

  /// Rejects the first name of `part_li` that resolves to a virtual relation.
  fn reject_virtual_target_list(
    &self,
    _arena: &AstArena<'_>,
    part_li: Vec<&str>,
    reason: &'static str,
  ) -> Result<()> {
    if part_li.is_empty() {
      return Ok(());
    }
    let Ok(relation) = self.resolve_relation(&part_li) else {
      return Ok(());
    };
    match self.relation_of(&relation)? {
      ResolvedRelation::Virtual(table) => Err(Error::InsufficientPrivilege(Box::new(
        anydb_plan::InsufficientPrivilegeError {
          relation: table.meta.name.clone(),
          reason,
        },
      ))),
      ResolvedRelation::Table(_) | ResolvedRelation::View(_) => Ok(()),
    }
  }

  fn ddl(
    &mut self,
    kind: DdlKind,
    name: &str,
    relation_name_li: Vec<String>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let plan = self.make_node(PlanNode::Ddl(Box::new(DdlNode {
      kind,
      name: Box::from(name),
      relation_name_li: relation_name_li.into_iter().map(Box::<str>::from).collect(),
    })))?;
    Ok((plan, Vec::new()))
  }

  /// Validates every table listed by a publication or `ALTER PUBLICATION`.
  fn validate_publication(
    &self,
    arena: &AstArena<'_>,
    table_li: NodeList,
    schema_li: NodeList,
  ) -> Result<Vec<String>> {
    let mut relation_name_li = Vec::new();
    for &node_id in arena.list_slice(table_li) {
      let Node::PublicationTable(table) = arena.node(node_id) else {
        continue;
      };
      let part_li = name_text(arena, table.table);
      self.resolve_relation(&part_li)?;
      relation_name_li.push(part_li.join("."));
    }
    for &node_id in arena.list_slice(schema_li) {
      let Node::Ident(ident) = arena.node(node_id) else {
        continue;
      };
      if self
        .catalog
        .schema_by_name(self.context().db_id, ident.as_str())
        .is_none()
      {
        return Err(Error::UndefinedSchema {
          schema: String::from(ident.as_str()).into(),
        });
      }
    }
    Ok(relation_name_li)
  }

  #[inline(never)]
  pub(crate) fn bind_explain(
    &mut self,
    arena: &AstArena<'_>,
    explain: &ExplainStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let input = self.bind_inner_stmt(arena, explain.query)?;
    let mut option_li = Vec::new();
    for &node_id in arena.list_slice(explain.option_li) {
      let Node::ExplainOption(option) = arena.node(node_id) else {
        continue;
      };
      let value = option
        .value
        .as_ref()
        .map(copy_value_text)
        .unwrap_or_else(|| String::from("true"));
      option_li.push((
        Box::<str>::from(option.name.as_str()),
        Box::<str>::from(value),
      ));
    }
    let plan = self.make_node(PlanNode::Explain(Box::new(ExplainNode {
      input,
      option_li,
    })))?;
    let name_id = self.make_name("QUERY PLAN")?;
    Ok((
      plan,
      vec![OutCol {
        name_id,
        sql_type: SqlType::Text,
        typmod: -1,
        nullable: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      }],
    ))
  }

  fn bind_inner_stmt(&mut self, arena: &AstArena<'_>, stmt_id: StmtId) -> Result<PlanId> {
    match arena.stmt(stmt_id) {
      Stmt::Select(select) => Ok(self.bind_select_stmt(arena, select, true)?.plan),
      Stmt::Insert(insert) => Ok(self.bind_insert(arena, insert)?.0),
      Stmt::Update(update) => Ok(self.bind_update(arena, update)?.0),
      Stmt::Delete(delete) => Ok(self.bind_delete(arena, delete)?.0),
      _ => Err(Error::Unsupported("EXPLAIN statement family")),
    }
  }
}

/// Extracts the name parts of one `DROP` target node.
fn relation_name_part_li<'p>(arena: &'p AstArena<'_>, node_id: NodeId) -> Option<Vec<&'p str>> {
  match arena.node(node_id) {
    Node::Name { part_li, .. } => Some(name_text(arena, *part_li)),
    Node::Ident(ident) => Some(vec![ident.as_str()]),
    _ => None,
  }
}

fn copy_value_text(value: &CopyValue<'_>) -> String {
  match value {
    CopyValue::Name(ident) => String::from(ident.as_str()),
    CopyValue::String(text) => String::from(text.as_str()),
    CopyValue::Number(text) => String::from(*text),
    CopyValue::Bool(value) => String::from(if *value { "true" } else { "false" }),
    CopyValue::Column(_) => String::new(),
  }
}
