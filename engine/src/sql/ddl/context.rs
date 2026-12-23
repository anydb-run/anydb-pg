//! DDL statement context, object-name resolution helpers and shared limits.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{parse_util::node_name, prelude::*};
use crate::engine::OrgId;

/// Encoded `(start, end)` key range of one index scope.
pub(super) type KeyPair = (Vec<u8>, Vec<u8>);
/// Schema names created with every database.
pub(super) const SYSTEM_SCHEMA_NAME_LI: [&str; 3] = ["pg_catalog", "information_schema", "anydb"];
/// Splits a parsed object name into its dotted parts.
pub(super) fn node_list_part_li(arena: &AstArena<'_>, node_li: NodeList) -> Vec<String> {
  arena
    .list_slice(node_li)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}

/// Splits one name node into its dotted parts.
#[inline(never)]
pub(super) fn node_id_part_li(arena: &AstArena<'_>, id: NodeId) -> Vec<String> {
  match arena.node(id) {
    Node::Ident(ident) => vec![ident.name.as_str().to_owned()],
    Node::Name { part_li, .. } | Node::RoutineName { part_li, .. } => arena
      .list_slice(*part_li)
      .iter()
      .filter_map(|part| match arena.node(*part) {
        Node::Ident(ident) => Some(ident.name.as_str().to_owned()),
        _ => None,
      })
      .collect(),
    _ => Vec::new(),
  }
}

/// Resolves the schema a new object is created in.
///
/// `schema.name` selects `schema` explicitly; an unqualified name picks the
/// first schema of the effective `search_path`, like PostgreSQL.
#[inline(never)]
pub(super) fn resolve_create_schema<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<(SchemaId, String)> {
  let name = parts
    .last()
    .cloned()
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing object name"))?;
  let dir = engine.catalog.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts
      .get(parts.len() - 2)
      .map(String::as_str)
      .unwrap_or_default();
    // Reserved system schemas can never host user-created objects.
    check_schema_name(schema_name)?;
    let schema = dir
      .schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_name,
      )
      .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema_name}\" does not exist")))?;
    return Ok((schema.schema_id, name));
  }
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.principal_name.as_ref()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      candidate,
    ) {
      return Ok((schema.schema_id, name));
    }
  }
  Err(pg_error(
    "3F000",
    String::from("no schema has been selected to create in"),
  ))
}

/// Resolves an existing object through `search_path`.
#[inline(never)]
pub(crate) fn resolve_object_schema<B: KvStore + Clone + 'static, F>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
  exists: F,
) -> Option<(SchemaId, String)>
where
  F: Fn(SchemaId, &str) -> bool,
{
  let name = parts.last()?.clone();
  let dir = engine.catalog.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts.get(parts.len() - 2)?;
    let schema = dir.schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_name,
    )?;
    return exists(schema.schema_id, &name).then_some((schema.schema_id, name));
  }
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.principal_name.as_ref()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      candidate,
    ) && exists(schema.schema_id, &name)
    {
      return Some((schema.schema_id, name));
    }
  }
  None
}

/// Resolves one user-defined enum type name to its `pg_type.oid`.
#[inline(never)]
pub(super) fn enum_oid_of<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[&str],
  search_li: &[String],
) -> Option<u32> {
  let name = parts.last()?;
  let dir = engine.catalog.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts.get(parts.len() - 2)?;
    let schema = dir.schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_name,
    )?;
    return dir
      .enum_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema.schema_id,
        name,
      )
      .map(|item| item.pg_oid);
  }
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.principal_name.as_ref()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      candidate,
    ) && let Some(item) = dir.enum_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema.schema_id,
      name,
    ) {
      return Some(item.pg_oid);
    }
  }
  None
}

/// Rejects schema names reserved by the system.
pub(super) fn check_schema_name(name: &str) -> PgResult<()> {
  if SYSTEM_SCHEMA_NAME_LI
    .iter()
    .any(|reserved| name.eq_ignore_ascii_case(reserved))
    || name.to_ascii_lowercase().starts_with("pg_")
  {
    return Err(pg_error(
      "42939",
      format!("unacceptable schema name \"{name}\""),
    ));
  }
  Ok(())
}

/// Borrowed statement context shared by one DDL execution.
pub(super) struct DdlCtx<'a, 'ast, B: KvStore + Clone + 'static> {
  /// Engine catalog and runtime state.
  pub(super) engine: &'a EngineCtx<B>,
  /// Authenticated session identity.
  pub(super) auth: &'a SessionIdentity,
  /// Parsed statement arena.
  pub(super) arena: &'a AstArena<'ast>,
  /// Original SQL text.
  pub(super) sql: &'a str,
  /// Effective search path.
  pub(super) search_li: &'a [String],
  /// Statement timeout budget.
  pub(super) budget: TimeoutBudget,
  /// Session pid owning temporary objects of this statement.
  pub(super) temp_owner: Option<u32>,
}

/// Plugin state shared by every DDL path that may mutate extensions.
pub(crate) struct PluginDdl<'a, B: KvStore + Clone + 'static> {
  pub(crate) engine: &'a EngineCtx<B>,
  pub(crate) auth: &'a SessionIdentity,
  pub(crate) txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  pub(crate) budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> Clone for DdlCtx<'_, '_, B> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<B: KvStore + Clone + 'static> Copy for DdlCtx<'_, '_, B> {}

impl<B: KvStore + Clone + 'static> Clone for PluginDdl<'_, B> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<B: KvStore + Clone + 'static> Copy for PluginDdl<'_, B> {}
