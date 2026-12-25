//! Relation, materialized-view and index resolution for table-lock targets.

use anydb_base::{DatabaseId, SchemaId, TableId};
use anydb_pg_err::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_parser::{AstArena, Node, NodeId, NodeList, SetExpr, Stmt, StmtId, TableLockMode};
use ihash::HashSet;

use super::super::super::*;
use crate::{
  engine::{
    EmbedCatalog, EngineCtx, OrgCatalog, OrgId, PRIV_DELETE, PRIV_INSERT, PRIV_SELECT,
    PRIV_TRUNCATE, PRIV_UPDATE,
  },
  sql::exec_bridge::check_one_table_priv,
};

/// Whether `stmt_id` is a `SELECT ... INTO` statement that creates a relation.
pub(in crate::sql) fn select_has_into(parsed: &Parsed<'_>, stmt_id: StmtId) -> bool {
  let Stmt::Select(select) = parsed.stmt(stmt_id) else {
    return false;
  };
  matches!(
    parsed.arena.node(select.body),
    Node::SetExpr(SetExpr::Select(core)) if core.into.is_some()
  )
}

/// Returns whether a relation target was preceded by `ONLY`.
pub(super) fn lock_target_only(arena: &AstArena<'_>, node_id: NodeId) -> bool {
  match arena.node(node_id) {
    Node::Name { part_li, .. } => arena
      .list_slice(*part_li)
      .last()
      .is_some_and(|&part| matches!(arena.node(part), Node::Star(_))),
    _ => false,
  }
}

/// Splits one relation name AST node into dotted parts.
pub(in crate::sql) fn lock_parts(arena: &AstArena<'_>, node_id: NodeId) -> Vec<String> {
  match arena.node(node_id) {
    Node::Ident(ident) => vec![ident.as_str().to_owned()],
    Node::Name { part_li, .. }
    | Node::RelationTarget { part_li, .. }
    | Node::RoutineName { part_li, .. } => node_list_parts(arena, *part_li),
    _ => Vec::new(),
  }
}

/// Flattens a relation name node list into dotted parts.
pub(in crate::sql) fn node_list_parts(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .flat_map(|part| lock_parts(arena, *part))
    .collect()
}

/// Resolves one relation reference against the session search path.
pub(super) fn resolve_lock_table<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<TableMeta> {
  let Some(name) = parts.last() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing relation name"));
  };
  let dir = engine.catalog.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts[parts.len() - 2].as_str();
    if let Some(schema) = dir.schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_name,
    ) && let Some(embed) = dir.table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema.schema_id,
      name,
    ) {
      return Ok(embed.meta.clone());
    }
  } else {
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
      ) && let Some(embed) = dir.table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema.schema_id,
        name,
      ) {
        return Ok(embed.meta.clone());
      }
    }
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{name}\" does not exist"),
  ))
}

fn lock_schema_id_li(
  dir: &OrgCatalog,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> Vec<SchemaId> {
  if parts.len() >= 2 {
    let schema_name = parts[parts.len() - 2].as_str();
    return dir
      .schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_name,
      )
      .map(|schema| schema.schema_id)
      .into_iter()
      .collect();
  }
  search_li
    .iter()
    .filter_map(|entry| {
      let name = if entry == "$user" {
        auth.principal_name.as_ref()
      } else {
        entry.as_str()
      };
      dir
        .schema(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          name,
        )
        .map(|s| s.schema_id)
    })
    .collect()
}

pub(super) fn resolve_materialized_view_table<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<TableMeta> {
  let Some(name) = parts.last() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing relation name"));
  };
  let dir = engine.catalog.dir.borrow();
  let backing = |schema_id: SchemaId| {
    dir
      .view_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        name,
      )
      .and_then(|entry| entry.backing_table)
      .and_then(|id| {
        dir.table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          id,
        )
      })
      .map(|embed| embed.meta.clone())
  };
  for schema_id in lock_schema_id_li(&dir, auth, parts, search_li) {
    if let Some(meta) = backing(schema_id) {
      return Ok(meta);
    }
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{name}\" does not exist"),
  ))
}

pub(super) fn resolve_index_table_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<Vec<TableMeta>> {
  let Some(idx_name) = parts.last() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing index name"));
  };
  let dir = engine.catalog.dir.borrow();
  let matches_index_name = |meta: &TableMeta| {
    meta
      .index_li
      .iter()
      .any(|index| index.name.as_str().eq_ignore_ascii_case(idx_name))
  };
  for schema_id in lock_schema_id_li(&dir, auth, parts, search_li) {
    let mut candidate_li: Vec<TableMeta> = dir
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|(_, embed)| embed.meta.schema_id == schema_id && matches_index_name(&embed.meta))
      .map(|(_, embed)| embed.meta.clone())
      .collect();
    if candidate_li.is_empty() {
      continue;
    }
    // Prefer a partitioned root and walk up to the topmost matching parent,
    // mirroring DROP INDEX anchor selection before collecting descendants.
    candidate_li.sort_unstable_by_key(|meta| meta.table_id);
    let mut anchor = candidate_li
      .iter()
      .find(|meta| {
        engine.tier2.is_partitioned(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          meta.table_id,
        )
      })
      .cloned()
      .unwrap_or_else(|| candidate_li[0].clone());
    for _ in 0..64 {
      let Some(parent_id) = engine.tier2.parent_of_child(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        anchor.table_id,
      ) else {
        break;
      };
      let Some(parent) = dir
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          parent_id,
        )
        .map(|embed| embed.meta.clone())
      else {
        break;
      };
      if !matches_index_name(&parent) {
        break;
      }
      if parts.len() >= 2 && parent.schema_id != schema_id {
        break;
      }
      anchor = parent;
    }
    let mut target_index_id_set: HashSet<u64> = HashSet::default();
    for index in &anchor.index_li {
      if index.name.as_str().eq_ignore_ascii_case(idx_name) {
        target_index_id_set.insert(index.index_id.get());
      }
    }
    let mut descendant_table_set: HashSet<u64> = HashSet::default();
    if engine.tier2.is_partitioned(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      anchor.table_id,
    ) {
      let mut stack: Vec<u64> = engine
        .tier2
        .partition_child_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          anchor.table_id,
        )
        .into_iter()
        .map(|route| route.table_id)
        .collect();
      while let Some(child_id) = stack.pop() {
        if !descendant_table_set.insert(child_id) {
          continue;
        }
        if engine.tier2.is_partitioned(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          TableId::new(child_id),
        ) {
          stack.extend(
            engine
              .tier2
              .partition_child_li(
                OrgId::new(auth.tenant_id.get()),
                DatabaseId::new(auth.db_id.get()),
                TableId::new(child_id),
              )
              .into_iter()
              .map(|route| route.table_id),
          );
        }
      }
    }
    let table_li: Vec<TableMeta> = dir
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|(_, embed)| {
        embed.meta.table_id == anchor.table_id
          || embed
            .meta
            .index_li
            .iter()
            .any(|index| target_index_id_set.contains(&index.index_id.get()))
          || (descendant_table_set.contains(&embed.meta.table_id.get())
            && matches_index_name(&embed.meta))
      })
      .map(|(_, embed)| embed.meta.clone())
      .collect();
    if !table_li.is_empty() {
      return Ok(table_li);
    }
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("index \"{}\" does not exist", parts.join(".")),
  ))
}

/// Checks whether the caller holds any privilege permitting `mode` on `table`.
pub(super) fn check_lock_privilege<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  mode: TableLockMode,
  backend_pid: i32,
) -> PgResult<()> {
  let candidates = match mode {
    TableLockMode::AccessShare => &[
      PRIV_UPDATE,
      PRIV_DELETE,
      PRIV_TRUNCATE,
      PRIV_SELECT,
      PRIV_INSERT,
    ][..],
    TableLockMode::RowShare | TableLockMode::RowExclusive => {
      &[PRIV_UPDATE, PRIV_DELETE, PRIV_TRUNCATE, PRIV_INSERT][..]
    }
    _ => &[PRIV_UPDATE, PRIV_DELETE, PRIV_TRUNCATE][..],
  };
  let mut last_err = None;
  for &required in candidates {
    match check_one_table_priv(engine, auth, catalog, table, required, backend_pid) {
      Ok(()) => return Ok(()),
      Err(err) => last_err = Some(err),
    }
  }
  Err(last_err.unwrap_or_else(|| {
    pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for table {}", table.name.as_str()),
    )
  }))
}
