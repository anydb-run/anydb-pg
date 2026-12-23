//! Pre-flight checks for DDL statements queued by a PL/pgSQL routine.
//!
//! Catalog writes of one DDL statement are durable on their own, so a later
//! queued statement that fails would leave an earlier one visible. Validating
//! the deterministic failures of the whole queue before executing any of it
//! keeps an autocommit routine atomic for duplicate or missing objects.

use anydb_base::DatabaseId;
use anydb_pg_parser::GrantObject;
use anydb_spi_kv::KvStore;

use super::{
  context::{node_id_part_li, node_list_part_li},
  prelude::*,
};
use crate::engine::OrgId;

/// Schema assumed for an unqualified object name.
const DEFAULT_SCHEMA: &str = "public";

/// One object kind whose existence the pre-flight pass tracks.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DdlObject {
  Table,
  Sequence,
  View,
  Schema,
  Type,
}

/// Simulated existence of one schema-qualified object while replaying the
/// queued statements.
struct ObjectState {
  kind: DdlObject,
  schema: String,
  name: String,
  exists: bool,
}

/// Rejects queued DDL statements that would deterministically fail.
///
/// The check replays every statement in order against the live directory plus
/// the effects of earlier queued statements, so a duplicate `CREATE` or a
/// mutation of a missing target is reported before the first catalog write
/// happens.
pub(crate) fn preflight_ddl_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  search_li: &[String],
  ddl_li: &[String],
) -> PgResult<()> {
  let mut state_li: Vec<ObjectState> = Vec::new();
  for sql in ddl_li {
    let parsed = parse(sql).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let arena = &parsed.arena;
    for &stmt_id in &parsed.stmt_li {
      match parsed.stmt(stmt_id) {
        Stmt::Create(create) => {
          let Some((kind, schema, name, if_not_exists)) = create_object_info(arena, create)? else {
            continue;
          };
          if state_exists(&state_li, engine, auth, kind, &schema, &name) {
            if if_not_exists {
              continue;
            }
            return Err(duplicate_error(kind, &name));
          }
          set_state(&mut state_li, kind, &schema, &name, true);
        }
        Stmt::Alter(alter) => {
          let Some((kind, name_li)) = alter_object_target(&alter.object) else {
            continue;
          };
          if alter.if_exists {
            continue;
          }
          let parts = node_list_part_li(arena, name_li);
          let Some((schema, name)) = split_object_parts(kind, &parts) else {
            continue;
          };
          if !state_exists(&state_li, engine, auth, kind, &schema, &name) {
            return Err(undefined_error(kind, &name));
          }
        }
        Stmt::Grant(grant) => {
          let Some(object) = grant.object else {
            continue;
          };
          for id in arena.list_slice(grant.object_li) {
            let parts = node_id_part_li(arena, *id);
            let Some(name) = parts.last() else {
              continue;
            };
            if !grant_target_exists(&state_li, engine, auth, search_li, object, &parts) {
              return Err(grant_undefined_error(object, name));
            }
          }
        }
        Stmt::Drop(drop) => {
          let Some(kind) = drop_object_kind(drop.kind) else {
            continue;
          };
          for id in arena.list_slice(drop.name_li) {
            let parts = node_id_part_li(arena, *id);
            let Some((schema, name)) = split_object_parts(kind, &parts) else {
              continue;
            };
            if state_exists(&state_li, engine, auth, kind, &schema, &name) {
              set_state(&mut state_li, kind, &schema, &name, false);
            } else if !drop.if_exists {
              return Err(undefined_error(kind, &name));
            }
          }
        }
        _ => {}
      }
    }
  }
  Ok(())
}

/// Tracked kind, schema, name and `IF NOT EXISTS` flag of one `CREATE`.
type CreateInfo = (DdlObject, String, String, bool);

/// Extracts the tracked kind, schema, name and `IF NOT EXISTS` flag of one
/// `CREATE`.
fn create_object_info(
  arena: &AstArena<'_>,
  create: &anydb_pg_parser::CreateStmt,
) -> PgResult<Option<CreateInfo>> {
  Ok(match &create.object {
    CreateObject::Table(def) => Some(create_info(
      arena,
      DdlObject::Table,
      def.name,
      def.if_not_exists,
    )?),
    CreateObject::Sequence(def) => Some(create_info(
      arena,
      DdlObject::Sequence,
      def.name,
      def.if_not_exists,
    )?),
    CreateObject::View(def) => Some(create_info(
      arena,
      DdlObject::View,
      def.name,
      def.if_not_exists,
    )?),
    CreateObject::Schema(def) => Some(create_info(
      arena,
      DdlObject::Schema,
      def.name,
      def.if_not_exists,
    )?),
    CreateObject::Type(def) => Some(create_info(
      arena,
      DdlObject::Type,
      def.name,
      def.if_not_exists,
    )?),
    _ => None,
  })
}

/// Builds one tracked `CREATE` entry from a parsed object name.
fn create_info(
  arena: &AstArena<'_>,
  kind: DdlObject,
  name_li: NodeList,
  if_not_exists: bool,
) -> PgResult<CreateInfo> {
  let parts = node_list_part_li(arena, name_li);
  let (schema, name) = split_object_parts(kind, &parts)
    .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "missing object name"))?;
  Ok((kind, schema, name, if_not_exists))
}

/// Splits a parsed name into its target schema and unqualified object name.
///
/// Schemas live in a flat namespace, so they carry no schema component.
/// Unqualified objects default to `public`.
fn split_object_parts(kind: DdlObject, parts: &[String]) -> Option<(String, String)> {
  let name = parts.last().filter(|name| !name.is_empty())?.clone();
  let schema = match kind {
    DdlObject::Schema => String::new(),
    _ => match parts.len() {
      0 | 1 => DEFAULT_SCHEMA.to_owned(),
      _ => parts.get(parts.len() - 2)?.clone(),
    },
  };
  Some((schema, name))
}

/// Extracts the tracked kind and name list of one `ALTER`.
fn alter_object_target(object: &AlterObject) -> Option<(DdlObject, NodeList)> {
  match object {
    AlterObject::Table(table) => Some((DdlObject::Table, table.name)),
    AlterObject::View(view) => Some((DdlObject::View, view.name)),
    AlterObject::Sequence(sequence) => Some((DdlObject::Sequence, sequence.name)),
    AlterObject::Type(ty) => Some((DdlObject::Type, ty.name)),
    _ => None,
  }
}

/// Maps a `DROP` kind onto a tracked object kind.
fn drop_object_kind(kind: DropKind) -> Option<DdlObject> {
  match kind {
    DropKind::Table => Some(DdlObject::Table),
    DropKind::Sequence => Some(DdlObject::Sequence),
    DropKind::View | DropKind::MaterializedView => Some(DdlObject::View),
    DropKind::Schema => Some(DdlObject::Schema),
    DropKind::Type | DropKind::Domain => Some(DdlObject::Type),
    _ => None,
  }
}

/// Reads the simulated existence of one schema-qualified object, seeding from
/// the directory.
fn state_exists<B: KvStore + Clone + 'static>(
  state_li: &[ObjectState],
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  kind: DdlObject,
  schema: &str,
  name: &str,
) -> bool {
  for entry in state_li.iter().rev() {
    if entry.kind == kind
      && entry.schema.eq_ignore_ascii_case(schema)
      && entry.name.eq_ignore_ascii_case(name)
    {
      return entry.exists;
    }
  }
  directory_exists(engine, auth, kind, schema, name)
}

/// Stores the simulated existence of one schema-qualified object.
fn set_state(
  state_li: &mut Vec<ObjectState>,
  kind: DdlObject,
  schema: &str,
  name: &str,
  exists: bool,
) {
  if let Some(entry) = state_li.iter_mut().rev().find(|entry| {
    entry.kind == kind
      && entry.schema.eq_ignore_ascii_case(schema)
      && entry.name.eq_ignore_ascii_case(name)
  }) {
    entry.exists = exists;
    return;
  }
  state_li.push(ObjectState {
    kind,
    schema: schema.to_owned(),
    name: name.to_owned(),
    exists,
  });
}

/// Whether the live directory already holds one object in the exact schema.
fn directory_exists<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  kind: DdlObject,
  schema: &str,
  name: &str,
) -> bool {
  let dir = engine.catalog.dir.borrow();
  if kind == DdlObject::Schema {
    return dir
      .schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        name,
      )
      .is_some();
  }
  let Some(schema) = dir.schema(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema,
  ) else {
    return false;
  };
  let (org_id, db_id) = (
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  );
  match kind {
    DdlObject::Table => dir
      .table_in(org_id, db_id, schema.schema_id, name)
      .is_some(),
    DdlObject::Sequence => dir
      .sequence_in(org_id, db_id, schema.schema_id, name)
      .is_some(),
    DdlObject::View => dir.view_in(org_id, db_id, schema.schema_id, name).is_some(),
    DdlObject::Type => dir.enum_in(org_id, db_id, schema.schema_id, name).is_some(),
    DdlObject::Schema => false,
  }
}

/// Whether a `GRANT`/`REVOKE` target exists.
///
/// An explicit schema qualifier resolves the target directly; an unqualified
/// target is searched across `search_path` before the same directory lookup
/// the executor performs.
fn grant_target_exists<B: KvStore + Clone + 'static>(
  state_li: &[ObjectState],
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  search_li: &[String],
  object: anydb_pg_parser::GrantObject,
  parts: &[String],
) -> bool {
  let Some(name) = parts.last() else {
    return false;
  };
  let kind = match object {
    GrantObject::Table => DdlObject::Table,
    GrantObject::Sequence => DdlObject::Sequence,
    GrantObject::Schema => DdlObject::Schema,
    GrantObject::Type | GrantObject::Domain => DdlObject::Type,
    GrantObject::Generic => DdlObject::Schema,
    _ => return true,
  };
  if kind == DdlObject::Schema {
    return state_exists(state_li, engine, auth, kind, "", name);
  }
  if parts.len() >= 2 {
    let schema = parts[parts.len() - 2].as_str();
    return state_exists(state_li, engine, auth, kind, schema, name);
  }
  let schema_name_li: Vec<&str> = search_li
    .iter()
    .map(|entry| {
      if entry == "$user" {
        auth.principal_name.as_ref()
      } else {
        entry.as_str()
      }
    })
    .collect();
  if state_li.iter().any(|entry| {
    entry.kind == kind
      && entry.exists
      && entry.name.eq_ignore_ascii_case(name)
      && schema_name_li
        .iter()
        .any(|schema| schema.eq_ignore_ascii_case(&entry.schema))
  }) {
    return true;
  }
  let dir = engine.catalog.dir.borrow();
  let (org_id, db_id) = (
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  );
  schema_name_li.iter().any(|schema_name| {
    let Some(schema) = dir.schema(org_id, db_id, schema_name) else {
      return false;
    };
    match kind {
      DdlObject::Table => dir
        .table_in(org_id, db_id, schema.schema_id, name)
        .is_some(),
      DdlObject::Sequence => dir
        .sequence_in(org_id, db_id, schema.schema_id, name)
        .is_some(),
      DdlObject::View => dir.view_in(org_id, db_id, schema.schema_id, name).is_some(),
      DdlObject::Type => dir.enum_in(org_id, db_id, schema.schema_id, name).is_some(),
      DdlObject::Schema => false,
    }
  })
}

/// Builds the PostgreSQL duplicate-object diagnostic of one tracked kind.
fn duplicate_error(kind: DdlObject, name: &str) -> Box<PgDiag> {
  match kind {
    DdlObject::Schema => pg_error("42P06", format!("schema \"{name}\" already exists")),
    DdlObject::Type => pg_error("42710", format!("type \"{name}\" already exists")),
    _ => pg_error(
      SQLSTATE_DUPLICATE_TABLE,
      format!("relation \"{name}\" already exists"),
    ),
  }
}

/// Builds the PostgreSQL missing-object diagnostic of one tracked kind.
fn undefined_error(kind: DdlObject, name: &str) -> Box<PgDiag> {
  match kind {
    DdlObject::Schema => pg_error("3F000", format!("schema \"{name}\" does not exist")),
    DdlObject::Type => pg_error("42704", format!("type \"{name}\" does not exist")),
    _ => pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{name}\" does not exist"),
    ),
  }
}

/// Builds the missing-object diagnostic of one privilege target.
fn grant_undefined_error(object: anydb_pg_parser::GrantObject, name: &str) -> Box<PgDiag> {
  match object {
    GrantObject::Schema | GrantObject::Generic => {
      pg_error("3F000", format!("schema \"{name}\" does not exist"))
    }
    GrantObject::Sequence => pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("sequence \"{name}\" does not exist"),
    ),
    GrantObject::Type | GrantObject::Domain => pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("type \"{name}\" does not exist"),
    ),
    _ => pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{name}\" does not exist"),
    ),
  }
}
