//! Offline `schema.sql` builder for the PostgreSQL AST front end.
//!
//! Parsing and catalog materialization stay in this crate so the shared
//! `anydb_plan` crate keeps zero dependencies on the PostgreSQL parser.

use core::num::NonZeroU32;

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, SqlType, TimeoutCeiling};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta, FIRST_USER_OID};
use anydb_pg_parser::{AlterObject, CreateObject, Parsed, Stmt, StmtId, TypeDefKind, parse};
use anydb_plan::{
  DefaultValue, Error, Result, SchemaMeta, SchemaSnapshot, SchemaSnapshotContent, SequenceMeta,
  TableSnapshot, ViewMeta,
  catalog::{OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_ORG_ID, PUBLIC_SCHEMA, schema_signature},
};
use hipstr::LocalHipStr;

use crate::binder::parse_error;

mod catalog;
mod constraint;
mod enum_type;
mod index;
mod modify;
mod policy;
mod table;
mod util;
mod view;

use util::{
  expr_span, index_element_name, literal_of, name_text, quoted_li, single_name, type_text,
};

/// Declared SQL type, optional array element type and optional enum OID.
type ColumnType = (SqlType, Option<SqlType>, Option<u32>);

/// First OID the offline builder hands out; reserved at compile time.
const FIRST_BINDER_OID: NonZeroU32 = NonZeroU32::MIN.saturating_add(FIRST_USER_OID + 10_000 - 1);
/// The saturated construction must still yield the intended first free OID.
const _: [(); 1] = [(); (FIRST_BINDER_OID.get() == FIRST_USER_OID + 10_000) as usize];

fn hip(text: impl AsRef<str>) -> LocalHipStr<'static> {
  LocalHipStr::from(String::from(text.as_ref()))
}

// --- DDL builder ----------------------------------------------------------

struct Builder {
  org_id: OrgId,
  db_id: DatabaseId,
  db_name: String,
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
  view_li: Vec<ViewMeta>,
  sequence_li: Vec<SequenceMeta>,
  enum_li: Vec<EnumTypeMeta>,
  default_li: Vec<DefaultValue>,
  next_table: u32,
  next_index: u32,
  next_view: u32,
  next_oid: NonZeroU32,
}

impl Builder {
  pub(super) fn new(org_id: OrgId, db_id: DatabaseId, db_name: &str) -> Self {
    let public = SchemaMeta {
      schema_id: SchemaId::new(1),
      db_id,
      name: hip(PUBLIC_SCHEMA),
      owner_role_id: RoleId::new(1),
    };
    Self {
      org_id,
      db_id,
      db_name: String::from(db_name),
      schema_li: vec![public],
      table_li: Vec::new(),
      view_li: Vec::new(),
      sequence_li: Vec::new(),
      enum_li: Vec::new(),
      default_li: Vec::new(),
      next_table: 1,
      next_index: 1,
      next_view: 1,
      next_oid: FIRST_BINDER_OID,
    }
  }

  pub(super) fn alloc_oid(&mut self) -> Result<NonZeroU32> {
    let oid = self.next_oid;
    self.next_oid = oid.checked_add(1).ok_or(Error::InvalidParameter(
      "offline binder OID space exhausted",
    ))?;
    Ok(oid)
  }

  pub(super) fn build(mut self, sql: &str) -> Result<SchemaSnapshot> {
    let parsed = parse(sql).map_err(parse_error)?;
    for &stmt_id in &parsed.stmt_li {
      self.apply_stmt(&parsed, stmt_id, sql)?;
    }
    for table in &mut self.table_li {
      table.meta.table_version = schema_signature(table);
    }
    let db_li = vec![DatabaseMeta {
      pg_oid: self.db_id.get() as u32,
      db_id: self.db_id,
      owner_role_id: RoleId::new(1),
      name: hip(&self.db_name),
      datlocale: hip("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: hip("C"),
      ctype: hip("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
      phys_extent_li: Vec::new(),
      phys_alloc_cursor: 0,
    }];
    Ok(
      SchemaSnapshot::from_parts(SchemaSnapshotContent {
        org_id: self.org_id,
        db_li,
        schema_li: self.schema_li,
        table_li: self.table_li,
        view_li: self.view_li,
        sequence_li: self.sequence_li,
        default_li: self.default_li,
        role_member_li: Vec::new(),
      })
      .with_enum_li(self.enum_li),
    )
  }

  pub(super) fn apply_stmt(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    sql: &str,
  ) -> Result<()> {
    let stmt = parsed.arena.stmt(stmt_id);
    match stmt {
      Stmt::Create(create) => self.apply_create(parsed, &create.object, sql),
      Stmt::Alter(alter) => match &alter.object {
        AlterObject::Table(table) => self.apply_alter_table(parsed, table),
        AlterObject::Type(table) => self.apply_alter_type(parsed, table, sql),
        _ => Ok(()),
      },
      _ => Ok(()),
    }
  }

  pub(super) fn apply_create(
    &mut self,
    parsed: &Parsed<'_>,
    object: &CreateObject,
    sql: &str,
  ) -> Result<()> {
    match object {
      CreateObject::Schema(def) => {
        let Some(name) = single_name(parsed, def.name) else {
          return Err(Error::InvalidParameter("CREATE SCHEMA without a name"));
        };
        if self.schema_by_name(name).is_none() {
          let schema_id = SchemaId::new(self.schema_li.len() as u64 + 1);
          self.schema_li.push(SchemaMeta {
            schema_id,
            db_id: self.db_id,
            name: hip(name),
            owner_role_id: RoleId::new(1),
          });
        }
        Ok(())
      }
      CreateObject::Table(def) => self.create_table(parsed, def, sql),
      CreateObject::Index(def) => self.create_index(parsed, def, sql),
      CreateObject::Policy(def) => self.create_policy(parsed, def, sql),
      CreateObject::View(def) => self.create_view(parsed, def),
      CreateObject::Sequence(def) => self.create_sequence(parsed, def),
      CreateObject::Type(def) if def.kind == TypeDefKind::Enum => self.create_enum(parsed, def),
      _ => Ok(()),
    }
  }
}

pub trait SchemaSnapshotExt: Sized {
  /// Parses `sql` and builds a virtual catalog without any storage handle.
  fn from_ddl(sql: &str) -> Result<Self>;

  /// Builds the virtual catalog for a caller-selected database identifier.
  fn from_ddl_for_db(sql: &str, db_id: DatabaseId) -> Result<Self>;

  /// Builds a snapshot for an explicit org, database and name.
  fn from_ddl_full(sql: &str, org_id: OrgId, db_id: DatabaseId, db_name: &str) -> Result<Self>;
}

impl SchemaSnapshotExt for SchemaSnapshot {
  fn from_ddl(sql: &str) -> Result<Self> {
    Builder::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME).build(sql)
  }

  fn from_ddl_for_db(sql: &str, db_id: DatabaseId) -> Result<Self> {
    Builder::new(OFFLINE_ORG_ID, db_id, OFFLINE_DB_NAME).build(sql)
  }

  fn from_ddl_full(sql: &str, org_id: OrgId, db_id: DatabaseId, db_name: &str) -> Result<Self> {
    Builder::new(org_id, db_id, db_name).build(sql)
  }
}
