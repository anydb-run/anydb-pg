//! Shared fixtures for the binder integration tests.

use anydb_base::{ColId, DatabaseId, OrgId, SchemaId, ScopeId, SqlType, TableId};
use anydb_catalog::{FkAction, FkMatch};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{BindContext, Error, ForeignKey, PlanIr, SchemaSnapshot};
use anydb_sql_dialect::PgDialect;
use hipstr::LocalHipStr;

use super::support::{SharedTableSpec, shared_table};
pub use super::support::{bind, ctx, role};

pub fn bind_with(
  schema: &SchemaSnapshot,
  ctx: BindContext<PgDialect>,
  sql: &str,
) -> Result<PlanIr, Error> {
  bind_sql(schema, ctx, role(), sql)
}

pub fn schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE SCHEMA s1;\
     CREATE SCHEMA s2;\
     CREATE SCHEMA alice;\
     CREATE TABLE s1.t (id int8, note text);\
     CREATE TABLE s2.t (id int8, note text);\
     CREATE TABLE public.t (id int8, note text);\
     CREATE TABLE alice.u (id int8);\
     CREATE TABLE vec (id int8, emb vector);\
     CREATE TABLE plain (id int8 UNIQUE, name text);\
     CREATE UNIQUE INDEX plain_lower_name ON plain (lower(name));\
     CREATE TABLE idt (id int8 GENERATED ALWAYS AS IDENTITY, v int8 UNIQUE);\
     CREATE TABLE excl (excluded int8, k int8 UNIQUE);\
     CREATE TABLE excluded (key int8 UNIQUE, data int8);",
  )
}

pub fn mode_a_schema() -> Result<SchemaSnapshot, Error> {
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let schema_id = SchemaId::new(1);
  let mut snapshot = SchemaSnapshot::from_ddl("")?;
  let shared = shared_table(SharedTableSpec {
    org_id: org,
    db_id: db,
    schema_id,
    table_id: TableId::new(100),
    name: "shared",
    scope_id: ScopeId::new(7),
    phys_table_id: 1_024,
    col_li: &[("id", SqlType::Int8), ("v", SqlType::Int8)],
  });
  let mut child = shared_table(SharedTableSpec {
    org_id: org,
    db_id: db,
    schema_id,
    table_id: TableId::new(101),
    name: "child",
    scope_id: ScopeId::new(8),
    phys_table_id: 1_025,
    col_li: &[("id", SqlType::Int8), ("sid", SqlType::Int8)],
  });
  child.fk_li.push(ForeignKey {
    name: LocalHipStr::from(String::from("child_sid_fkey")),
    col_li: vec![ColId::new(2)],
    ref_table: LocalHipStr::from(String::from("shared")),
    ref_schema: None,
    ref_col_name_li: vec![LocalHipStr::from(String::from("id"))],
    on_update: FkAction::NoAction,
    on_delete: FkAction::NoAction,
    match_type: FkMatch::Simple,
  });
  snapshot.with_table(shared);
  snapshot.with_table(child);
  Ok(snapshot)
}
