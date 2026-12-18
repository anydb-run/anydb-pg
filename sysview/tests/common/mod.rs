//! Shared fixtures for virtual catalog scan tests.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  Lookup, SessionAuth, SnapshotSource, SysContext, VirtualSysTableScan, relation_in,
};
use anydb_plan::SchemaSnapshot;

pub trait DatumExt {
  fn as_text(&self) -> Option<&str>;
  fn as_i64(&self) -> Option<i64>;
}

impl DatumExt for OwnedDatum {
  fn as_text(&self) -> Option<&str> {
    match self {
      OwnedDatum::Text(value) => Some(value.as_str()),
      _ => None,
    }
  }

  fn as_i64(&self) -> Option<i64> {
    match self {
      OwnedDatum::Int2(value) => Some(i64::from(*value)),
      OwnedDatum::Int4(value) => Some(i64::from(*value)),
      OwnedDatum::Int8(value) => Some(*value),
      OwnedDatum::Oid(value) => Some(i64::from(*value)),
      _ => None,
    }
  }
}

pub const DDL: &str = "
  CREATE TABLE public.orders (id bigint NOT NULL, name text, amount numeric(10,2));
  CREATE INDEX orders_name_idx ON public.orders (name);
  CREATE TABLE public.customers (id bigint, email text);
";

pub fn session() -> SessionAuth {
  SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  )
}

pub fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  (source, ctx)
}

pub fn row_li_for(
  schema: &str,
  name: &str,
  source: &SnapshotSource,
  ctx: &SysContext,
  lookup: Lookup,
) -> Vec<Vec<OwnedDatum>> {
  let spec = relation_in(schema, name).expect("relation");
  VirtualSysTableScan::new(spec, source, ctx, lookup).collect()
}
