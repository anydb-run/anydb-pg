//! Point lookup over a virtual catalog relation.

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  Lookup, MetaSource, SessionAuth, SnapshotSource, SysContext, VirtualSysTableScan, relation,
};
use anydb_plan::SchemaSnapshot;

fn main() -> Result<(), String> {
  let snapshot = SchemaSnapshot::from_ddl("CREATE TABLE public.orders (id int8, name text);")
    .map_err(|err| err.to_string())?;
  let source = SnapshotSource::from_snapshot(&snapshot);
  let oid = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .ok_or("no table")?
    .meta
    .pg_oid;
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  let ctx = SysContext::new(session, 1_700_000_000, 4242);
  let spec = relation("pg_attribute").ok_or("missing pg_attribute")?;
  let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_attrelid(oid));
  let mut row_cnt = 0_usize;
  while let Some(chunk) = scan.next_chunk(8) {
    row_cnt += chunk.len();
  }
  assert_eq!(row_cnt, 2);
  Ok(())
}
