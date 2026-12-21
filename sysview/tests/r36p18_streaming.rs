//! Provider-level streaming scans and bounded chunk pulls.

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_exec::SysViewHostSpi;
use anydb_pg_sysview::{
  Lookup, PgSysViewProvider, SessionAuth, SnapshotSource, SysContext, VirtualSysTableScan,
  relation_in,
};

#[test]
fn provider_streams_bounded_chunks_in_row_order() {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  let ctx = SysContext::new(session, 1_700_000_000, 4242);
  let source = SnapshotSource::new(
    OrgId::new(1),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
  );
  let provider = PgSysViewProvider::new(ctx.clone(), source.clone());
  for name in ["pg_namespace", "pg_class", "pg_roles"] {
    let spec = relation_in("pg_catalog", name).expect("relation");
    let expected = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none()).collect();
    let mut scan = provider.open_scan(spec.oid, None).expect("open scan");
    let mut streamed = Vec::new();
    while let Some(chunk) = provider.next_scan_chunk(&mut scan, 1).expect("chunk") {
      assert_eq!(chunk.len(), 1, "{name} respects the requested chunk limit");
      streamed.extend(chunk);
    }
    assert_eq!(streamed, expected, "{name} preserves row order");
  }
}
