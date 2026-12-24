//! Provider-level streaming scans, bounded chunk pulls, and live cluster runtime hooks.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, Datum, OrgId, RoleId};
use anydb_exec::SysViewHostSpi;
use anydb_pg_sysview::{
  ActivityMeta, BackendSignal, ClusterRuntime, ClusterSource, Lookup, PgSysViewProvider,
  ReplicationMeta, SessionAuth, SnapshotSource, SysContext, VirtualSysTableScan, relation_in,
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

struct LiveClusterStub {
  activity: RefCell<Vec<ActivityMeta>>,
}

impl ClusterSource for LiveClusterStub {
  fn activity_li(&self) -> Vec<ActivityMeta> {
    self.activity.borrow().clone()
  }

  fn replication_li(&self) -> Vec<ReplicationMeta> {
    Vec::new()
  }

  fn signal_backend(&self, _request: BackendSignal) -> bool {
    true
  }
}

impl ClusterRuntime for LiveClusterStub {}

#[test]
fn cluster_runtime_serves_live_activity_without_rebuilding_snapshot() {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  let ctx = SysContext::new(session, 1_700_000_000, 4242);
  let source = Rc::new(SnapshotSource::new(
    OrgId::new(1),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
  ));
  let cluster = Rc::new(LiveClusterStub {
    activity: RefCell::new(Vec::new()),
  });
  let provider = PgSysViewProvider::new(ctx, Rc::clone(&source)).with_cluster(cluster.clone());
  let spec = relation_in("pg_catalog", "pg_stat_activity").expect("pg_stat_activity");

  let pid_col = spec.column_index("pid").expect("pid col");
  // Initial scan sees only the local fallback backend.
  let mut first = provider.open_scan(spec.oid, None).expect("open scan");
  assert_eq!(Rc::strong_count(&source), 3);
  let first_rows = provider
    .next_scan_chunk(&mut first, 8)
    .expect("chunk")
    .unwrap_or_default();
  drop(first);
  assert_eq!(Rc::strong_count(&source), 2);
  assert_eq!(first_rows.len(), 1);
  assert_eq!(first_rows[0][pid_col].as_datum(), Datum::Int4(4242));

  // Adding a live backend to the cluster hook becomes visible immediately on the
  // next scan while reusing the exact same `Rc<SnapshotSource>`.
  cluster.activity.borrow_mut().push(ActivityMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    datid: 1,
    datname: String::from("anydb"),
    pid: 9001,
    leader_pid: None,
    usesysid: 10,
    usename: String::from("alice"),
    application_name: String::from("worker"),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 1_700_000_000,
    xact_start: None,
    query_start: None,
    state_change: None,
    wait_event_type: None,
    wait_event: None,
    state: String::from("active"),
    backend_xid: None,
    backend_xmin: None,
    query_id: None,
    query: String::from("SELECT 1"),
    backend_type: String::from("client backend"),
  });
  let mut second = provider.open_scan(spec.oid, None).expect("open scan");
  assert_eq!(Rc::strong_count(&source), 3);
  let second_rows = provider
    .next_scan_chunk(&mut second, 8)
    .expect("chunk")
    .unwrap_or_default();
  drop(second);
  assert_eq!(second_rows.len(), 1);
  assert_eq!(second_rows[0][pid_col].as_datum(), Datum::Int4(9001));
  assert_eq!(Rc::strong_count(&source), 2);
}
