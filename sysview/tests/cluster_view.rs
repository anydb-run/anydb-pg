//! Cluster-wide system views and cross-node backend signal delegation.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, OwnedDatum};
use anydb_pg_sysview::{
  ActivityMeta, BackendSignalKind, Lookup, PgSysCatalog, ReplicationMeta, SnapshotSource,
  SysContext, SysFuncEval, relation,
};
use anydb_sql_dialect::SysViewProviderSpi;

mod common;

use common::*;

fn activity(org: u64, db: u64, pid: i32, user: &str) -> ActivityMeta {
  ActivityMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    datid: db as u32,
    datname: format!("db{db}"),
    pid,
    leader_pid: None,
    usesysid: if user == "alice" { 10 } else { 20 },
    usename: String::from(user),
    application_name: String::from("anydb"),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 1_700_000_000,
    xact_start: None,
    query_start: Some(1_700_000_001),
    state_change: Some(1_700_000_002),
    wait_event_type: None,
    wait_event: None,
    state: String::from("active"),
    backend_xid: None,
    backend_xmin: None,
    query_id: Some(42),
    query: String::from("SELECT 1"),
    backend_type: String::from("client backend"),
  }
}

fn replication(org: u64, db: u64, pid: i32) -> ReplicationMeta {
  ReplicationMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    pid,
    usesysid: 10,
    usename: String::from("alice"),
    application_name: String::from("standby"),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 1_700_000_000,
    backend_xmin: None,
    state: String::from("streaming"),
    sent_lsn: Some(0x10_0000_0020),
    write_lsn: Some(0x10_0000_0018),
    flush_lsn: Some(0x10_0000_0010),
    replay_lsn: Some(0x10_0000_0008),
    write_lag: Some(500),
    flush_lag: Some(1_500),
    replay_lag: Some(2_500),
    sync_priority: 1,
    sync_state: String::from("sync"),
    reply_time: Some(1_700_000_003),
  }
}

fn column(name: &str, column: &str) -> usize {
  relation(name)
    .and_then(|spec| spec.column_index(column))
    .expect("column")
}

fn call(eval: &mut SysFuncEval<'_, SnapshotSource>, name: &str, pid: i32) -> bool {
  match eval
    .eval(name, &[OwnedDatum::Int4(pid)])
    .expect("signal function")
  {
    OwnedDatum::Bool(value) => value,
    other => panic!("unexpected result {other:?}"),
  }
}

#[test]
fn pg_stat_activity_synthesizes_cluster_view() {
  let (source, ctx) = setup();
  let source = source.with_activity_li(vec![
    activity(1, 1, 4242, "alice"),
    activity(1, 1, 5000, "alice"),
    activity(2, 2, 6000, "bob"),
  ]);
  let row_li = row_li_for(
    "pg_catalog",
    "pg_stat_activity",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(row_li.len(), 2);
  let pid = column("pg_stat_activity", "pid");
  let datname = column("pg_stat_activity", "datname");
  assert_eq!(row_li[0][pid].as_i64(), Some(4242));
  assert_eq!(row_li[1][pid].as_i64(), Some(5000));
  assert_eq!(row_li[0][datname].as_text(), Some("db1"));
}

#[test]
fn pg_stat_activity_falls_back_to_this_backend() {
  let (source, ctx) = setup();
  let row_li = row_li_for(
    "pg_catalog",
    "pg_stat_activity",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(row_li.len(), 1);
  let pid = column("pg_stat_activity", "pid");
  let state = column("pg_stat_activity", "state");
  assert_eq!(row_li[0][pid].as_i64(), Some(4242));
  assert_eq!(row_li[0][state].as_text(), Some("active"));
}

#[test]
fn pg_stat_replication_synthesizes_cluster_view() {
  let (source, ctx) = setup();
  let source = source.with_replication_li(vec![replication(1, 1, 7000), replication(2, 2, 8000)]);
  let row_li = row_li_for(
    "pg_catalog",
    "pg_stat_replication",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(row_li.len(), 1);
  let pid = column("pg_stat_replication", "pid");
  let sent = column("pg_stat_replication", "sent_lsn");
  let lag = column("pg_stat_replication", "write_lag");
  assert_eq!(row_li[0][pid].as_i64(), Some(7000));
  assert_eq!(row_li[0][sent].as_text(), Some("10/20"));
  assert_eq!(row_li[0][lag].as_text(), Some("00:00:00.000500"));
}

#[test]
fn pg_stat_replication_filters_sibling_databases_without_activity() {
  let (source, ctx) = setup();
  let source = source.with_replication_li(vec![
    replication(1, 1, 7000),
    replication(1, 2, 7100),
  ]);
  let row_li = row_li_for(
    "pg_catalog",
    "pg_stat_replication",
    &source,
    &ctx,
    Lookup::none(),
  );
  let pid = column("pg_stat_replication", "pid");
  let row_li: Vec<i64> = row_li
    .iter()
    .filter_map(|row| row[pid].as_i64())
    .collect();
  assert_eq!(row_li, vec![7000]);
}

#[test]
fn pg_stat_replication_is_empty_without_sender() {
  let (source, ctx) = setup();
  let row_li = row_li_for(
    "pg_catalog",
    "pg_stat_replication",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert!(row_li.is_empty());
}

#[test]
fn backend_signal_checks_org_and_role_evidence() {
  let (source, ctx) = setup();
  let log = Rc::new(RefCell::new(Vec::new()));
  let source = source
    .with_activity_li(vec![
      activity(1, 1, 5000, "alice"),
      activity(2, 2, 6000, "bob"),
    ])
    .with_signal_li(log.clone());
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert!(call(&mut eval, "pg_cancel_backend", 5000));
  assert!(!call(&mut eval, "pg_cancel_backend", 6000));
  assert!(!call(&mut eval, "pg_terminate_backend", 9999));
  let signal_li = log.borrow();
  assert_eq!(signal_li.len(), 1);
  assert_eq!(signal_li[0].pid, 5000);
  assert_eq!(signal_li[0].org_id, OrgId::new(1));
  assert_eq!(signal_li[0].kind, BackendSignalKind::Cancel);
}

#[test]
fn self_pid_signal_is_delegated_to_the_source() {
  let (source, ctx) = setup();
  let log = Rc::new(RefCell::new(Vec::new()));
  let source = source.with_signal_li(log.clone());
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert!(call(&mut eval, "pg_cancel_backend", ctx.backend_pid));
  let signal_li = log.borrow();
  assert_eq!(signal_li.len(), 1);
  assert_eq!(signal_li[0].pid, ctx.backend_pid);
  assert_eq!(signal_li[0].org_id, OrgId::new(1));
  assert_eq!(signal_li[0].db_id, DatabaseId::new(1));
  assert_eq!(signal_li[0].kind, BackendSignalKind::Cancel);
}

#[test]
fn cluster_superuser_signals_any_org() {
  let (source, _) = setup();
  let log = Rc::new(RefCell::new(Vec::new()));
  let source = source
    .with_activity_li(vec![activity(2, 2, 6000, "bob")])
    .with_signal_li(log.clone());
  let session = session().with_superuser(true);
  let ctx = SysContext::new(session, 1_700_000_000, 4242);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert!(call(&mut eval, "pg_terminate_backend", 6000));
  let signal_li = log.borrow();
  assert_eq!(signal_li.len(), 1);
  assert_eq!(signal_li[0].kind, BackendSignalKind::Terminate);
}

#[test]
fn planner_catalog_matches_typeof_introspection() {
  assert!(<PgSysCatalog as SysViewProviderSpi>::is_typeof_fn(
    "pg_typeof"
  ));
  assert!(<PgSysCatalog as SysViewProviderSpi>::is_typeof_fn("typeof"));
  assert!(!<PgSysCatalog as SysViewProviderSpi>::is_typeof_fn(
    "pg_typeofx"
  ));
}
