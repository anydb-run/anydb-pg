//! Regression tests migrated from `exec_bridge::analyze` inline module.

use std::rc::Rc;

use anydb_base::{RoleId, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EngineCtx,
  auth::auth_lookup,
  sql::exec_bridge::{check_temp_schema_usage, insert_temp_schema_for_test},
};
use anydb_pg_err::SQLSTATE_INSUFFICIENT_PRIVILEGE;
use hio::MockRuntime;

#[test]
fn temp_schema_usage_allows_only_matching_backend_pid() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let ks = cluster.register_keyspace(&cfg.keyspace).expect("ks");
    let backend = cluster.scoped(ks.clone());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(backend, ks, &cfg).expect("engine"));
    let (org, db, role) = engine
      .seed("t_org", "t_db", "t_role", TimeoutCeiling::default())
      .await
      .expect("seed");
    let auth = auth_lookup(org, db, role).identity;
    let owner_pid = u32::try_from(RoleId::new(auth.principal_id.get()).get()).unwrap_or(101);
    let other_pid = owner_pid.saturating_add(1);
    let schema_id = insert_temp_schema_for_test(&engine, &auth, owner_pid);
    let role_id_li = [RoleId::new(auth.principal_id.get()), RoleId::new(0)];

    let denied = check_temp_schema_usage(&engine, &auth, schema_id, &role_id_li, Some(other_pid))
      .expect_err("sibling session must be denied access to another session temp schema");
    assert_eq!(denied.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    let denied_none = check_temp_schema_usage(&engine, &auth, schema_id, &role_id_li, None)
      .expect_err("missing backend_pid and catalog must be denied");
    assert_eq!(denied_none.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    check_temp_schema_usage(&engine, &auth, schema_id, &role_id_li, Some(owner_pid))
      .expect("owning session backend_pid must be allowed");
  });
}
