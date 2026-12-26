use anydb_pg_engine::CreateRoleSpec;

use super::*;

#[test]
fn r14_write_policies_and_controlled_direct_validation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let (tenant, db, admin_role) = engine
      .seed(
        "policy_org",
        "policy_db",
        "policy_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(tenant.tenant_id);
    let plain_role = engine
      .create_role(CreateRoleSpec::login(
        org_id,
        db.db_id,
        "plain_user",
        false,
        CapMask::from_raw(0),
        None,
      ))
      .await?;

    let mut admin_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(tenant.clone(), db.clone(), admin_role).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    let mut plain_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(tenant.clone(), db, plain_role).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    let tid = tenant.tenant_id;

    // 1. WritePolicy::ReadOnly rejects direct SQL DML (`42501`).
    expect_denied(
      &mut admin_sess,
      &format!(
        "INSERT INTO anydb.database_ext (database_id, tenant_id, owner_id, collation, ctype) \
         VALUES (99, {tid}, 1, 'C', 'C')"
      ),
    )
    .await?;
    expect_denied(
      &mut admin_sess,
      "UPDATE anydb.principal_pg SET superuser = true WHERE principal_id = 1",
    )
    .await?;
    expect_denied(&mut admin_sess, "DELETE FROM anydb.principal_pg").await?;

    // 2. WritePolicy::ControlPlaneOnly rejects direct SQL DML (`42501`).
    expect_denied(
      &mut admin_sess,
      "INSERT INTO anydb.tenant (tenant_id, parent_id, depth, ancestor_path, name, suspended, require_tls, quota_exceeded, engine_mask, timeout_ceiling, child_limit, resource_limit, epoch, has_local_rule_mask, has_subtree_sys_rule, created_ms, updated_ms) \
       VALUES (888, 1, 1, '{}', 'illegal', false, false, false, 1, 0, 0, 0, 1, 0, false, 1, 1)",
    )
    .await?;
    expect_denied(
      &mut admin_sess,
      &format!("UPDATE anydb.tenant SET suspended = true WHERE tenant_id = {tid}"),
    )
    .await?;
    expect_denied(&mut admin_sess, "DELETE FROM anydb.credential").await?;

    // 3. WritePolicy::ControlledDirect runs shared validation inside RelTxn.
    let (bad_state, bad_msg) = run_sql(
      &mut admin_sess,
      &format!(
        "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (8001, {tid}, '   ', 0, false, false, 1, 1)"
      ),
    )
    .await
    .expect_err("empty principal name must fail validation");
    assert_eq!(bad_state, "23514", "unexpected error: {bad_msg}");

    exec_ok(
      &mut admin_sess,
      &format!(
        "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (8002, {tid}, 'valid_direct', 0, false, false, 1, 1)"
      ),
    )
    .await?;

    // 4. Non-superuser lacks ControlledDirect write privilege (`42501`).
    expect_denied(
      &mut plain_sess,
      &format!(
        "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (8003, {tid}, 'unpriv', 0, false, false, 1, 1)"
      ),
    )
    .await?;
    expect_denied(
      &mut plain_sess,
      "UPDATE anydb.principal SET frozen = true WHERE principal_id = 8002",
    )
    .await?;
    Ok(())
  })
}
