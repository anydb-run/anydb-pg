use super::*;

#[test]
fn r14_static_dml_is_transactional_supports_extended_binds_and_respects_read_only() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let (tenant, db, root) = engine
      .seed("txn_org", "txn_db", "txn_root", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(tenant.clone(), db, root).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    let tid = tenant.tenant_id;

    // 1. Transactional ROLLBACK discards ControlledDirect static-table DML.
    exec_ok(&mut sess, "BEGIN").await?;
    exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (7001, {tid}, 'rolled_back_user', 0, false, false, 1, 1)"
      ),
    )
    .await?;
    exec_ok(&mut sess, "ROLLBACK").await?;
    let leaked = exec_ok(
      &mut sess,
      "SELECT principal_id FROM anydb.principal WHERE principal_id = 7001",
    )
    .await?;
    assert!(leaked.is_empty(), "rolled-back static DML must not commit");

    // 2. Transactional COMMIT persists ControlledDirect static-table DML.
    exec_ok(&mut sess, "BEGIN").await?;
    exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (7002, {tid}, 'committed_user', 0, false, false, 1, 1)"
      ),
    )
    .await?;
    exec_ok(&mut sess, "COMMIT").await?;
    let persisted = exec_ok(
      &mut sess,
      "SELECT name FROM anydb.principal WHERE principal_id = 7002",
    )
    .await?;
    assert_eq!(persisted, vec![vec![Some(String::from("committed_user"))]]);

    // 3. Read-only guard applies to autocommit static-table writes (`25006`).
    exec_ok(&mut sess, "SET default_transaction_read_only = on").await?;
    let (state, msg) = run_sql(
      &mut sess,
      &format!(
        "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (7003, {tid}, 'ro_user', 0, false, false, 1, 1)"
      ),
    )
    .await
    .expect_err("read-only autocommit INSERT must fail");
    assert_eq!(state, "25006", "unexpected error: {msg}");
    exec_ok(&mut sess, "SET default_transaction_read_only = off").await?;

    // 4. Extended protocol Parse/Bind/Execute with `$n` parameters.
    let (rows, tag) = exec_extended_ok(
      &mut sess,
      "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
       VALUES ($1, $2, $3, 0, false, false, 1, 1) RETURNING principal_id, name",
      &["7004", &tid.to_string(), "ext_user"],
    )
    .await?;
    assert_eq!(tag, "INSERT 0 1");
    assert_eq!(rows[0][0].as_deref(), Some("7004"));
    assert_eq!(rows[0][1].as_deref(), Some("ext_user"));

    let (rows, tag) = exec_extended_ok(
      &mut sess,
      "UPDATE anydb.principal SET name = $1 WHERE principal_id = $2 RETURNING name",
      &["ext_user_v2", "7004"],
    )
    .await?;
    assert_eq!(tag, "UPDATE 1");
    assert_eq!(rows[0][0].as_deref(), Some("ext_user_v2"));

    let (rows, tag) = exec_extended_ok(
      &mut sess,
      "DELETE FROM anydb.principal WHERE principal_id = $1 RETURNING principal_id",
      &["7004"],
    )
    .await?;
    assert_eq!(tag, "DELETE 1");
    assert_eq!(rows[0][0].as_deref(), Some("7004"));

    // 5. Zero-match UPDATE/DELETE report 0 affected rows.
    let (rows, tag) = exec_with_tag(
      &mut sess,
      "UPDATE anydb.principal SET frozen = true WHERE principal_id = 999999 RETURNING principal_id",
    )
    .await?;
    assert_eq!(tag, "UPDATE 0");
    assert!(rows.is_empty());
    let (rows, tag) = exec_with_tag(
      &mut sess,
      "DELETE FROM anydb.principal WHERE principal_id = 999999 RETURNING principal_id",
    )
    .await?;
    assert_eq!(tag, "DELETE 0");
    assert!(rows.is_empty());
    Ok(())
  })
}
