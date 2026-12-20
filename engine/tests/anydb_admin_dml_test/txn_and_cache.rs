use super::*;

#[test]
fn r10a11_admin_sql_txn_readonly_extended_and_dml_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (engine, _pg_client, store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(DEFAULT_ORG, "sys_db", "plat_root", TimeoutCeiling::default())
      .await?;
    let mut plat_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(plat_org.clone(), plat_db, plat_root).identity,
    );
    let budget = TimeoutBudget::empty();

    let org_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (55, 1001) RETURNING org_id",
    )
    .await?;
    let tenant_raw: u64 = org_row[0][0].as_ref().expect("org_id").parse()?;
    let tenant_org = OrgId::new(tenant_raw);
    let tenant_meta = store
      .get_org(tenant_org, budget)
      .await?
      .expect("tenant meta");
    let sem_db = engine
      .ensure_database(tenant_org, "sem_pg", RoleId::new(1))
      .await?;
    let admin_role = engine
      .create_role(
        tenant_org,
        sem_db.db_id,
        "sem_admin",
        RoleScope::OrgAdmin,
        None,
      )
      .await?;
    let mut org_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant_meta, sem_db, admin_role).identity,
    );
    let eve = exec_ok(
      &mut org_sess,
      &format!(
        "INSERT INTO anydb.org_user (org_id, name) VALUES ({tenant_raw}, 'eve') RETURNING user_id"
      ),
    )
    .await?;
    let eve_raw: u64 = eve[0][0].as_ref().expect("eve uid").parse()?;

    // Explicit transaction block rejects non-transactional admin writes with
    // 25001 and aborts the transaction (25P02 on the next statement).
    exec_ok(&mut plat_sess, "BEGIN").await?;
    let (state, msg) = run_sql(
      &mut plat_sess,
      "INSERT INTO anydb.cpu_group (group_id, cpu_ms) VALUES (77, 100)",
    )
    .await
    .expect_err("admin INSERT inside BEGIN must fail");
    assert_eq!(state, "25001", "unexpected error: {msg}");
    let (state, msg) = run_sql(&mut plat_sess, "SELECT 1")
      .await
      .expect_err("failed transaction must reject later statements");
    assert_eq!(state, "25P02", "unexpected error: {msg}");
    exec_ok(&mut plat_sess, "ROLLBACK").await?;
    assert!(
      engine
        .admin_plane()
        .get_group(77, budget)
        .await?
        .is_none(),
      "aborted admin INSERT must not commit"
    );

    exec_ok(&mut plat_sess, "BEGIN").await?;
    let (state, msg) = run_sql(
      &mut plat_sess,
      "SELECT anydb.usage_gap_recover('pg', 1, 1, 1, 1)",
    )
    .await
    .expect_err("usage_gap_recover inside BEGIN must fail");
    assert_eq!(state, "25001", "unexpected error: {msg}");
    let (state, _) = run_sql(&mut plat_sess, "SELECT 1")
      .await
      .expect_err("failed transaction must reject later statements");
    assert_eq!(state, "25P02");
    exec_ok(&mut plat_sess, "ROLLBACK").await?;

    // Read-only guard also applies to autocommit admin writes.
    exec_ok(&mut plat_sess, "SET default_transaction_read_only = on").await?;
    let (state, msg) = run_sql(
      &mut plat_sess,
      "INSERT INTO anydb.cpu_group (group_id, cpu_ms) VALUES (78, 100)",
    )
    .await
    .expect_err("read-only autocommit INSERT must fail");
    assert_eq!(state, "25006", "unexpected error: {msg}");
    let (state, msg) = run_sql(
      &mut plat_sess,
      "SELECT anydb.usage_gap_recover('pg', 1, 1, 1, 1)",
    )
    .await
    .expect_err("read-only usage_gap_recover must fail");
    assert_eq!(state, "25006", "unexpected error: {msg}");
    exec_ok(&mut plat_sess, "SET default_transaction_read_only = off").await?;

    // Extended protocol Parse/Bind/Execute with $n parameters.
    let (rows, tag) = exec_extended_ok(
      &mut plat_sess,
      "INSERT INTO anydb.cpu_group (group_id, cpu_ms) VALUES ($1, $2) RETURNING group_id, cpu_ms",
      &["71", "1234"],
    )
    .await?;
    assert_eq!(tag, "INSERT 0 1");
    assert_eq!(rows[0][0].as_deref(), Some("71"));
    assert_eq!(rows[0][1].as_deref(), Some("1234"));
    assert_eq!(
      engine
        .admin_plane()
        .get_group(71, budget)
        .await?
        .expect("group 71")
        .cpu_ms,
      1234
    );
    let (_, tag) = exec_extended_ok(
      &mut plat_sess,
      "UPDATE anydb.cpu_group SET cpu_ms = $1 WHERE group_id = $2",
      &["2222", "71"],
    )
    .await?;
    assert_eq!(tag, "UPDATE 1");
    assert_eq!(
      engine
        .admin_plane()
        .get_group(71, budget)
        .await?
        .expect("group 71 updated")
        .cpu_ms,
      2222
    );
    let (rows, tag) = exec_extended_ok(
      &mut plat_sess,
      "DELETE FROM anydb.cpu_group WHERE group_id = $1 RETURNING group_id",
      &["71"],
    )
    .await?;
    assert_eq!(tag, "DELETE 1");
    assert_eq!(rows[0][0].as_deref(), Some("71"));
    let (rows, tag) = exec_extended_ok(
      &mut plat_sess,
      "DELETE FROM anydb.cpu_group WHERE group_id = $1 RETURNING group_id",
      &["71"],
    )
    .await?;
    assert_eq!(tag, "DELETE 0");
    assert!(rows.is_empty());

    // Zero-match UPDATE/DELETE report zero and never upsert a missing group.
    let (rows, tag) = exec_with_tag(
      &mut plat_sess,
      "UPDATE anydb.cpu_group SET cpu_ms = 1 WHERE group_id = 4242 RETURNING group_id",
    )
    .await?;
    assert_eq!(tag, "UPDATE 0");
    assert!(rows.is_empty());
    assert!(engine.admin_plane().get_group(4242, budget).await?.is_none());
    let (rows, tag) = exec_with_tag(
      &mut plat_sess,
      "DELETE FROM anydb.cpu_group WHERE group_id = 4242 RETURNING group_id",
    )
    .await?;
    assert_eq!(tag, "DELETE 0");
    assert!(rows.is_empty());

    // Unknown columns, duplicate WHERE predicates, ON CONFLICT and illegal
    // expressions are rejected instead of silently ignored.
    for (sql, want) in [
      (
        "INSERT INTO anydb.cpu_group (group_id, cpu_ms, bogus) VALUES (61, 1, 2)",
        "42703",
      ),
      ("DELETE FROM anydb.cpu_group WHERE bogus = 1", "42703"),
      (
        "DELETE FROM anydb.cpu_group WHERE group_id = 1 AND group_id = 2",
        "0A000",
      ),
      (
        "INSERT INTO anydb.cpu_group (group_id, cpu_ms) VALUES (61, 1) ON CONFLICT (group_id) DO NOTHING",
        "0A000",
      ),
      (
        "UPDATE anydb.cpu_group SET cpu_ms = cpu_ms + 1 WHERE group_id = 1",
        "0A000",
      ),
      (
        "INSERT INTO anydb.cpu_group (group_id, cpu_ms) VALUES (61, 1), (62, 2)",
        "0A000",
      ),
      (
        "WITH x AS (INSERT INTO anydb.org (source, binding) VALUES (77, 1) RETURNING org_id) SELECT * FROM x",
        "0A000",
      ),
    ] {
      let (state, msg) = run_sql(&mut plat_sess, sql)
        .await
        .expect_err("statement must be rejected");
      assert_eq!(state, want, "unexpected error for `{sql}`: {msg}");
    }
    assert!(engine.admin_plane().get_group(61, budget).await?.is_none());
    assert!(engine.admin_plane().get_group(62, budget).await?.is_none());

    let (state, msg) = run_sql(
      &mut org_sess,
      &format!("UPDATE anydb.org_user SET bogus = 1 WHERE user_id = {eve_raw}"),
    )
    .await
    .expect_err("unknown SET column must fail");
    assert_eq!(state, "42703", "unexpected error: {msg}");
    let (state, msg) = run_sql(
      &mut org_sess,
      &format!("UPDATE anydb.org_user SET enabled = false WHERE bogus = {eve_raw}"),
    )
    .await
    .expect_err("unknown WHERE column must fail");
    assert_eq!(state, "42703", "unexpected error: {msg}");
    let (state, msg) = run_sql(
      &mut org_sess,
      &format!(
        "UPDATE anydb.org_user SET enabled = false, role_id = 1 WHERE user_id = {eve_raw}"
      ),
    )
    .await
    .expect_err("multi-column mutation must be rejected");
    assert_eq!(state, "0A000", "unexpected error: {msg}");
    let (state, msg) = run_sql(
      &mut org_sess,
      &format!(
        "UPDATE anydb.user_cpu_group SET group_id = 33 WHERE user_id = {eve_raw} AND group_id = 1"
      ),
    )
    .await
    .expect_err("UPDATE user_cpu_group must require DELETE + INSERT");
    assert_eq!(state, "0A000", "unexpected error: {msg}");

    // search_path = anydb routes unqualified DML to the admin plane.
    exec_ok(&mut plat_sess, "SET search_path = anydb").await?;
    let (rows, tag) = exec_with_tag(
      &mut plat_sess,
      "INSERT INTO cpu_group (group_id, cpu_ms) VALUES (51, 9000) RETURNING group_id",
    )
    .await?;
    assert_eq!(tag, "INSERT 0 1");
    assert_eq!(rows[0][0].as_deref(), Some("51"));
    assert_eq!(
      engine
        .admin_plane()
        .get_group(51, budget)
        .await?
        .expect("group 51")
        .cpu_ms,
      9000
    );
    let (_, tag) = exec_with_tag(&mut plat_sess, "DELETE FROM cpu_group WHERE group_id = 51").await?;
    assert_eq!(tag, "DELETE 1");
    exec_ok(&mut plat_sess, "RESET search_path").await?;

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10a11_admin_write_invalidates_org_caches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (engine, _pg_client, store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(DEFAULT_ORG, "sys_db", "plat_root", TimeoutCeiling::default())
      .await?;
    let mut plat_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(plat_org, plat_db, plat_root).identity,
    );
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();

    let org_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (55, 1001) RETURNING org_id",
    )
    .await?;
    let tenant_raw: u64 = org_row[0][0].as_ref().expect("org_id").parse()?;
    let tenant_org = OrgId::new(tenant_raw);
    let tenant_meta = store
      .get_org(tenant_org, budget)
      .await?
      .expect("tenant meta");

    let db1 = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({tenant_raw}, 1, 'pg', 'warm_db', 7701, 'secret123') RETURNING db_id"
      ),
    )
    .await?;
    let db1_raw: u64 = db1[0][0].as_ref().expect("db1").parse()?;
    let db1_name = format!("db_{db1_raw}");
    let pg_auth = PgOrgAuth::new(Rc::clone(&engine), 0, None)?;
    let req1 = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: db1_name.as_str(),
      database_name: db1_name.as_str(),
      org_hint: Some(tenant_meta.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(tenant_meta.name.as_str()),
    };
    pg_auth
      .resolve_auth(&req1, budget, &token)
      .await
      .expect("first provisioned login must resolve");

    // A second admin INSERT must invalidate the cached org snapshots so the
    // newly provisioned login resolves immediately.
    let db2 = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({tenant_raw}, 1, 'pg', 'second_db', 7702, 'secret123') RETURNING db_id, default_user"
      ),
    )
    .await?;
    let db2_raw: u64 = db2[0][0].as_ref().expect("db2").parse()?;
    let uid2_raw: u64 = db2[0][1].as_ref().expect("uid2").parse()?;
    let db2_name = format!("db_{db2_raw}");
    let req2 = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: db2_name.as_str(),
      database_name: db2_name.as_str(),
      org_hint: Some(tenant_meta.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(tenant_meta.name.as_str()),
    };
    pg_auth
      .resolve_auth(&req2, budget, &token)
      .await
      .expect("second provisioned login must resolve after INSERT anydb.db");

    // Disabling the user must evict local org snapshots immediately.
    exec_ok(
      &mut plat_sess,
      &format!("UPDATE anydb.org_user SET enabled = false WHERE user_id = {uid2_raw}"),
    )
    .await?;
    assert!(
      pg_auth.resolve_auth(&req2, budget, &token).await.is_err(),
      "disabled user must be rejected immediately"
    );
    exec_ok(
      &mut plat_sess,
      &format!("UPDATE anydb.org_user SET enabled = true WHERE user_id = {uid2_raw}"),
    )
    .await?;
    pg_auth
      .resolve_auth(&req2, budget, &token)
      .await
      .expect("re-enabled user must log in again");

    // Suspending the org must reject login immediately.
    exec_ok(
      &mut plat_sess,
      &format!("UPDATE anydb.org SET status = 'suspended' WHERE org_id = {tenant_raw}"),
    )
    .await?;
    assert!(
      pg_auth.resolve_auth(&req2, budget, &token).await.is_err(),
      "suspended org must be rejected immediately"
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
