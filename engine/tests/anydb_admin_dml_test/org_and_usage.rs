use super::*;

#[test]
fn r11a2_account_frozen_requires_org_and_scopes_unfreeze() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client, _store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(DEFAULT_ORG, "sys_db", "plat_root", TimeoutCeiling::default())
      .await?;
    let plat = platform_identity(plat_org.org_id);
    let mut plat_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(plat_org, plat_db, plat_root).identity,
    );
    let plane = engine.admin_plane();
    let budget = TimeoutBudget::empty();

    let org_a_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (71, 1) RETURNING org_id",
    )
    .await?;
    let org_a_raw: u64 = org_a_row[0][0].as_ref().expect("org a").parse()?;
    let org_a = OrgId::new(org_a_raw);
    let org_b_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (71, 2) RETURNING org_id",
    )
    .await?;
    let org_b_raw: u64 = org_b_row[0][0].as_ref().expect("org b").parse()?;
    let org_b = OrgId::new(org_b_raw);

    for org_raw in [org_a_raw, org_b_raw] {
      exec_ok(
        &mut plat_sess,
        &format!(
          "INSERT INTO anydb.account_frozen (login, frozen, org_id) VALUES ('shared', true, {org_raw})"
        ),
      )
      .await?;
    }
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_a, budget).await?,
      Some(org_a_raw)
    );
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_b, budget).await?,
      Some(org_b_raw)
    );

    // Unfreezing one organization through INSERT must leave the other frozen.
    let unfrozen = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.account_frozen (login, frozen, org_id) VALUES ('shared', false, {org_a_raw}) RETURNING frozen"
      ),
    )
    .await?;
    assert_eq!(unfrozen[0][0].as_deref(), Some("f"));
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_a, budget).await?,
      None
    );
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_b, budget).await?,
      Some(org_b_raw)
    );

    exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.account_frozen (login, frozen, org_id) VALUES ('shared', true, {org_a_raw})"
      ),
    )
    .await?;
    let (state, msg) = run_sql(
      &mut plat_sess,
      "DELETE FROM anydb.account_frozen WHERE login = 'shared'",
    )
    .await
    .expect_err("DELETE without org_id must fail");
    assert_eq!(state, "22023", "unexpected error: {msg}");
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_a, budget).await?,
      Some(org_a_raw)
    );
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_b, budget).await?,
      Some(org_b_raw)
    );

    exec_ok(
      &mut plat_sess,
      &format!(
        "DELETE FROM anydb.account_frozen WHERE login = 'shared' AND org_id = {org_a_raw}"
      ),
    )
    .await?;
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_a, budget).await?,
      None
    );
    assert_eq!(
      plane.get_frozen_org(&plat, "shared", org_b, budget).await?,
      Some(org_b_raw)
    );

    for sql in [
      "INSERT INTO anydb.account_frozen (login) VALUES ('ghost')",
      "INSERT INTO anydb.account_frozen (login, frozen) VALUES ('ghost', false)",
    ] {
      let (state, msg) = run_sql(&mut plat_sess, sql)
        .await
        .expect_err("INSERT without org_id must fail");
      assert_eq!(state, "22023", "unexpected error for `{sql}`: {msg}");
    }
    assert!(
      plane
        .scan_frozen_filtered(&plat, None, Some("ghost"), 16, budget)
        .await?
        .is_empty(),
      "rejected INSERT must not write a frozen marker"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn anydb_db_insert_provisions_real_pg_database_and_scram_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, pg_client, store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(
        DEFAULT_ORG,
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut plat_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(plat_org.clone(), plat_db, plat_root).identity,
    );

    let org_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (55, 1001) RETURNING org_id",
    )
    .await?;
    let tenant_org_raw: u64 = org_row[0][0].as_ref().expect("org_id").parse()?;
    let tenant_org = OrgId::new(tenant_org_raw);
    let budget = TimeoutBudget::empty();

    let insert_sql = format!(
      "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
       VALUES ({tenant_org_raw}, 1, 'pg', 'appdb', 7701, 'secret123') \
       RETURNING db_id, org_id, engine, name, default_user"
    );
    let db_ins = exec_ok(&mut plat_sess, &insert_sql).await?;
    let db_raw: u64 = db_ins[0][0].as_ref().expect("db_id").parse()?;
    let default_uid_raw: u64 = db_ins[0][4].as_ref().expect("default_user").parse()?;
    let db_id = DatabaseId::new(db_raw);
    let default_uid = UserId::new(default_uid_raw);

    // Same-ticket replay with the same password is idempotent.
    let replay = exec_ok(&mut plat_sess, &insert_sql).await?;
    assert_eq!(replay[0][0].as_deref(), Some(db_raw.to_string().as_str()));

    // The database exists in the real PostgreSQL data keyspace under its
    // physical name, not in the hardcoded default keyspace.
    let catalog = Catalog::new(pg_client.clone())?;
    let db_meta = catalog
      .get_database(tenant_org, db_id, budget)
      .await?
      .expect("provisioned database must exist in the pg data keyspace");
    assert_eq!(db_meta.name.as_str(), format!("db_{db_raw}"));

    // The dedicated login credential is a real SCRAM-SHA-256 verifier.
    let role = store
      .list_role_li(tenant_org, budget)
      .await?
      .into_iter()
      .find(|role| role.engine == EngineKind::Pg && role.user_id == Some(default_uid))
      .expect("dedicated database role");
    assert_eq!(role.name.as_str(), format!("db_{db_raw}"));
    let verifier = role.scram_verifier().expect("scram verifier").to_vec();
    let secret = ServerSecret::parse(from_utf8(&verifier)?)?;
    assert!(secret.iteration_count() >= SCRAM_DEFAULT_ITERATION);

    let mut server = ServerExchange::with_nonce_text(&secret, "server-nonce")?;
    let mut client =
      ClientExchange::with_nonce_text(role.name.as_str(), "secret123", "client-nonce")?;
    let server_first = server.client_first(&client.first())?;
    let client_final = client.final_message(&server_first)?;
    let server_final = server.client_final(&client_final)?;
    client.verify_server_final(&server_final)?;

    let mut bad_server = ServerExchange::with_nonce_text(&secret, "server-nonce-bad")?;
    let mut bad_client =
      ClientExchange::with_nonce_text(role.name.as_str(), "wrong-password", "client-nonce-bad")?;
    let bad_first = bad_server.client_first(&bad_client.first())?;
    let bad_final = bad_client.final_message(&bad_first)?;
    assert!(matches!(
      bad_server.client_final(&bad_final),
      Err(ScramError::AuthFailed)
    ));

    // The real login path resolves the provisioned login and database.
    let tenant_meta = store
      .get_org(tenant_org, budget)
      .await?
      .expect("tenant org");
    let pg_auth = PgOrgAuth::new(Rc::clone(&engine), 0, None)?;
    let login_req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: role.name.as_str(),
      database_name: db_meta.name.as_str(),
      org_hint: Some(tenant_meta.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(tenant_meta.name.as_str()),
    };
    let lookup = pg_auth
      .resolve_auth(&login_req, budget, &AbortSource::new().token())
      .await?;
    assert_eq!(lookup.identity.db_id, db_id);
    assert!(lookup.scram_verifier().is_some());

    // The provisioned database is directly usable from a new session.
    let mut tenant_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant_meta, db_meta, role).identity,
    );
    let probe = exec_ok(&mut tenant_sess, "SELECT 1").await?;
    assert_eq!(probe, vec![vec![Some(String::from("1"))]]);

    // Unsupported non-PG engines and malformed credentials are rejected.
    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({tenant_org_raw}, 1, 'valkey', 'unsupported_db', 7702, 'secret123')"
      ),
    )
    .await
    .expect_err("non-PG engine must be rejected");
    assert_eq!(state, "0A000", "unexpected error: {msg}");

    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket) \
         VALUES ({tenant_org_raw}, 1, 'pg', 'missing_pw', 7703)"
      ),
    )
    .await
    .expect_err("missing password must be rejected");
    assert_eq!(state, "22023", "unexpected error: {msg}");

    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({tenant_org_raw}, 1, 'pg', 'empty_pw', 7704, '')"
      ),
    )
    .await
    .expect_err("empty password must be rejected");
    assert_eq!(state, "22023", "unexpected error: {msg}");

    // Omitting the ticket allocates a valid non-zero monotonic ticket.
    let auto_ticket = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, password) \
         VALUES ({tenant_org_raw}, 1, 'pg', 'tsdb', 'secret123') RETURNING db_id"
      ),
    )
    .await?;
    let auto_db_raw: u64 = auto_ticket[0][0].as_ref().expect("auto db_id").parse()?;
    assert_ne!(auto_db_raw, 0);
    assert!(
      catalog
        .get_database(tenant_org, DatabaseId::new(auto_db_raw), budget)
        .await?
        .is_some()
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn anydb_usage_write_validates_receipt_and_pending_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client, store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(DEFAULT_ORG, "sys_db", "plat_root", TimeoutCeiling::default())
      .await?;
    let mut plat_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(plat_org.clone(), plat_db, plat_root).identity,
    );
    let ext_plat = platform_identity(plat_org.org_id);
    let external_plane = engine.admin_plane();
    let budget = TimeoutBudget::empty();

    let org_a_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (55, 1001) RETURNING org_id",
    )
    .await?;
    let org_a_raw: u64 = org_a_row[0][0].as_ref().expect("org A").parse()?;
    let org_a = OrgId::new(org_a_raw);
    let db_a_row = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({org_a_raw}, 1, 'pg', 'shop_db', 7801, 'secret123') RETURNING db_id, default_user"
      ),
    )
    .await?;
    let db_a_raw: u64 = db_a_row[0][0].as_ref().expect("db A").parse()?;
    let default_uid_raw: u64 = db_a_row[0][1].as_ref().expect("default uid").parse()?;
    let db_a = DatabaseId::new(db_a_raw);

    let org_b_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (56, 1002) RETURNING org_id",
    )
    .await?;
    let org_b_raw: u64 = org_b_row[0][0].as_ref().expect("org B").parse()?;
    let db_b_row = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({org_b_raw}, 1, 'pg', 'other_db', 7802, 'secret123') RETURNING db_id"
      ),
    )
    .await?;
    let db_b_raw: u64 = db_b_row[0][0].as_ref().expect("db B").parse()?;

    let month = 202504_u32;
    let mid_ms = 1_744_600_000_000_u64;
    let reading = UsageReading::from_cumulative(mid_ms, 500_000, 4_096, 86_400_000);
    let field_a = format!("pg:{db_a_raw}");
    let field_b = format!("pg:{db_b_raw}");

    // Cross-organization database id is rejected, not republished for org A.
    let cross_payload = sonic_rs::to_string(&sonic_rs::json!({
      "pending": false,
      "share_li": [[default_uid_raw, reading]]
    }))?;
    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({org_a_raw}, {month}, '{field_b}', '{}')",
        sq(&cross_payload)
      ),
    )
    .await
    .expect_err("cross-org db usage must be rejected");
    assert!(
      state == "22023" || state == "42501",
      "unexpected cross-org state {state}: {msg}"
    );
    assert!(
      external_plane
        .get_usage_manifest(UsageKeyReq {
          identity: &ext_plat,
          org_id: Some(org_a),
          month,
          engine: EngineKind::Pg,
          db_id: DatabaseId::new(db_b_raw),
          budget,
        })
        .await?
        .is_none()
    );

    // Engine mismatch is rejected.
    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({org_a_raw}, {month}, 'valkey:{db_a_raw}', '{}')",
        sq(&cross_payload)
      ),
    )
    .await
    .expect_err("engine mismatch must be rejected");
    assert!(
      state == "22023" || state == "42501",
      "unexpected engine-mismatch state {state}: {msg}"
    );

    // `pending: false` without shares must be rejected, never published as a
    // pending manifest.
    let false_pending = sonic_rs::json!({
      "pending": false,
      "name": "shop_db",
      "source": 55
    })
    .to_string();
    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({org_a_raw}, {month}, '{field_a}', '{}')",
        sq(&false_pending)
      ),
    )
    .await
    .expect_err("pending:false without shares must be rejected");
    assert_eq!(state, "22023", "unexpected error: {msg}");
    assert!(
      external_plane
        .get_usage_manifest(UsageKeyReq {
          identity: &ext_plat,
          org_id: Some(org_a),
          month,
          engine: EngineKind::Pg,
          db_id: db_a,
          budget,
        })
        .await?
        .is_none()
    );

    // Explicit pending manifest registers without confirmed usage.
    let pending_payload = sonic_rs::json!({
      "pending": true,
      "name": "shop_db",
      "source": 55
    })
    .to_string();
    exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({org_a_raw}, {month}, '{field_a}', '{}')",
        sq(&pending_payload)
      ),
    )
    .await?;
    let pending = external_plane
      .get_usage_manifest(UsageKeyReq {
        identity: &ext_plat,
        org_id: Some(org_a),
        month,
        engine: EngineKind::Pg,
        db_id: db_a,
        budget,
      })
      .await?
      .expect("pending manifest");
    assert!(pending.usage.is_none());
    assert_eq!(pending.source, 55);
    assert_eq!(pending.name, "shop_db");

    // Confirmed payload publishes using the trusted directory receipt.
    let confirmed_payload = sonic_rs::to_string(&sonic_rs::json!({
      "pending": false,
      "share_li": [[default_uid_raw, reading]]
    }))?;
    exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({org_a_raw}, {month}, '{field_a}', '{}')",
        sq(&confirmed_payload)
      ),
    )
    .await?;
    let confirmed = external_plane
      .get_usage_manifest(UsageKeyReq {
        identity: &ext_plat,
        org_id: Some(org_a),
        month,
        engine: EngineKind::Pg,
        db_id: db_a,
        budget,
      })
      .await?
      .expect("confirmed manifest");
    assert!(confirmed.usage.is_some());
    assert_eq!(confirmed.source, 55);
    assert_eq!(confirmed.user_li, vec![default_uid_raw]);

    // A payload naming another database is rejected even when the org matches.
    let wrong_name = sonic_rs::to_string(&sonic_rs::json!({
      "pending": true,
      "name": "other_db",
      "source": 55
    }))?;
    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({org_a_raw}, {month}, '{field_a}', '{}')",
        sq(&wrong_name)
      ),
    )
    .await
    .expect_err("mismatched display name must be rejected");
    assert_eq!(state, "22023", "unexpected error: {msg}");

    // Store is kept alive to verify the usage tables are independent of
    // catalog reads; this also confirms the tenant org still exists.
    assert!(store.get_org(org_a, budget).await?.is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r35p01_usage_snapshot_preserves_current_unsealed_hour() -> TestResult {
  use anydb_base::RawUsageDelta;
  use anydb_usage::{
    HOUR_MS, RawUsageKey, UsageCtx, UsageRow, UsageStore, UsageTarget, encode_raw_delta,
    month_of_hour, raw_hour_range, raw_hourly_key,
  };

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client, _store) = admin_provision_engine(&cluster)?;
    let (org, db, root) = engine
      .seed(
        DEFAULT_ORG,
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db.clone(), root).identity,
    );
    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let current_hour = anydb_base::now_ms() / HOUR_MS;
    let month = month_of_hour(current_hour);
    let org_id = org.org_id;
    let db_id = db.db_id;
    let user_id = 7_u64;

    let raw_key = |node_id: u64| {
      raw_hourly_key(&RawUsageKey {
        hour: current_hour,
        org_id: org_id.get(),
        db_id: db_id.get(),
        user_id,
        node_id,
        boot_epoch: 1,
      })
    };
    let first_key = raw_key(1);
    let rows = [UsageRow::from_parts(
      target,
      first_key.as_slice(),
      &encode_raw_delta(RawUsageDelta::new(2, 3, 4_096).with_io_byte(100, 200)),
    )];
    store.write_target(target, &rows, budget, &abort).await?;

    let query = format!(
      "SELECT read_row_cnt, write_row_cnt FROM pg_stat_org_usage WHERE org_id = {}",
      org_id.get()
    );
    for _ in 0..2 {
      let row_li = exec_ok(&mut sess, &query).await?;
      assert_eq!(row_li.len(), 1);
      assert_eq!(row_li[0][0].as_deref(), Some("0"));
      assert_eq!(row_li[0][1].as_deref(), Some("0"));
      // The management read must not fold and retire the in-flight hour.
      assert!(
        store
          .read_org_month(
            UsageCtx {
              target,
              org_id,
              budget,
              abort: &abort,
            },
            month,
            current_hour,
          )
          .await?
          .is_none()
      );
      assert_eq!(
        store
          .scan_range(
            target,
            &raw_hour_range(current_hour, current_hour + 1),
            budget,
            &abort
          )
          .await?
          .len(),
        1
      );
    }

    // A worker appends another row to the same hour after the reads.
    let second_key = raw_key(2);
    let late = [UsageRow::from_parts(
      target,
      second_key.as_slice(),
      &encode_raw_delta(RawUsageDelta::new(1, 4, 2_048).with_io_byte(10, 20)),
    )];
    store.write_target(target, &late, budget, &abort).await?;

    let before_space = store.read_org_space(target, org_id, budget, &abort).await?;
    let total_before = before_space.map_or(0, |space| space.total_byte());
    assert_eq!(total_before, 0, "seed must not fold usage bytes");

    // Sealing the hour merges both same-hour writes and accrues the integral.
    assert_eq!(
      store
        .fold_sealed_hours([target], current_hour + 1, budget, &abort)
        .await?,
      2
    );
    let summary = store
      .read_org_month(
        UsageCtx {
          target,
          org_id,
          budget,
          abort: &abort,
        },
        month,
        current_hour + 1,
      )
      .await?
      .ok_or("folded org month summary")?;
    assert_eq!(summary.read_row_cnt, 3);
    assert_eq!(summary.write_row_cnt, 7);
    assert_eq!(summary.read_byte, 110);
    assert_eq!(summary.write_byte, 220);
    assert_eq!(summary.settled_byte_hour, 6_144);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
