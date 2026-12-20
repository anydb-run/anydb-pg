use super::*;

#[test]
fn anydb_schema_dml_and_cross_db_shared_sys_consistency() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pg_cfg = AnyDbConfig::default();
    let sys_cfg = AnyDbConfig {
      keyspace: String::from("anydb_sys"),
      ..AnyDbConfig::default()
    };
    let pg_ks = support::resolve_keyspace(&cluster, &pg_cfg)?;
    let sys_ks = support::resolve_keyspace(&cluster, &sys_cfg)?;
    let pg_client = MockTiKvClient::new(cluster.clone(), pg_ks);
    let sys_client = MockTiKvClient::new(cluster, sys_ks);
    let engine = Rc::new(EngineCtx::from_backends(
      pg_client.clone(),
      sys_client.clone(),
      &pg_cfg,
    )?);
    // Independent TiKvAdminPlane representing another engine (e.g., Valkey) sharing `<prefix>_sys`.
    let external_plane = TiKvAdminPlane::new(sys_client.clone(), seed_org_id(DEFAULT_ORG), DEFAULT_ORG);

    let (plat_org, plat_db, plat_root) = engine
      .seed(DEFAULT_ORG, "sys_db", "plat_root", TimeoutCeiling::default())
      .await?;

    let mut plat_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(plat_org.clone(), plat_db, plat_root).identity.clone(),
    );

    // 1. `anydb.org`: INSERT + UPDATE (suspend/resume) + RETURNING, verified via external TiKvAdminPlane.
    let org_row = exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.org (source, binding) VALUES (55, 1001) RETURNING org_id, source, binding, status",
    )
    .await?;
    assert_eq!(org_row[0][1].as_deref(), Some("55"));
    assert_eq!(org_row[0][2].as_deref(), Some("1001"));
    assert_eq!(org_row[0][3].as_deref(), Some("active"));
    let tenant_org_raw: u64 = org_row[0][0].as_ref().expect("org_id").parse()?;
    let tenant_org_id = OrgId::new(tenant_org_raw);

    let ext_plat = platform_identity(plat_org.org_id);
    assert_eq!(
      external_plane
        .org_get(&ext_plat, 55, 1001, TimeoutBudget::empty())
        .await?,
      Some(tenant_org_id)
    );

    let susp = exec_ok(
      &mut plat_sess,
      &format!("UPDATE anydb.org SET status = 'suspended' WHERE org_id = {tenant_org_raw} RETURNING status"),
    )
    .await?;
    assert_eq!(susp[0][0].as_deref(), Some("suspended"));
    assert!(
      external_plane
        .org_view(&ext_plat, tenant_org_id, TimeoutBudget::empty())
        .await?
        .expect("org view")
        .suspended
    );

    let resumed = exec_ok(
      &mut plat_sess,
      "UPDATE anydb.org SET status = 'active' WHERE source = 55 AND binding = 1001 RETURNING status",
    )
    .await?;
    assert_eq!(resumed[0][0].as_deref(), Some("active"));

    // Prepare tenant org PG session (OrgAdmin + ordinary DatabaseScoped user).
    let store = engine.org_store()?;
    let tenant_meta = store
      .get_org(tenant_org_id, TimeoutBudget::empty())
      .await?
      .expect("tenant meta");
    let db_ins = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({tenant_org_raw}, 1, 'pg', 'shop_db', 7701, 'pw_init') \
         RETURNING db_id, org_id, engine, name, default_user"
      ),
    )
    .await?;
    let shop_db_raw: u64 = db_ins[0][0].as_ref().expect("db_id").parse()?;
    assert_eq!(db_ins[0][2].as_deref(), Some("pg"));
    assert_eq!(db_ins[0][3].as_deref(), Some("shop_db"));
    let default_uid: u64 = db_ins[0][4].as_ref().expect("default_user").parse()?;

    let db_view = external_plane
      .db_view(&ext_plat, DatabaseId::new(shop_db_raw), TimeoutBudget::empty())
      .await?
      .expect("db_view in sys");
    assert_eq!(db_view.name, "shop_db");

    let tenant_pg_db = engine
      .ensure_database(tenant_org_id, "shop_pg_meta", RoleId::new(1))
      .await?;
    let org_admin_role = engine
      .create_role(
        tenant_org_id,
        tenant_pg_db.db_id,
        "shop_admin",
        RoleScope::OrgAdmin,
        None,
      )
      .await?;
    let plain_role = engine
      .create_role(
        tenant_org_id,
        tenant_pg_db.db_id,
        "shop_reader",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let bindable_role = engine
      .create_role(
        tenant_org_id,
        tenant_pg_db.db_id,
        "shop_worker",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;

    let mut org_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant_meta.clone(), tenant_pg_db.clone(), org_admin_role)
        .identity
        .clone(),
    );
    let mut user_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(tenant_meta, tenant_pg_db, plain_role)
        .identity
        .clone(),
    );

    // 2. OrgAdmin creates DB user, toggles enabled, binds role, rotates password, grants & revokes DB access.
    let user_ins = exec_ok(
      &mut org_sess,
      &format!(
        "INSERT INTO anydb.org_user (org_id, name) VALUES ({tenant_org_raw}, 'dana') \
         RETURNING user_id, org_id, name, enabled"
      ),
    )
    .await?;
    let dana_uid_raw: u64 = user_ins[0][0].as_ref().expect("dana uid").parse()?;
    assert_eq!(user_ins[0][2].as_deref(), Some("dana"));
    assert_eq!(user_ins[0][3].as_deref(), Some("f"));

    let bind_out = exec_ok(
      &mut org_sess,
      &format!(
        "UPDATE anydb.org_user SET role_id = {}, engine = 'pg' WHERE user_id = {dana_uid_raw} RETURNING user_id, enabled",
        bindable_role.role_id.get()
      ),
    )
    .await?;
    assert_eq!(bind_out[0][1].as_deref(), Some("t"));

    let dis_out = exec_ok(
      &mut org_sess,
      &format!("UPDATE anydb.org_user SET enabled = false WHERE user_id = {dana_uid_raw} RETURNING enabled"),
    )
    .await?;
    assert_eq!(dis_out[0][0].as_deref(), Some("f"));
    let en_out = exec_ok(
      &mut org_sess,
      &format!("UPDATE anydb.org_user SET enabled = true WHERE user_id = {dana_uid_raw} RETURNING enabled"),
    )
    .await?;
    assert_eq!(en_out[0][0].as_deref(), Some("t"));
    exec_ok(
      &mut org_sess,
      &format!(
        "UPDATE anydb.org_user SET password = 'rotated_secret_v2', engine = 'pg' WHERE user_id = {dana_uid_raw}"
      ),
    )
    .await?;
    let ext_user = external_plane
      .user_view(&ext_plat, UserId::new(dana_uid_raw), TimeoutBudget::empty())
      .await?
      .expect("user view");
    assert!(ext_user.enabled);

    // 3. `anydb.db_grant` INSERT / DELETE by OrgAdmin, verified via external TiKvAdminPlane.
    let grant_ret = exec_ok(
      &mut org_sess,
      &format!(
        "INSERT INTO anydb.db_grant (org_id, db_id, user_id) VALUES ({tenant_org_raw}, {shop_db_raw}, {dana_uid_raw}) RETURNING db_id, user_id"
      ),
    )
    .await?;
    assert_eq!(grant_ret[0][1].as_deref(), Some(&dana_uid_raw.to_string() as &str));
    assert_eq!(
      external_plane
        .db_grant_list(&ext_plat, Some(tenant_org_id), TimeoutBudget::empty())
        .await?
        .len(),
      1
    );
    exec_ok(
      &mut org_sess,
      &format!("DELETE FROM anydb.db_grant WHERE db_id = {shop_db_raw} AND user_id = {dana_uid_raw}"),
    )
    .await?;
    assert!(
      external_plane
        .db_grant_list(&ext_plat, Some(tenant_org_id), TimeoutBudget::empty())
        .await?
        .is_empty()
    );

    // 4. `cpu_group`, `org_cpu_group`, `user_cpu_group` full CRUD & external verification.
    exec_ok(
      &mut plat_sess,
      "INSERT INTO anydb.cpu_group (group_id, cpu_ms) VALUES (33, 4500)",
    )
    .await?;
    exec_ok(
      &mut plat_sess,
      "UPDATE anydb.cpu_group SET cpu_ms = 9000 WHERE group_id = 33",
    )
    .await?;
    exec_ok(
      &mut plat_sess,
      &format!("INSERT INTO anydb.org_cpu_group (org_id, group_id) VALUES ({tenant_org_raw}, 33)"),
    )
    .await?;
    exec_ok(
      &mut org_sess,
      &format!(
        "INSERT INTO anydb.user_cpu_group (org_id, user_id, group_id) VALUES ({tenant_org_raw}, {dana_uid_raw}, 33)"
      ),
    )
    .await?;
    assert_eq!(
      external_plane
        .effective_cpu_ms(
          Some((tenant_org_id, UserId::new(dana_uid_raw))),
          TimeoutBudget::empty()
        )
        .await?,
      9_000
    );
    exec_ok(
      &mut org_sess,
      &format!("DELETE FROM anydb.user_cpu_group WHERE user_id = {dana_uid_raw} AND group_id = 33"),
    )
    .await?;
    exec_ok(
      &mut plat_sess,
      &format!("DELETE FROM anydb.org_cpu_group WHERE org_id = {tenant_org_raw} AND group_id = 33"),
    )
    .await?;
    exec_ok(&mut plat_sess, "DELETE FROM anydb.cpu_group WHERE group_id = 33").await?;
    assert!(
      external_plane
        .get_group(33, TimeoutBudget::empty())
        .await?
        .is_none()
    );

    // 5. `account_frozen` INSERT / DELETE.
    let frozen_ins = exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.account_frozen (login, frozen, org_id) VALUES ('bad_login', true, {tenant_org_raw}) RETURNING login, frozen"
      ),
    )
    .await?;
    assert_eq!(frozen_ins[0][1].as_deref(), Some("t"));
    assert_eq!(
      external_plane
        .get_frozen_org(&ext_plat, "bad_login", tenant_org_id, TimeoutBudget::empty())
        .await?,
      Some(tenant_org_raw)
    );
    exec_ok(
      &mut plat_sess,
      &format!(
        "DELETE FROM anydb.account_frozen WHERE login = 'bad_login' AND org_id = {tenant_org_raw}"
      ),
    )
    .await?;
    assert!(
      external_plane
        .get_frozen_org(&ext_plat, "bad_login", tenant_org_id, TimeoutBudget::empty())
        .await?
        .is_none()
    );

    // 6. `usage`, `bill`, `payment` writes via PG SQL verified via external TiKvAdminPlane.
    let month = 202504_u32;
    let mid_ms = 1_744_600_000_000_u64;
    let field = format!("pg:{shop_db_raw}");
    let reading = UsageReading::from_cumulative(mid_ms, 500_000, 4096, 86_400_000);
    let usage_payload = sonic_rs::to_string(&sonic_rs::json!({
      "name": "shop_db",
      "source": 55,
      "binding": 1001,
      "share_li": [[default_uid, reading]]
    }))?;
    exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({tenant_org_raw}, {month}, '{}', '{}')",
        sq(&field),
        sq(&usage_payload)
      ),
    )
    .await?;
    let ver = external_plane
      .confirmed_usage_version(UsageVersionReq {
        identity: &ext_plat,
        org_id: tenant_org_id,
        month,
        engine: EngineKind::Pg,
        db_id: DatabaseId::new(shop_db_raw),
        budget: TimeoutBudget::empty(),
      })
      .await?;

    let bill = Bill {
      status: BillStatus::Priced,
      usage_as_of_ms: mid_ms,
      usage_version: ver,
      settlement_version: 1,
      currency: Some(String::from("USD")),
      amount: Some(Decimal::new("19.99")?),
      user_detail: vec![UserBill {
        user: default_uid,
        currency: String::from("USD"),
        amount: Decimal::new("19.99")?,
      }],
      upstream: None,
      downstream: None,
    };
    let bill_json = sonic_rs::to_string(&bill)?;
    exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.bill (org_id, month, field, value) VALUES ({tenant_org_raw}, {month}, '{}', '{}')",
        sq(&field),
        sq(&bill_json)
      ),
    )
    .await?;
    assert_eq!(
      external_plane
        .get_bill(UsageKeyReq {
          identity: &ext_plat,
          org_id: Some(tenant_org_id),
          month,
          engine: EngineKind::Pg,
          db_id: DatabaseId::new(shop_db_raw),
          budget: TimeoutBudget::empty(),
        })
        .await?,
      Some(bill.clone())
    );

    let payment = Payment {
      transaction: String::from("tx_pg_99"),
      currency: String::from("USD"),
      amount: Decimal::new("19.99")?,
    };
    let pay_json = sonic_rs::to_string(&payment)?;
    exec_ok(
      &mut plat_sess,
      &format!(
        "INSERT INTO anydb.payment (org_id, month, field, value) VALUES ({tenant_org_raw}, {month}, 'tx_pg_99', '{}')",
        sq(&pay_json)
      ),
    )
    .await?;
    assert_eq!(
      external_plane
        .get_payment(&ext_plat, Some(tenant_org_id), month, "tx_pg_99", TimeoutBudget::empty())
        .await?,
      Some(payment)
    );

    // UPDATE on billing tables accepts only SET value and never rewrites the
    // WHERE key columns.
    let (state, msg) = run_sql(
      &mut plat_sess,
      &format!(
        "UPDATE anydb.usage SET org_id = {}, value = '{}' WHERE org_id = {tenant_org_raw} AND month = {month} AND field = '{}'",
        tenant_org_raw + 1,
        sq(&usage_payload),
        sq(&field)
      ),
    )
    .await
    .expect_err("SET org_id must be rejected on anydb.usage");
    assert_eq!(state, "0A000", "unexpected error: {msg}");

    // A matching row updates its value and reports UPDATE 1.
    let updated_ms = mid_ms + 60_000;
    let updated_reading =
      UsageReading::from_cumulative(updated_ms, 600_000, 8192, 86_400_000);
    let updated_usage_payload = sonic_rs::to_string(&sonic_rs::json!({
      "name": "shop_db",
      "source": 55,
      "binding": 1001,
      "share_li": [[default_uid, updated_reading]]
    }))?;
    let (_, tag) = exec_with_tag(
      &mut plat_sess,
      &format!(
        "UPDATE anydb.usage SET value = '{}' WHERE org_id = {tenant_org_raw} AND month = {month} AND field = '{}'",
        sq(&updated_usage_payload),
        sq(&field)
      ),
    )
    .await?;
    assert_eq!(tag, "UPDATE 1");
    let manifest = external_plane
      .get_usage_manifest(UsageKeyReq {
        identity: &ext_plat,
        org_id: Some(tenant_org_id),
        month,
        engine: EngineKind::Pg,
        db_id: DatabaseId::new(shop_db_raw),
        budget: TimeoutBudget::empty(),
      })
      .await?
      .expect("updated usage manifest");
    let updated_usage = manifest.usage.as_ref().expect("confirmed usage");
    assert_eq!(updated_usage.cpu_us, 600);
    let updated_ver = external_plane
      .confirmed_usage_version(UsageVersionReq {
        identity: &ext_plat,
        org_id: tenant_org_id,
        month,
        engine: EngineKind::Pg,
        db_id: DatabaseId::new(shop_db_raw),
        budget: TimeoutBudget::empty(),
      })
      .await?;
    assert_eq!(updated_ver.source, manifest.source);
    assert_eq!(updated_ver.as_of_ms, updated_usage.as_of_ms);
    assert_eq!(updated_ver.revision, manifest.revision);

    let mut updated_bill = bill.clone();
    updated_bill.settlement_version = 2;
    updated_bill.usage_as_of_ms = updated_ms;
    updated_bill.usage_version = updated_ver;
    updated_bill.amount = Some(Decimal::new("29.99")?);
    updated_bill.user_detail[0].amount = Decimal::new("29.99")?;
    let updated_bill_json = sonic_rs::to_string(&updated_bill)?;
    let (_, tag) = exec_with_tag(
      &mut plat_sess,
      &format!(
        "UPDATE anydb.bill SET value = '{}' WHERE org_id = {tenant_org_raw} AND month = {month} AND field = '{}'",
        sq(&updated_bill_json),
        sq(&field)
      ),
    )
    .await?;
    assert_eq!(tag, "UPDATE 1");
    assert_eq!(
      external_plane
        .get_bill(UsageKeyReq {
          identity: &ext_plat,
          org_id: Some(tenant_org_id),
          month,
          engine: EngineKind::Pg,
          db_id: DatabaseId::new(shop_db_raw),
          budget: TimeoutBudget::empty(),
        })
        .await?,
      Some(updated_bill)
    );

    let (_, tag) = exec_with_tag(
      &mut plat_sess,
      &format!(
        "UPDATE anydb.payment SET value = '{}' WHERE org_id = {tenant_org_raw} AND month = {month} AND field = 'tx_pg_99'",
        sq(&pay_json)
      ),
    )
    .await?;
    assert_eq!(tag, "UPDATE 1");

    // Missing target rows report UPDATE 0 and do not create new rows.
    for sql in [
      format!(
        "UPDATE anydb.usage SET value = '{}' WHERE org_id = {tenant_org_raw} AND month = {} AND field = 'pg:999999'",
        sq(&updated_usage_payload),
        month + 1
      ),
      format!(
        "UPDATE anydb.bill SET value = '{}' WHERE org_id = {tenant_org_raw} AND month = {} AND field = '{}'",
        sq(&updated_bill_json),
        month + 1,
        sq(&field)
      ),
      format!(
        "UPDATE anydb.payment SET value = '{}' WHERE org_id = {tenant_org_raw} AND month = {month} AND field = 'tx_missing'",
        sq(&pay_json)
      ),
    ] {
      let (_, tag) = exec_with_tag(&mut plat_sess, &sql).await?;
      assert_eq!(tag, "UPDATE 0", "unexpected tag for `{sql}`");
    }
    assert!(
      external_plane
        .get_usage_manifest(UsageKeyReq {
          identity: &ext_plat,
          org_id: Some(tenant_org_id),
          month: month + 1,
          engine: EngineKind::Pg,
          db_id: DatabaseId::new(999_999),
          budget: TimeoutBudget::empty(),
        })
        .await?
        .is_none()
    );

    // 7. Reverse cross-DB write: another engine writes via TiKvAdminPlane into `<prefix>_sys` -> PG SQL reads immediately.
    let valkey_group_id = 44_u32;
    external_plane
      .set_group(&ext_plat, valkey_group_id, 12_000, TimeoutBudget::empty())
      .await?;
    let pg_sees_ext = exec_ok(
      &mut plat_sess,
      "SELECT group_id, cpu_ms FROM anydb.cpu_group WHERE group_id = 44",
    )
    .await?;
    assert_eq!(
      pg_sees_ext,
      vec![vec![Some(String::from("44")), Some(String::from("12000"))]]
    );

    // 8. `SELECT anydb.usage_gap_recover(...)`: real interrupted gap repair + idempotent replay.
    let abort = AbortSource::new();
    let token = abort.token();
    try_set_wall_clock_us(0)?;
    let usage_store =
      TiKvUsageStore::new(sys_client.clone()).with_engine(EngineKind::Pg, pg_client.clone());
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      usage_store
        .register_writer(EngineKind::Pg, 1, TimeoutBudget::empty(), &token)
        .await?,
    );
    let owner = UsageOwner {
      org_id: tenant_org_id,
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(shop_db_raw),
      user_id: Some(UserId::new(default_uid)),
    };
    collector
      .storage
      .record_gap(owner, 0, StorageGapKind::Rejected)?;
    try_set_wall_clock_us(HOUR_MS * 1000)?;
    // The simulator TSO physical clock is independent of the wall clock.
    sys_client.cluster().set_physical_ms(HOUR_MS);
    collector.finish_input(|_| {});
    collector
      .flush_metered(&usage_store, TimeoutBudget::empty(), &token, |_| {})
      .await?;
    let source_li = usage_store
      .source_progress(EngineKind::Pg, TimeoutBudget::empty(), &token)
      .await?;
    let source = source_li.first().ok_or("missing usage source")?;
    let gap_rows = usage_store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_GAP),
        TimeoutBudget::empty(),
        &token,
      )
      .await?;
    let rows_json = sonic_rs::to_string(
      &gap_rows
        .iter()
        .map(|row| {
          sonic_rs::json!({
            "control": matches!(row.target, UsageTarget::Sys),
            "key": row.key.as_slice(),
            "value": row.value.as_slice()
          })
        })
        .collect::<Vec<_>>(),
    )?;
    let rec_sql = format!(
      "SELECT anydb.usage_gap_recover('pg', {}, {}, {}, 1, '{}')",
      source.node_id,
      source.boot_epoch,
      source.seq,
      sq(&rows_json)
    );
    let rec_out = exec_ok(&mut plat_sess, &rec_sql).await?;
    assert_eq!(rec_out[0][0].as_deref(), Some("pg"));
    assert_eq!(rec_out[0][4].as_deref(), Some("f"));
    let replay_out = exec_ok(&mut plat_sess, &rec_sql).await?;
    assert_eq!(replay_out[0][4].as_deref(), Some("t"));
    let node_s = source.node_id.to_string();
    let boot_s = source.boot_epoch.to_string();
    let seq_s = source.seq.to_string();
    let (ext_rows, ext_tag) = exec_extended_ok(
      &mut plat_sess,
      "SELECT anydb.usage_gap_recover($1, $2, $3, $4, 1, $5)",
      &[
        "pg",
        node_s.as_str(),
        boot_s.as_str(),
        seq_s.as_str(),
        rows_json.as_str(),
      ],
    )
    .await?;
    assert_eq!(ext_tag, "SELECT 1");
    assert_eq!(ext_rows[0][0].as_deref(), Some("pg"));
    assert_eq!(ext_rows[0][4].as_deref(), Some("t"));

    // 9. Permission matrix: normal user & org admin cross-org / platform-only denials (42501).
    for denied_sql in [
      "INSERT INTO anydb.org (source, binding) VALUES (99, 1)",
      "INSERT INTO anydb.cpu_group (group_id, cpu_ms) VALUES (99, 100)",
      &format!("INSERT INTO anydb.org_cpu_group (org_id, group_id) VALUES ({tenant_org_raw}, 44)"),
      "INSERT INTO anydb.account_frozen (login) VALUES ('evil')",
      &format!(
        "INSERT INTO anydb.usage (org_id, month, field, value) VALUES ({tenant_org_raw}, {month}, '{}', '{}')",
        sq(&field),
        sq(&usage_payload)
      ),
      &format!(
        "INSERT INTO anydb.bill (org_id, month, field, value) VALUES ({tenant_org_raw}, {month}, '{}', '{}')",
        sq(&field),
        sq(&bill_json)
      ),
      &format!(
        "INSERT INTO anydb.payment (org_id, month, field, value) VALUES ({tenant_org_raw}, {month}, 'tx_pg_99', '{}')",
        sq(&pay_json)
      ),
      &rec_sql,
    ] {
      expect_denied(&mut org_sess, denied_sql).await?;
      expect_denied(&mut user_sess, denied_sql).await?;
    }
    expect_denied(
      &mut org_sess,
      &format!(
        "INSERT INTO anydb.org_user (org_id, name) VALUES ({}, 'cross_org')",
        plat_org.org_id.get()
      ),
    )
    .await?;
    expect_denied(
      &mut user_sess,
      &format!("INSERT INTO anydb.org_user (org_id, name) VALUES ({tenant_org_raw}, 'no_priv')"),
    )
    .await?;

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

