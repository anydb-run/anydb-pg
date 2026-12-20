use super::*;

#[test]
fn anydb_schema_reads_enforce_platform_org_isolation_and_user_denial() -> TestResult {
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
    let engine = Rc::new(EngineCtx::from_backends(pg_client, sys_client, &pg_cfg)?);

    // 1. Seed platform org with ClusterSuperuser session.
    let (plat_org, plat_db, plat_root) = engine
      .seed(
        "platform_sys",
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;

    // 2. Seed two tenant orgs via shared TiKvAdminPlane.
    let plane = engine.admin_plane();
    let plat = platform_identity(plat_org.org_id);
    let tenant_a_id = plane
      .org_ensure(&plat, 10, 101, TimeoutBudget::empty())
      .await?;
    let tenant_b_id = plane
      .org_ensure(&plat, 10, 202, TimeoutBudget::empty())
      .await?;
    assert_ne!(tenant_a_id, tenant_b_id);

    let receipt_a = plane
      .db_create(DbCreateReq {
        identity: &plat,
        req: DbRequest {
          source: 10,
          binding: 101,
          namespace: 1,
          ticket: 9001,
        },
        engine: &TestPgEngine,
        name: "app_a",
        verifier: b"SCRAM-SHA-256:a",
        budget: TimeoutBudget::empty(),
      })
      .await?;
    let receipt_b = plane
      .db_create(DbCreateReq {
        identity: &plat,
        req: DbRequest {
          source: 10,
          binding: 202,
          namespace: 1,
          ticket: 9002,
        },
        engine: &TestPgEngine,
        name: "app_b",
        verifier: b"SCRAM-SHA-256:b",
        budget: TimeoutBudget::empty(),
      })
      .await?;

    // Prepare PG catalog & SQL sessions for tenant A (OrgAdmin + ordinary DatabaseScoped user).
    let store = engine.org_store()?;
    let tenant_a_meta = store
      .get_org(tenant_a_id, TimeoutBudget::empty())
      .await?
      .expect("tenant_a meta");
    let tenant_a_db = engine
      .ensure_database(tenant_a_id, "pg_alpha", receipt_a.resource.role_id)
      .await?;
    let org_a_admin_role = engine
      .create_role(
        tenant_a_id,
        tenant_a_db.db_id,
        "alpha_org_admin",
        RoleScope::OrgAdmin,
        None,
      )
      .await?;
    let org_a_user_role = engine
      .create_role(
        tenant_a_id,
        tenant_a_db.db_id,
        "alpha_plain",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let bound_role = engine
      .create_role(
        tenant_a_id,
        tenant_a_db.db_id,
        "alpha_bound",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;

    // Seed org users, DB grants, CPU groups, frozen accounts, usage, bills & payments for both tenants.
    let (u_a, _) = plane
      .user_create(
        &plat,
        Some(tenant_a_id),
        "alice_a",
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    let (u_b, _) = plane
      .user_create(
        &plat,
        Some(tenant_b_id),
        "bob_b",
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    let (u_bound, _) = plane
      .user_create(
        &plat,
        Some(tenant_a_id),
        "bound_a",
        Some(receipt_a.resource.db_id),
        TimeoutBudget::empty(),
      )
      .await?;
    plane
      .user_bind(UserBindReq {
        identity: &plat,
        org_id: Some(tenant_a_id),
        user_id: u_bound,
        engine: EngineKind::Pg,
        role_id: bound_role.role_id,
        budget: TimeoutBudget::empty(),
      })
      .await?;
    plane
      .db_grant(
        &plat,
        Some(tenant_a_id),
        receipt_a.resource.db_id,
        u_a,
        TimeoutBudget::empty(),
      )
      .await?;
    plane
      .db_grant(
        &plat,
        Some(tenant_b_id),
        receipt_b.resource.db_id,
        u_b,
        TimeoutBudget::empty(),
      )
      .await?;

    plane
      .set_group(&plat, 11, 2_500, TimeoutBudget::empty())
      .await?;
    plane
      .set_group(&plat, 22, 8_000, TimeoutBudget::empty())
      .await?;
    plane
      .grant_org_group(&plat, tenant_a_id, 11, TimeoutBudget::empty())
      .await?;
    plane
      .grant_org_group(&plat, tenant_b_id, 22, TimeoutBudget::empty())
      .await?;
    plane
      .add_user_group(&plat, Some(tenant_a_id), u_a, 11, TimeoutBudget::empty())
      .await?;
    plane
      .add_user_group(&plat, Some(tenant_b_id), u_b, 22, TimeoutBudget::empty())
      .await?;

    plane
      .freeze_account(&plat, "freeze_a", tenant_a_id, TimeoutBudget::empty())
      .await?;
    plane
      .freeze_account(&plat, "freeze_b", tenant_b_id, TimeoutBudget::empty())
      .await?;

    let month = 202503_u32;
    let mid_ms = 1_742_000_000_000_u64;
    plane
      .publish_database_usage(
        &plat,
        &receipt_a,
        month,
        &[(
          receipt_a.resource.user_id.get(),
          UsageReading::from_cumulative(mid_ms, 100_000, 1024, 86_400_000),
        )],
        TimeoutBudget::empty(),
      )
      .await?;
    plane
      .publish_database_usage(
        &plat,
        &receipt_b,
        month,
        &[(
          receipt_b.resource.user_id.get(),
          UsageReading::from_cumulative(mid_ms, 200_000, 2048, 86_400_000),
        )],
        TimeoutBudget::empty(),
      )
      .await?;

    let ver_a: UsageVersion = plane
      .confirmed_usage_version(UsageVersionReq {
        identity: &plat,
        org_id: tenant_a_id,
        month,
        engine: EngineKind::Pg,
        db_id: receipt_a.resource.db_id,
        budget: TimeoutBudget::empty(),
      })
      .await?;
    let ver_b: UsageVersion = plane
      .confirmed_usage_version(UsageVersionReq {
        identity: &plat,
        org_id: tenant_b_id,
        month,
        engine: EngineKind::Pg,
        db_id: receipt_b.resource.db_id,
        budget: TimeoutBudget::empty(),
      })
      .await?;

    plane
      .publish_bill(BillPublishReq {
        identity: &plat,
        org_id: tenant_a_id,
        month,
        engine: EngineKind::Pg,
        db_id: receipt_a.resource.db_id,
        bill: &Bill {
          status: BillStatus::Priced,
          usage_as_of_ms: mid_ms,
          usage_version: ver_a,
          settlement_version: 1,
          currency: Some(String::from("USD")),
          amount: Some(Decimal::new("10.00")?),
          user_detail: vec![UserBill {
            user: receipt_a.resource.user_id.get(),
            currency: String::from("USD"),
            amount: Decimal::new("10.00")?,
          }],
          upstream: None,
          downstream: None,
        },
        budget: TimeoutBudget::empty(),
      })
      .await?;
    plane
      .publish_bill(BillPublishReq {
        identity: &plat,
        org_id: tenant_b_id,
        month,
        engine: EngineKind::Pg,
        db_id: receipt_b.resource.db_id,
        bill: &Bill {
          status: BillStatus::Priced,
          usage_as_of_ms: mid_ms,
          usage_version: ver_b,
          settlement_version: 1,
          currency: Some(String::from("USD")),
          amount: Some(Decimal::new("25.00")?),
          user_detail: vec![UserBill {
            user: receipt_b.resource.user_id.get(),
            currency: String::from("USD"),
            amount: Decimal::new("25.00")?,
          }],
          upstream: None,
          downstream: None,
        },
        budget: TimeoutBudget::empty(),
      })
      .await?;

    plane
      .publish_payment(
        &plat,
        tenant_a_id,
        month,
        &Payment {
          transaction: String::from("pay_a"),
          currency: String::from("USD"),
          amount: Decimal::new("10.00")?,
        },
        TimeoutBudget::empty(),
      )
      .await?;
    plane
      .publish_payment(
        &plat,
        tenant_b_id,
        month,
        &Payment {
          transaction: String::from("pay_b"),
          currency: String::from("USD"),
          amount: Decimal::new("25.00")?,
        },
        TimeoutBudget::empty(),
      )
      .await?;
    plane
      .set_org_weight(&plat, tenant_a_id, 2_500, TimeoutBudget::empty())
      .await?;

    let plat_auth = auth_lookup(plat_org, plat_db, plat_root).identity.clone();
    let org_admin_auth = auth_lookup(tenant_a_meta.clone(), tenant_a_db.clone(), org_a_admin_role)
      .identity
      .clone();
    let user_auth = auth_lookup(tenant_a_meta, tenant_a_db, org_a_user_role)
      .identity
      .clone();

    let mut plat_sess = EmbedSqlSession::new(Rc::clone(&engine), plat_auth);
    let mut org_sess = EmbedSqlSession::new(Rc::clone(&engine), org_admin_auth);
    let mut user_sess = EmbedSqlSession::new(Rc::clone(&engine), user_auth);

    // A. Platform admin sees all orgs across all 11 tables.
    let plat_orgs = exec_ok(
      &mut plat_sess,
      "SELECT org_id, name, status FROM anydb.org ORDER BY org_id",
    )
    .await?;
    assert!(plat_orgs.len() >= 3);
    assert!(
      exec_ok(&mut plat_sess, "SELECT org_id, db_id FROM anydb.db")
        .await?
        .iter()
        .any(|r| r[0].as_deref() == Some(&tenant_b_id.get().to_string()))
    );
    assert!(
      exec_ok(&mut plat_sess, "SELECT org_id, name FROM anydb.org_user")
        .await?
        .iter()
        .any(|r| r[0].as_deref() == Some(&tenant_b_id.get().to_string()))
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT org_id, db_id, user_id FROM anydb.db_grant"
      )
      .await?
      .len(),
      2
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT group_id, cpu_ms FROM anydb.cpu_group WHERE group_id IN (11, 22) ORDER BY group_id"
      )
      .await?,
      vec![
        vec![Some(String::from("11")), Some(String::from("2500"))],
        vec![Some(String::from("22")), Some(String::from("8000"))],
      ]
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT org_id, group_id FROM anydb.org_cpu_group ORDER BY org_id"
      )
      .await?
      .len(),
      2
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT org_id, user_id, group_id FROM anydb.user_cpu_group ORDER BY org_id"
      )
      .await?
      .len(),
      2
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT login, frozen FROM anydb.account_frozen ORDER BY login"
      )
      .await?,
      vec![
        vec![Some(String::from("freeze_a")), Some(String::from("t"))],
        vec![Some(String::from("freeze_b")), Some(String::from("t"))],
      ]
    );
    let tenant_a_str = tenant_a_id.get().to_string();
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        &format!(
          "SELECT * FROM anydb.account_frozen WHERE org_id = {}",
          tenant_a_id.get()
        )
      )
      .await?,
      vec![vec![
        Some(String::from("freeze_a")),
        Some(String::from("t")),
        Some(tenant_a_str.clone()),
      ]]
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT * FROM anydb.account_frozen WHERE login = 'freeze_a'",
      )
      .await?,
      vec![vec![
        Some(String::from("freeze_a")),
        Some(String::from("t")),
        Some(tenant_a_str.clone()),
      ]]
    );
    let bound_db_str = receipt_a.resource.db_id.get().to_string();
    let bound_role_str = bound_role.role_id.get().to_string();
    let bound_rows = exec_ok(
      &mut plat_sess,
      &format!(
        "SELECT * FROM anydb.org_user WHERE user_id = {}",
        u_bound.get()
      ),
    )
    .await?;
    assert_eq!(bound_rows.len(), 1);
    assert_eq!(
      bound_rows[0].len(),
      7,
      "SELECT * on anydb.org_user must omit write-only columns"
    );
    assert_eq!(bound_rows[0][5].as_deref(), Some(bound_db_str.as_str()));
    assert_eq!(bound_rows[0][6].as_deref(), Some(bound_role_str.as_str()));
    let bound_user_str = u_bound.get().to_string();
    let listed_rows = exec_ok(
      &mut plat_sess,
      &format!(
        "SELECT * FROM anydb.org_user WHERE org_id = {}",
        tenant_a_id.get()
      ),
    )
    .await?;
    let listed_bound = listed_rows
      .iter()
      .find(|row| row[0].as_deref() == Some(bound_user_str.as_str()))
      .expect("bound user in org_user list");
    assert_eq!(listed_bound.len(), 7);
    assert_eq!(listed_bound[5].as_deref(), Some(bound_db_str.as_str()));
    assert_eq!(listed_bound[6].as_deref(), Some(bound_role_str.as_str()));
    let db_rows = exec_ok(
      &mut plat_sess,
      &format!(
        "SELECT * FROM anydb.db WHERE db_id = {}",
        receipt_a.resource.db_id.get()
      ),
    )
    .await?;
    assert_eq!(db_rows.len(), 1);
    assert_eq!(
      db_rows[0].len(),
      7,
      "SELECT * on anydb.db must omit write-only columns"
    );
    expect_sqlstate(&mut plat_sess, "SELECT password FROM anydb.org_user", "42703").await?;
    expect_sqlstate(&mut plat_sess, "SELECT ticket FROM anydb.db", "42703").await?;
    // 2 manifests (user_id IS NULL) + 2 details (user_id IS NOT NULL) = 4 rows.
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT org_id, month, user_id, field, value FROM anydb.usage"
      )
      .await?
      .len(),
      4
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT org_id, month, field, value FROM anydb.bill"
      )
      .await?
      .len(),
      2
    );
    assert_eq!(
      exec_ok(
        &mut plat_sess,
        "SELECT org_id, month, field, value FROM anydb.payment"
      )
      .await?
      .len(),
      2
    );

    // B. Org admin sees ONLY tenant A rows across every org-scoped table.
    for sql in [
      "SELECT org_id FROM anydb.org",
      "SELECT org_id FROM anydb.db",
      "SELECT org_id FROM anydb.org_user",
      "SELECT org_id FROM anydb.db_grant",
      "SELECT org_id FROM anydb.org_cpu_group",
      "SELECT org_id FROM anydb.user_cpu_group",
      "SELECT org_id FROM anydb.usage",
      "SELECT org_id FROM anydb.bill",
      "SELECT org_id FROM anydb.payment",
    ] {
      let rows = exec_ok(&mut org_sess, sql).await?;
      assert!(!rows.is_empty(), "expected tenant A rows for `{sql}`");
      for row in &rows {
        assert_eq!(
          row[0].as_deref(),
          Some(tenant_a_str.as_str()),
          "cross-org leak on `{sql}`"
        );
      }
    }
    assert_eq!(
      exec_ok(&mut org_sess, "SELECT login, org_id FROM anydb.account_frozen").await?,
      vec![vec![
        Some(String::from("freeze_a")),
        Some(tenant_a_str.clone())
      ]]
    );
    assert_eq!(
      exec_ok(
        &mut org_sess,
        &format!(
          "SELECT login FROM anydb.account_frozen WHERE org_id = {}",
          tenant_a_id.get()
        )
      )
      .await?,
      vec![vec![Some(String::from("freeze_a"))]]
    );
    assert!(
      exec_ok(&mut org_sess, "SELECT group_id FROM anydb.cpu_group")
        .await?
        .len()
        >= 2
    );

    // C. Ordinary database-scoped user is denied (42501) on all 11 `anydb.*` tables.
    for table in [
      "org",
      "db",
      "org_user",
      "db_grant",
      "cpu_group",
      "org_cpu_group",
      "user_cpu_group",
      "account_frozen",
      "usage",
      "bill",
      "payment",
      "org_weight",
    ] {
      expect_denied(&mut user_sess, &format!("SELECT * FROM anydb.{table}")).await?;
    }

    // D. Unqualified `org` table in `public` does not collide with `anydb.org`.
    exec_ok(
      &mut plat_sess,
      "CREATE TABLE public.org (id int8, label text)",
    )
    .await?;
    exec_ok(
      &mut plat_sess,
      "INSERT INTO public.org VALUES (7, 'public_ok')",
    )
    .await?;
    assert_eq!(
      exec_ok(&mut plat_sess, "SELECT id, label FROM org").await?,
      vec![vec![
        Some(String::from("7")),
        Some(String::from("public_ok"))
      ]]
    );

    // E. Reserved `anydb` schema cannot be created or written by any session.
    expect_sqlstate(&mut plat_sess, "CREATE SCHEMA anydb", "42939").await?;
    expect_sqlstate(&mut user_sess, "CREATE SCHEMA anydb", "42939").await?;
    expect_sqlstate(&mut plat_sess, "CREATE TABLE anydb.t(a int)", "42939").await?;
    expect_sqlstate(&mut user_sess, "CREATE TABLE anydb.t(a int)", "42939").await?;

    // F. Views over `anydb.*` enforce the same privileges and keep admin rows.
    exec_ok(&mut org_sess, "CREATE SCHEMA t12").await?;
    exec_ok(
      &mut org_sess,
      "CREATE VIEW t12.v_admin_org AS SELECT * FROM anydb.org",
    )
    .await?;
    expect_denied(&mut user_sess, "SELECT * FROM t12.v_admin_org").await?;
    let org_view_rows = exec_ok(&mut org_sess, "SELECT org_id FROM t12.v_admin_org").await?;
    assert!(!org_view_rows.is_empty());
    for row in &org_view_rows {
      assert_eq!(row[0].as_deref(), Some(tenant_a_str.as_str()));
    }

    // G. `LANGUAGE sql` routines referencing `anydb.*` enforce privileges and rows.
    exec_ok(
      &mut org_sess,
      "CREATE FUNCTION t12.f_admin_org() RETURNS SETOF anydb.org LANGUAGE sql \
       AS 'SELECT * FROM anydb.org'",
    )
    .await?;
    expect_denied(&mut user_sess, "SELECT * FROM t12.f_admin_org()").await?;
    let fn_rows = exec_ok(&mut org_sess, "SELECT * FROM t12.f_admin_org()").await?;
    assert!(!fn_rows.is_empty());
    for row in &fn_rows {
      assert_eq!(row[0].as_deref(), Some(tenant_a_str.as_str()));
    }

    // H. COPY and INSERT ... SELECT subqueries check privileges before reading.
    expect_denied(
      &mut user_sess,
      "COPY (SELECT * FROM anydb.org) TO STDOUT",
    )
    .await?;
    exec_ok(
      &mut plat_sess,
      "COPY (SELECT org_id FROM anydb.org) TO STDOUT",
    )
    .await?;
    exec_ok(&mut org_sess, "CREATE TABLE t12.t_admin_copy(org_id int8)").await?;
    expect_denied(
      &mut user_sess,
      "INSERT INTO t12.t_admin_copy SELECT org_id FROM anydb.org",
    )
    .await?;
    exec_ok(
      &mut org_sess,
      "INSERT INTO t12.t_admin_copy SELECT org_id FROM anydb.org",
    )
    .await?;
    let copied = exec_ok(&mut org_sess, "SELECT count(*) FROM t12.t_admin_copy").await?;
    assert!(
      copied
        .first()
        .and_then(|row| row.first())
        .and_then(|value| value.as_deref())
        .and_then(|value| value.parse::<usize>().ok())
        .is_some_and(|count| count >= 1)
    );

    // I. `anydb.org_weight` exposes organization weights with tenant isolation.
    let weight_rows = exec_ok(
      &mut plat_sess,
      "SELECT org_id, weight FROM anydb.org_weight ORDER BY org_id",
    )
    .await?;
    assert!(weight_rows.iter().any(|row| {
      row[0].as_deref() == Some(tenant_a_str.as_str()) && row[1].as_deref() == Some("2500")
    }));
    let org_weight_rows = exec_ok(
      &mut org_sess,
      "SELECT org_id, weight FROM anydb.org_weight",
    )
    .await?;
    assert_eq!(
      org_weight_rows,
      vec![vec![
        Some(tenant_a_str.clone()),
        Some(String::from("2500"))
      ]]
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
