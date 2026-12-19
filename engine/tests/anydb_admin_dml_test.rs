//! E2E DML, `usage_gap_recover`, permission enforcement, and cross-DB shared `<prefix>_sys` tests.

use anydb_base::{DatabaseId, UserId};
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc, str::from_utf8};

use anydb_admin_core::{
  AdminIdentity, Bill, BillAdminSpi, BillStatus, Decimal, FrozenAdminSpi, GroupAdminSpi,
  OrgAdminSpi, Payment, TiKvAdminPlane, UsageReading, UserAdminSpi, UserBill,
};
use anydb_admin_core::spi::{UsageKeyReq, UsageVersionReq};
use anydb_base::{EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DEFAULT_ORG, seed_org_id};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_usage::{
  HOUR_MS, SYS_USAGE_STORAGE_GAP, StorageGapKind, TiKvUsageStore, UsageOwner, UsageStore as _,
  UsageTarget, channel_pair, table_range,
};
use hio::{MockRuntime, time::try_set_wall_clock_us};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn platform_identity(org_id: OrgId) -> AdminIdentity {
  AdminIdentity {
    org_id,
    org_name: String::from("sys"),
    role_id: RoleId::new(1),
    role_name: String::from("root"),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

async fn run_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<(Vec<Vec<Option<String>>>, String), (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out_li.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => {
      let rows = batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect();
      Ok((rows, batch.cmd_tag.to_string()))
    }
    Some(ExecOutput::Command { cmd_tag }) => Ok((Vec::new(), cmd_tag.to_string())),
    _ => Ok((Vec::new(), String::new())),
  }
}

async fn exec_ok(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  run_sql(session, sql)
    .await
    .map(|(rows, _)| rows)
    .map_err(|(state, msg)| format!("sql `{sql}` failed ({state}): {msg}").into())
}

async fn exec_with_tag(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<(Vec<Vec<Option<String>>>, String), Box<dyn error::Error>> {
  run_sql(session, sql)
    .await
    .map_err(|(state, msg)| format!("sql `{sql}` failed ({state}): {msg}").into())
}

async fn expect_denied(session: &mut EmbedSqlSession<MockTiKvClient>, sql: &str) -> TestResult {
  let (sqlstate, msg) = run_sql(session, sql)
    .await
    .expect_err("expected insufficient privilege");
  assert_eq!(sqlstate, "42501", "unexpected error for `{sql}`: {msg}");
  Ok(())
}


async fn exec_extended_ok(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
  params: &[&str],
) -> Result<(Vec<Vec<Option<String>>>, String), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let val_li: Vec<Option<&[u8]>> = params.iter().map(|p| Some(p.as_bytes())).collect();
  session
    .parse("s_a11", sql, &[], TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("parse `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  session
    .bind(BindReq {
      portal: "p_a11",
      stmt: "s_a11",
      param_format_li: &[],
      param_val_li: &val_li,
      result_format_li: &[],
    })
    .await
    .map_err(|diag| format!("bind `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  let out = session
    .execute_portal("p_a11", 0, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("execute `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  match out {
    ExecOutput::RowSet(batch) => {
      let rows = batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect();
      Ok((rows, batch.cmd_tag.to_string()))
    }
    ExecOutput::Command { cmd_tag } => Ok((Vec::new(), cmd_tag.to_string())),
    _ => Ok((Vec::new(), String::new())),
  }
}

fn sq(text: &str) -> String {
  text.replace('\'', "''")
}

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

#[test]
fn r11a2_account_frozen_requires_org_and_scopes_unfreeze() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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

// ---------------------------------------------------------------------------
// r10a10: real admin database provisioning and trusted usage receipts
// ---------------------------------------------------------------------------

use anydb_admin_core::UsageAdminSpi as _;
use anydb_catalog::Catalog;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_org::TiKvOrgStore;
use anydb_pg_engine::PgOrgAuth;
use anydb_pg_proto::{
  ClientExchange, SCRAM_DEFAULT_ITERATION, ScramError, ServerExchange, ServerSecret,
};

type ProvisionOut = (
  Rc<EngineCtx<MockTiKvClient>>,
  MockTiKvClient,
  TiKvOrgStore<MockTiKvClient>,
);

fn admin_provision_engine(cluster: &MockCluster) -> Result<ProvisionOut, Box<dyn error::Error>> {
  let sys_cfg = AnyDbConfig {
    keyspace: String::from("anydb_sys_r10a10"),
    ..AnyDbConfig::default()
  };
  let pg_cfg = AnyDbConfig {
    keyspace: String::from("anydb_pg_r10a10"),
    ..AnyDbConfig::default()
  };
  let sys_ks = support::resolve_keyspace(cluster, &sys_cfg)?;
  let pg_ks = support::resolve_keyspace(cluster, &pg_cfg)?;
  assert_ne!(
    pg_ks.id().get(),
    1,
    "provisioning test requires a non-default data keyspace id"
  );
  let pg_client = MockTiKvClient::new(cluster.clone(), pg_ks);
  let sys_client = MockTiKvClient::new(cluster.clone(), sys_ks);
  let engine = Rc::new(EngineCtx::from_backends(
    pg_client.clone(),
    sys_client,
    &pg_cfg,
  )?);
  let store = engine.org_store()?;
  Ok((engine, pg_client, store))
}

#[test]
fn anydb_db_insert_provisions_real_pg_database_and_scram_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (engine, pg_client, store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(DEFAULT_ORG, "sys_db", "plat_root", TimeoutCeiling::default())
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
      .find(|role| {
        role.engine == EngineKind::Pg && role.user_id == Some(default_uid)
      })
      .expect("dedicated database role");
    assert_eq!(role.name.as_str(), format!("db_{db_raw}"));
    let verifier = role.scram_verifier().expect("scram verifier").to_vec();
    let secret = ServerSecret::parse(from_utf8(&verifier)?)?;
    assert!(secret.iteration_count() >= SCRAM_DEFAULT_ITERATION);

    let mut server = ServerExchange::with_nonce_text(&secret, "server-nonce")?;
    let mut client = ClientExchange::with_nonce_text(role.name.as_str(), "secret123", "client-nonce")?;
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
    let cluster = MockCluster::new();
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
    let reading = UsageReading::from_cumulative(mid_ms, 500_000, 4096, 86_400_000);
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

// ---------------------------------------------------------------------------
// r10a11: admin SQL transaction, extended protocol and DML semantics
// ---------------------------------------------------------------------------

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
