//! Database DDL keeps the usage owner aligned across create, alter and drop.

use std::{error, rc::Rc};

use anydb_base::{EngineKind, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use anydb_usage::{
  MetaUsageKey, RawUsageKey, UsageRow, UsageStore, UsageTarget, encode_meta_delta,
  encode_raw_delta, meta_ledger_key, raw_hourly_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  stmt: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(stmt, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn create_bound_role(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  org_id: OrgId,
  name: &str,
) -> Result<UserId, Box<dyn error::Error>> {
  run_sql(session, &format!("CREATE ROLE {name} LOGIN")).await?;
  let store = engine.org_store()?;
  let budget = TimeoutBudget::empty();
  let (user, _) = store.create_user(org_id, name, None, budget).await?;
  let role = store
    .get_role_by_name(org_id, EngineKind::Pg, name, budget)
    .await?
    .ok_or("created role missing")?;
  store
    .bind_login(org_id, user.user_id, EngineKind::Pg, role.role_id, budget)
    .await?;
  Ok(user.user_id)
}

#[test]
fn ddl_database_owner_registers_transfers_and_retires_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, admin_role) = engine
      .seed("owner_org", "owner_db", "admin", Default::default())
      .await?;
    let org_id = org.org_id;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, db, admin_role).identity,
    );

    let owner = create_bound_role(&engine, &mut admin, org_id, "owner_u").await?;
    let next_owner = create_bound_role(&engine, &mut admin, org_id, "next_u").await?;
    run_sql(&mut admin, "CREATE DATABASE owned_db OWNER owner_u").await?;

    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let db_id = engine
      .probe()
      .kv
      .get_database_by_name(org_id, "owned_db", budget)
      .await?
      .ok_or("owned_db missing")?
      .db_id;
    let registered = store
      .read_db_summary(target, org_id, db_id, budget, &abort)
      .await?
      .ok_or("registered summary missing")?;
    assert_eq!(registered.owner_user_id, owner.get());

    let hour = 100_u64;
    let raw_key = raw_hourly_key(&RawUsageKey {
      hour,
      org_id: org_id.get(),
      db_id: db_id.get(),
      user_id: owner.get(),
      node_id: 1,
      boot_epoch: 2,
    });
    let meta_key = meta_ledger_key(&MetaUsageKey {
      hour,
      org_id: org_id.get(),
      db_id: db_id.get(),
      node_id: 1,
      boot_epoch: 2,
    });
    let rows = vec![
      UsageRow::from_parts(
        target,
        raw_key.as_slice(),
        &encode_raw_delta(RawUsageDelta::new(1, 2, 8_192)),
      ),
      UsageRow::from_parts(
        target,
        meta_key.as_slice(),
        &encode_meta_delta(MetaUsageDelta::new(1_024, 1, 2, 3)),
      ),
    ];
    store.write_target(target, &rows, budget, &abort).await?;
    store
      .fold_sealed_hours([target], hour + 1, budget, &abort)
      .await?;

    let summary = store
      .read_db_summary(target, org_id, db_id, budget, &abort)
      .await?
      .ok_or("folded summary")?;
    assert_eq!(summary.owner_user_id, owner.get());
    assert_eq!((summary.data_byte, summary.meta_byte), (8_192, 1_024));
    let owner_space = store
      .read_user_space(target, org_id, owner, budget, &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(owner_space.total_byte(), 9_216);
    assert_eq!(owner_space.db_cnt, 1);
    let zero_space = store
      .read_user_space(target, org_id, UserId::new(0), budget, &abort)
      .await?
      .map_or(0, |space| space.total_byte());
    assert_eq!(zero_space, 0);
    let org_before = store
      .read_org_space(target, org_id, budget, &abort)
      .await?
      .ok_or("org space")?;
    assert_eq!(org_before.total_byte(), 9_216);

    run_sql(&mut admin, "ALTER DATABASE owned_db OWNER TO next_u").await?;
    let moved = store
      .read_db_summary(target, org_id, db_id, budget, &abort)
      .await?
      .ok_or("moved summary")?;
    assert_eq!(moved.owner_user_id, next_owner.get());
    let old_space = store
      .read_user_space(target, org_id, owner, budget, &abort)
      .await?
      .ok_or("old space")?;
    assert_eq!(old_space.total_byte(), 0);
    let new_space = store
      .read_user_space(target, org_id, next_owner, budget, &abort)
      .await?
      .ok_or("new space")?;
    assert_eq!(new_space.total_byte(), 9_216);
    let org_moved = store
      .read_org_space(target, org_id, budget, &abort)
      .await?
      .ok_or("org moved")?;
    assert_eq!(org_moved.total_byte(), org_before.total_byte());

    run_sql(&mut admin, "DROP DATABASE owned_db").await?;
    assert!(
      store
        .read_db_summary(target, org_id, db_id, budget, &abort)
        .await?
        .is_none()
    );
    let new_after = store
      .read_user_space(target, org_id, next_owner, budget, &abort)
      .await?
      .ok_or("new after drop")?;
    assert_eq!(new_after.total_byte(), 0);
    let org_final = store
      .read_org_space(target, org_id, budget, &abort)
      .await?
      .ok_or("org final")?;
    assert_eq!(org_final.data_byte, 0);
    assert_eq!(org_final.meta_byte, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_owner_before_first_fold_moves_registered_pointer() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, admin_role) = engine
      .seed("owner_org2", "owner_db2", "admin", Default::default())
      .await?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db, admin_role).identity,
    );
    let owner = create_bound_role(&engine, &mut admin, org.org_id, "early_u").await?;
    let next_owner = create_bound_role(&engine, &mut admin, org.org_id, "later_u").await?;
    run_sql(&mut admin, "CREATE DATABASE early_db OWNER early_u").await?;
    run_sql(&mut admin, "ALTER DATABASE early_db OWNER TO later_u").await?;

    let db_id = engine
      .probe()
      .kv
      .get_database_by_name(org.org_id, "early_db", TimeoutBudget::empty())
      .await?
      .ok_or("early_db missing")?
      .db_id;
    let store = engine.usage_store()?;
    let abort_source = AbortSource::new();
    let summary = store
      .read_db_summary(
        UsageTarget::Engine(EngineKind::Pg),
        org.org_id,
        db_id,
        TimeoutBudget::empty(),
        &abort_source.token(),
      )
      .await?
      .ok_or("summary missing")?;
    assert_eq!(summary.owner_user_id, next_owner.get());
    assert_ne!(summary.owner_user_id, owner.get());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
