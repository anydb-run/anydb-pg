//! Database DDL keeps the usage owner aligned across create, alter and drop.

use std::{error, rc::Rc};

use anydb_base::{MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_type::EngineId;
use anydb_usage::{
  SUBJECT_DB, UsageRow, UsageStore, UsageTarget, delta_to_usage_row, encode_usage_delta_row,
  encode_usage_meta_delta_row, meta_delta_to_row, usage_delta_key, usage_meta_delta_key,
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
  let role = engine
    .get_role_by_name(org_id, name, TimeoutBudget::empty())
    .await?
    .ok_or("created role missing")?;
  Ok(UserId::new(role.role_id.get()))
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
    let org_id = OrgId::new(org.tenant_id);
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    let owner = create_bound_role(&engine, &mut admin, org_id, "owner_u").await?;
    let next_owner = create_bound_role(&engine, &mut admin, org_id, "next_u").await?;
    run_sql(&mut admin, "CREATE DATABASE owned_db OWNER owner_u").await?;

    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineId::PG);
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
    let raw_row = delta_to_usage_row(
      org_id.get(),
      SUBJECT_DB,
      db_id.get(),
      EngineId::PG,
      hour,
      RawUsageDelta::new(1, 2, 8_192),
    );
    let meta_row = meta_delta_to_row(
      org_id.get(),
      db_id.get(),
      1,
      2,
      hour,
      MetaUsageDelta::new(1_024, 1, 2, 3),
    );
    let rows = vec![
      UsageRow::from_parts(
        target,
        &usage_delta_key(
          org_id.get(),
          SUBJECT_DB,
          db_id.get(),
          EngineId::PG.get(),
          hour,
        ),
        &encode_usage_delta_row(&raw_row)?,
      ),
      UsageRow::from_parts(
        target,
        &usage_meta_delta_key(org_id.get(), db_id.get(), 1, 2, hour),
        &encode_usage_meta_delta_row(&meta_row)?,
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
    let org_id = OrgId::new(org.tenant_id);
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let owner = create_bound_role(&engine, &mut admin, org_id, "early_u").await?;
    let next_owner = create_bound_role(&engine, &mut admin, org_id, "later_u").await?;
    run_sql(&mut admin, "CREATE DATABASE early_db OWNER early_u").await?;
    run_sql(&mut admin, "ALTER DATABASE early_db OWNER TO later_u").await?;

    let db_id = engine
      .probe()
      .kv
      .get_database_by_name(org_id, "early_db", TimeoutBudget::empty())
      .await?
      .ok_or("early_db missing")?
      .db_id;
    let store = engine.usage_store()?;
    let abort_source = AbortSource::new();
    let summary = store
      .read_db_summary(
        UsageTarget::Engine(EngineId::PG),
        org_id,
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
