//! End-to-end PostgreSQL exact storage ownership tests.

mod support;

use std::{error, rc::Rc};

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling, Tso, UserId};
use anydb_pg_engine::{AnyDbBuilder, EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_store::usage_owner_prefix;
use anydb_usage::{HOUR_MS, StoragePeriod, StorageUsage, UsageOwner};
use hio::{MockRuntime, time::try_set_wall_clock_us};
use hio_sync::AbortSource;

use crate::support::SimEngine;

type TestResult = Result<(), Box<dyn error::Error>>;

const MINUTE_MS: u64 = 60_000;
const MOCK_BASE_MS: u64 = 1_000_000;

fn clock_ms(ms: u64) {
  try_set_wall_clock_us(ms * 1_000).expect("wall clock");
}

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn owner(org_id: anydb_base::OrgId, db_id: anydb_base::DatabaseId, user: u64) -> UsageOwner {
  UsageOwner {
    org_id,
    engine: EngineKind::Pg,
    db_id,
    user_id: Some(UserId::new(user)),
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AfterWrite {
  Idle,
  Delete,
  Truncate,
  DropTable,
}

struct Outcome {
  first: StorageUsage,
  second: StorageUsage,
}

async fn gib_scenario() -> Result<Outcome, Box<dyn error::Error>> {
  clock_ms(10 * HOUR_MS);
  let mut instance = support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
  cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut auth_a = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
  auth_a.user_id = Some(UserId::new(101));
  let mut auth_b = auth_a.clone();
  auth_b.user_id = Some(UserId::new(102));
  let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
  let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new().token();
  sql(
    session_a
      .execute_simple(
        "CREATE TABLE gib_t (id bigint primary key, payload text)",
        budget,
        &token,
      )
      .await,
  )?;
  for id in 1_u64..=64 {
    let stmt = format!("INSERT INTO gib_t VALUES ({id}, repeat('x', 16000000))");
    sql(session_a.execute_simple(&stmt, budget, &token).await)?;
  }
  cluster.advance_physical_ms(30 * MINUTE_MS);
  clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
  sql(
    session_b
      .execute_simple("DELETE FROM gib_t WHERE id >= 1", budget, &token)
      .await,
  )?;
  cluster.advance_physical_ms(30 * MINUTE_MS);
  clock_ms(11 * HOUR_MS);
  instance.infra_tick().await?;
  let store = instance.engine().usage_store()?;
  let period = StoragePeriod {
    begin_hour: 10,
    end_hour: 11,
    confirmed_until_hour: 11,
    opening_byte: 0,
  };
  let first = store
    .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
    .await?;
  let second = store
    .storage_usage(owner(org.org_id, db.db_id, 102), period, budget, &token)
    .await?;
  drop(session_a);
  drop(session_b);
  instance.shutdown().await?;
  Ok(Outcome { first, second })
}

async fn scenario(
  with_index: bool,
  after_write: AfterWrite,
) -> Result<Outcome, Box<dyn error::Error>> {
  clock_ms(10 * HOUR_MS);
  let mut instance = support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
  cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut auth_a = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
  auth_a.user_id = Some(UserId::new(101));
  let mut auth_b = auth_a.clone();
  auth_b.user_id = Some(UserId::new(102));
  let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
  let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new().token();
  sql(
    session_a
      .execute_simple(
        "CREATE TABLE owner_t (id bigint primary key, n bigint, payload text)",
        budget,
        &token,
      )
      .await,
  )?;
  if with_index {
    sql(
      session_a
        .execute_simple(
          "CREATE INDEX owner_idx ON owner_t (n) INCLUDE (payload)",
          budget,
          &token,
        )
        .await,
    )?;
  }
  sql(
    session_a
      .execute_simple(
        "INSERT INTO owner_t VALUES (1, 7, 'payload')",
        budget,
        &token,
      )
      .await,
  )?;
  if after_write != AfterWrite::Idle {
    cluster.advance_physical_ms(30 * MINUTE_MS);
    clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
    let stmt = match after_write {
      AfterWrite::Delete => "DELETE FROM owner_t WHERE id = 1",
      AfterWrite::Truncate => "TRUNCATE owner_t",
      AfterWrite::DropTable => "DROP TABLE owner_t",
      AfterWrite::Idle => unreachable!(),
    };
    sql(session_b.execute_simple(stmt, budget, &token).await)?;
  }
  let tail_ms = if after_write == AfterWrite::Idle {
    HOUR_MS
  } else {
    30 * MINUTE_MS
  };
  cluster.advance_physical_ms(tail_ms);
  clock_ms(11 * HOUR_MS);
  instance.infra_tick().await?;
  let store = instance.engine().usage_store()?;
  let period = StoragePeriod {
    begin_hour: 10,
    end_hour: 11,
    confirmed_until_hour: 11,
    opening_byte: 0,
  };
  let first = store
    .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
    .await?;
  let second = store
    .storage_usage(owner(org.org_id, db.db_id, 102), period, budget, &token)
    .await?;
  // A second flush must not bill or replay the same transitions twice.
  instance.infra_tick().await?;
  assert_eq!(
    store
      .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
      .await?,
    first
  );
  drop(session_a);
  drop(session_b);
  instance.shutdown().await?;
  Ok(Outcome { first, second })
}

#[test]
fn two_sessions_delete_charges_original_owner_until_delete() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let idle = scenario(true, AfterWrite::Idle).await?;
    assert_eq!(idle.second, StorageUsage::default());
    assert!(idle.first.closing_byte > 0);
    assert_eq!(
      idle.first.byte_ms,
      u128::from(idle.first.closing_byte) * u128::from(HOUR_MS)
    );

    let deleted = scenario(true, AfterWrite::Delete).await?;
    assert_eq!(deleted.second, StorageUsage::default());
    assert_eq!(deleted.first.closing_byte, 0);
    assert_eq!(
      deleted.first.byte_ms,
      u128::from(idle.first.closing_byte) * u128::from(HOUR_MS / 2)
    );
    Ok(())
  }))
}

#[test]
fn index_bytes_follow_the_row_owner() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let plain = scenario(false, AfterWrite::Idle).await?;
    let indexed = scenario(true, AfterWrite::Idle).await?;
    assert!(
      indexed.first.closing_byte > plain.first.closing_byte,
      "index entry bytes must be included"
    );
    let deleted = scenario(true, AfterWrite::Delete).await?;
    assert_eq!(deleted.first.closing_byte, 0);
    assert_eq!(deleted.second, StorageUsage::default());
    assert_eq!(
      deleted.first.byte_ms,
      u128::from(indexed.first.closing_byte) * u128::from(HOUR_MS / 2)
    );
    Ok(())
  }))
}

#[test]
fn rollback_does_not_bill_storage() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    clock_ms(10 * HOUR_MS);
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
    cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    for stmt in [
      "CREATE TABLE rollback_t (id bigint primary key, payload text)",
      "BEGIN",
      "INSERT INTO rollback_t VALUES (1, 'rolled back')",
      "ROLLBACK",
    ] {
      sql(session.execute_simple(stmt, budget, &token).await)?;
    }
    cluster.advance_physical_ms(HOUR_MS);
    clock_ms(11 * HOUR_MS);
    instance.infra_tick().await?;
    let store = instance.engine().usage_store()?;
    let usage = store
      .storage_usage(
        owner(org.org_id, db.db_id, 101),
        StoragePeriod {
          begin_hour: 10,
          end_hour: 11,
          confirmed_until_hour: 11,
          opening_byte: 0,
        },
        budget,
        &token,
      )
      .await?;
    assert_eq!(usage, StorageUsage::default());
    drop(session);
    instance.shutdown().await?;
    Ok(())
  }))
}

#[test]
fn truncate_and_drop_table_charge_the_original_owner() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let idle = scenario(true, AfterWrite::Idle).await?;
    for action in [AfterWrite::Truncate, AfterWrite::DropTable] {
      let ended = scenario(true, action).await?;
      assert_eq!(ended.first.closing_byte, 0);
      assert_eq!(ended.second, StorageUsage::default());
      assert_eq!(
        ended.first.byte_ms,
        u128::from(idle.first.closing_byte) * u128::from(HOUR_MS / 2)
      );
    }
    Ok(())
  }))
}

#[test]
fn multi_page_owner_records_are_cleared_by_drop_table() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    clock_ms(10 * HOUR_MS);
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
    cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    sql(
      session
        .execute_simple(
          "CREATE TABLE owner_t (id bigint primary key, n bigint, payload text)",
          budget,
          &token,
        )
        .await,
    )?;
    let mut insert = String::from("INSERT INTO owner_t VALUES ");
    for id in 0..1_100_i64 {
      if id > 0 {
        insert.push(',');
      }
      insert.push_str(&format!("({id},{id},'p')"));
    }
    sql(session.execute_simple(&insert, budget, &token).await)?;
    cluster.advance_physical_ms(30 * MINUTE_MS);
    clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
    sql(
      session
        .execute_simple("DROP TABLE owner_t", budget, &token)
        .await,
    )?;
    let codec = cluster.codec("anydb").map_err(|err| format!("{err}"))?;
    let owner_prefix = codec.pack_key(&usage_owner_prefix(&[]));
    let mut owner_end = owner_prefix.clone();
    *owner_end.last_mut().ok_or("empty owner prefix")? += 1;
    let ts = cluster.tso_one();
    assert!(
      cluster
        .scan_range(&owner_prefix, &owner_end, ts, 1)
        .is_empty(),
      "drop table must clear every owner record page"
    );
    cluster.advance_physical_ms(30 * MINUTE_MS);
    clock_ms(11 * HOUR_MS);
    instance.infra_tick().await?;
    let store = instance.engine().usage_store()?;
    let usage = store
      .storage_usage(
        owner(org.org_id, db.db_id, 101),
        StoragePeriod {
          begin_hour: 10,
          end_hour: 11,
          confirmed_until_hour: 11,
          opening_byte: 0,
        },
        budget,
        &token,
      )
      .await?;
    assert_eq!(usage.closing_byte, 0);
    drop(session);
    instance.shutdown().await?;
    Ok(())
  }))
}

#[test]
fn one_gib_two_sessions_delete_charges_original_owner_half_hour() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let deleted = gib_scenario().await?;
    assert_eq!(deleted.first.closing_byte, 0);
    assert_eq!(deleted.second, StorageUsage::default());
    assert_eq!(deleted.first.byte_ms % u128::from(HOUR_MS / 2), 0);
    assert!(
      deleted.first.byte_ms / u128::from(HOUR_MS / 2) >= 1_000_000_000,
      "the deleted object set must encode at least 1 GB"
    );
    Ok(())
  }))
}

#[test]
fn drop_database_charges_the_original_owner_until_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let idle = db_drop_scenario(false).await?;
    let dropped = db_drop_scenario(true).await?;
    assert_eq!(dropped.first.closing_byte, 0);
    assert_eq!(dropped.second, StorageUsage::default());
    assert_eq!(
      dropped.first.byte_ms,
      u128::from(idle.first.closing_byte) * u128::from(HOUR_MS / 2)
    );
    Ok(())
  }))
}

#[test]
fn restart_does_not_double_bill_storage() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    clock_ms(10 * HOUR_MS);
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let engine = instance.engine_handle();
    let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
    cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    for stmt in [
      "CREATE TABLE restart_t (id bigint primary key, payload text)",
      "INSERT INTO restart_t VALUES (1, 'payload')",
    ] {
      sql(session.execute_simple(stmt, budget, &token).await)?;
    }
    cluster.advance_physical_ms(HOUR_MS);
    clock_ms(11 * HOUR_MS);
    instance.infra_tick().await?;
    let period = StoragePeriod {
      begin_hour: 10,
      end_hour: 11,
      confirmed_until_hour: 11,
      opening_byte: 0,
    };
    let before = instance
      .engine()
      .usage_store()?
      .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
      .await?;
    drop(session);
    instance.shutdown().await?;
    let engine2 = engine.clone_core(&cfg)?;
    let mut restarted: support::MockInstance = AnyDbBuilder::new(cfg)
      .build_with_engine(engine2, Tso::ZERO, Rc::new(cluster))
      .await?;
    restarted.infra_tick().await?;
    let after = restarted
      .engine()
      .usage_store()?
      .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
      .await?;
    assert_eq!(after, before);
    restarted.shutdown().await?;
    Ok(())
  }))
}

#[test]
fn concurrent_read_committed_update_locks_owner_record() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    clock_ms(10 * HOUR_MS);
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
    cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut auth_a = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
    auth_a.user_id = Some(UserId::new(101));
    let mut auth_b = auth_a.clone();
    auth_b.user_id = Some(UserId::new(102));
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    for stmt in [
      "CREATE TABLE rc_owner_t (id bigint primary key, payload text)",
      "INSERT INTO rc_owner_t VALUES (1, 'first')",
    ] {
      sql(session_a.execute_simple(stmt, budget, &token).await)?;
    }
    for stmt in ["BEGIN", "SELECT payload FROM rc_owner_t WHERE id = 1"] {
      sql(session_a.execute_simple(stmt, budget, &token).await)?;
    }
    sql(
      session_b
        .execute_simple(
          "UPDATE rc_owner_t SET payload = 'second' WHERE id = 1",
          budget,
          &token,
        )
        .await,
    )?;
    for stmt in [
      "UPDATE rc_owner_t SET payload = 'third' WHERE id = 1",
      "COMMIT",
    ] {
      sql(session_a.execute_simple(stmt, budget, &token).await)?;
    }
    cluster.advance_physical_ms(HOUR_MS);
    clock_ms(11 * HOUR_MS);
    instance.infra_tick().await?;
    let store = instance.engine().usage_store()?;
    let period = StoragePeriod {
      begin_hour: 10,
      end_hour: 11,
      confirmed_until_hour: 11,
      opening_byte: 0,
    };
    let usage_a = store
      .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
      .await?;
    let usage_b = store
      .storage_usage(owner(org.org_id, db.db_id, 102), period, budget, &token)
      .await?;
    assert!(usage_a.closing_byte > 0);
    assert_eq!(
      usage_a.byte_ms,
      u128::from(usage_a.closing_byte) * u128::from(HOUR_MS)
    );
    assert_eq!(usage_b, StorageUsage::default());
    drop(session_a);
    drop(session_b);
    instance.shutdown().await?;
    Ok(())
  }))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MatViewAction {
  Idle,
  Refresh,
  RefreshNoData,
}

async fn matview_scenario(action: MatViewAction) -> Result<Outcome, Box<dyn error::Error>> {
  clock_ms(10 * HOUR_MS);
  let mut instance = support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
  cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut auth_a = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
  auth_a.user_id = Some(UserId::new(101));
  let mut auth_b = auth_a.clone();
  auth_b.user_id = Some(UserId::new(102));
  let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
  let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new().token();
  for stmt in [
    "CREATE TABLE mv_src (id bigint primary key, payload text)",
    "INSERT INTO mv_src VALUES (1, 'payload')",
    "CREATE MATERIALIZED VIEW mv_owner AS SELECT id, payload FROM mv_src",
  ] {
    sql(session_a.execute_simple(stmt, budget, &token).await)?;
  }
  if action != MatViewAction::Idle {
    cluster.advance_physical_ms(30 * MINUTE_MS);
    clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
    let stmt = match action {
      MatViewAction::Refresh => "REFRESH MATERIALIZED VIEW mv_owner",
      MatViewAction::RefreshNoData => "REFRESH MATERIALIZED VIEW mv_owner WITH NO DATA",
      MatViewAction::Idle => unreachable!(),
    };
    sql(session_b.execute_simple(stmt, budget, &token).await)?;
  }
  let tail_ms = if action == MatViewAction::Idle {
    HOUR_MS
  } else {
    30 * MINUTE_MS
  };
  cluster.advance_physical_ms(tail_ms);
  clock_ms(11 * HOUR_MS);
  instance.infra_tick().await?;
  let store = instance.engine().usage_store()?;
  let period = StoragePeriod {
    begin_hour: 10,
    end_hour: 11,
    confirmed_until_hour: 11,
    opening_byte: 0,
  };
  let first = store
    .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
    .await?;
  let second = store
    .storage_usage(owner(org.org_id, db.db_id, 102), period, budget, &token)
    .await?;
  drop(session_a);
  drop(session_b);
  instance.shutdown().await?;
  Ok(Outcome { first, second })
}

async fn rekey_scenario(rekey: bool) -> Result<Outcome, Box<dyn error::Error>> {
  clock_ms(10 * HOUR_MS);
  let mut instance = support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
  cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut auth_a = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
  auth_a.user_id = Some(UserId::new(101));
  let mut auth_b = auth_a.clone();
  auth_b.user_id = Some(UserId::new(102));
  let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
  let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new().token();
  for stmt in [
    "CREATE TABLE rekey_t (id bigint, payload text)",
    "INSERT INTO rekey_t VALUES (1, 'payload')",
  ] {
    sql(session_a.execute_simple(stmt, budget, &token).await)?;
  }
  if rekey {
    cluster.advance_physical_ms(30 * MINUTE_MS);
    clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
    sql(
      session_b
        .execute_simple("ALTER TABLE rekey_t ADD PRIMARY KEY (id)", budget, &token)
        .await,
    )?;
  }
  let tail_ms = if rekey { 30 * MINUTE_MS } else { HOUR_MS };
  cluster.advance_physical_ms(tail_ms);
  clock_ms(11 * HOUR_MS);
  instance.infra_tick().await?;
  let store = instance.engine().usage_store()?;
  let period = StoragePeriod {
    begin_hour: 10,
    end_hour: 11,
    confirmed_until_hour: 11,
    opening_byte: 0,
  };
  let first = store
    .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
    .await?;
  let second = store
    .storage_usage(owner(org.org_id, db.db_id, 102), period, budget, &token)
    .await?;
  drop(session_a);
  drop(session_b);
  instance.shutdown().await?;
  Ok(Outcome { first, second })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IndexAction {
  Plain,
  Indexed,
  CreateHalf,
  DropHalf,
}

async fn index_scenario(action: IndexAction) -> Result<Outcome, Box<dyn error::Error>> {
  clock_ms(10 * HOUR_MS);
  let mut instance = support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
  cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut auth_a = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
  auth_a.user_id = Some(UserId::new(101));
  let mut auth_b = auth_a.clone();
  auth_b.user_id = Some(UserId::new(102));
  let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
  let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new().token();
  for stmt in [
    "CREATE TABLE idx_t (id bigint primary key, n bigint, payload text)",
    "INSERT INTO idx_t VALUES (1, 7, 'payload')",
  ] {
    sql(session_a.execute_simple(stmt, budget, &token).await)?;
  }
  if matches!(action, IndexAction::Indexed | IndexAction::DropHalf) {
    sql(
      session_b
        .execute_simple(
          "CREATE INDEX idx_t_n ON idx_t (n) INCLUDE (payload)",
          budget,
          &token,
        )
        .await,
    )?;
  }
  match action {
    IndexAction::CreateHalf => {
      cluster.advance_physical_ms(30 * MINUTE_MS);
      clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
      sql(
        session_b
          .execute_simple(
            "CREATE INDEX idx_t_n ON idx_t (n) INCLUDE (payload)",
            budget,
            &token,
          )
          .await,
      )?;
      cluster.advance_physical_ms(30 * MINUTE_MS);
    }
    IndexAction::DropHalf => {
      cluster.advance_physical_ms(30 * MINUTE_MS);
      clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
      sql(
        session_b
          .execute_simple("DROP INDEX idx_t_n", budget, &token)
          .await,
      )?;
      cluster.advance_physical_ms(30 * MINUTE_MS);
    }
    IndexAction::Plain | IndexAction::Indexed => {
      cluster.advance_physical_ms(HOUR_MS);
    }
  }
  clock_ms(11 * HOUR_MS);
  instance.infra_tick().await?;
  let store = instance.engine().usage_store()?;
  let period = StoragePeriod {
    begin_hour: 10,
    end_hour: 11,
    confirmed_until_hour: 11,
    opening_byte: 0,
  };
  let first = store
    .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
    .await?;
  let second = store
    .storage_usage(owner(org.org_id, db.db_id, 102), period, budget, &token)
    .await?;
  drop(session_a);
  drop(session_b);
  instance.shutdown().await?;
  Ok(Outcome { first, second })
}

#[test]
fn matview_refresh_destroys_old_rows_and_repopulates_new_owner_bytes() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let idle = matview_scenario(MatViewAction::Idle).await?;
    assert!(idle.first.closing_byte > 0);
    assert_eq!(idle.second, StorageUsage::default());
    let refreshed = matview_scenario(MatViewAction::Refresh).await?;
    assert!(refreshed.second.closing_byte > 0);
    assert_eq!(
      refreshed.first.closing_byte,
      idle.first.closing_byte - refreshed.second.closing_byte
    );
    assert_eq!(
      refreshed.first.byte_ms,
      u128::from(refreshed.first.closing_byte) * u128::from(HOUR_MS)
        + u128::from(refreshed.second.closing_byte) * u128::from(HOUR_MS / 2)
    );
    let truncated = matview_scenario(MatViewAction::RefreshNoData).await?;
    assert_eq!(truncated.second, StorageUsage::default());
    assert_eq!(
      truncated.first.closing_byte,
      idle.first.closing_byte - refreshed.second.closing_byte
    );
    assert_eq!(
      truncated.first.byte_ms,
      u128::from(truncated.first.closing_byte) * u128::from(HOUR_MS)
        + u128::from(idle.first.closing_byte - truncated.first.closing_byte)
          * u128::from(HOUR_MS / 2)
    );
    Ok(())
  }))
}

#[test]
fn rekey_ephemeral_commit_transfers_storage_to_authenticated_owner() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let idle = rekey_scenario(false).await?;
    assert!(idle.first.closing_byte > 0);
    assert_eq!(
      idle.first.byte_ms,
      u128::from(idle.first.closing_byte) * u128::from(HOUR_MS)
    );
    let rekeyed = rekey_scenario(true).await?;
    assert_eq!(rekeyed.first.closing_byte, 0);
    assert!(rekeyed.first.byte_ms > 0);
    assert!(rekeyed.second.closing_byte > 0);
    assert_eq!(
      rekeyed.second.byte_ms,
      u128::from(rekeyed.second.closing_byte) * u128::from(HOUR_MS / 2)
    );
    Ok(())
  }))
}

#[test]
fn create_and_drop_index_update_existing_row_owner_bytes() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let plain = index_scenario(IndexAction::Plain).await?;
    let indexed = index_scenario(IndexAction::Indexed).await?;
    assert_eq!(plain.second, StorageUsage::default());
    assert_eq!(indexed.second, StorageUsage::default());
    assert!(indexed.first.closing_byte > plain.first.closing_byte);
    let index_bytes = indexed.first.closing_byte - plain.first.closing_byte;
    let created_late = index_scenario(IndexAction::CreateHalf).await?;
    assert_eq!(created_late.second, StorageUsage::default());
    assert_eq!(created_late.first.closing_byte, indexed.first.closing_byte);
    assert_eq!(
      created_late.first.byte_ms,
      u128::from(plain.first.closing_byte) * u128::from(HOUR_MS)
        + u128::from(index_bytes) * u128::from(HOUR_MS / 2)
    );
    let dropped = index_scenario(IndexAction::DropHalf).await?;
    assert_eq!(dropped.second, StorageUsage::default());
    assert_eq!(dropped.first.closing_byte, plain.first.closing_byte);
    assert_eq!(dropped.first.byte_ms, created_late.first.byte_ms);
    Ok(())
  }))
}

async fn db_drop_scenario(drop_at_half_hour: bool) -> Result<Outcome, Box<dyn error::Error>> {
  clock_ms(10 * HOUR_MS);
  let mut instance = support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
  cluster.advance_physical_ms(10 * HOUR_MS - MOCK_BASE_MS);
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let (_, other_db, _) = engine
    .seed("acme", "other_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut auth = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
  auth.user_id = Some(UserId::new(101));
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  let mut admin = EmbedSqlSession::new(
    Rc::clone(&engine),
    auth_lookup(org.clone(), other_db, role).identity,
  );
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new().token();
  for stmt in [
    "CREATE TABLE owner_db_t (id bigint primary key, payload text)",
    "INSERT INTO owner_db_t VALUES (1, 'payload')",
  ] {
    sql(session.execute_simple(stmt, budget, &token).await)?;
  }
  if drop_at_half_hour {
    cluster.advance_physical_ms(30 * MINUTE_MS);
    clock_ms(10 * HOUR_MS + 30 * MINUTE_MS);
    sql(
      admin
        .execute_simple("DROP DATABASE acme_db WITH (FORCE)", budget, &token)
        .await,
    )?;
  }
  let tail_ms = if drop_at_half_hour {
    30 * MINUTE_MS
  } else {
    HOUR_MS
  };
  cluster.advance_physical_ms(tail_ms);
  clock_ms(11 * HOUR_MS);
  instance.infra_tick().await?;
  let store = instance.engine().usage_store()?;
  let period = StoragePeriod {
    begin_hour: 10,
    end_hour: 11,
    confirmed_until_hour: 11,
    opening_byte: 0,
  };
  let first = store
    .storage_usage(owner(org.org_id, db.db_id, 101), period, budget, &token)
    .await?;
  let second = store
    .storage_usage(owner(org.org_id, db.db_id, 102), period, budget, &token)
    .await?;
  drop(session);
  drop(admin);
  instance.shutdown().await?;
  Ok(Outcome { first, second })
}
