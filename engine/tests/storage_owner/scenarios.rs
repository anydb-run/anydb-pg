use super::*;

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

