//! Idle-dehydration preconditions of the embedded session.

use core::str::from_utf8;
use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, UserId};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi, TransactionStatus};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn dehydration_requires_a_stateless_idle_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    sql(
      session
        .execute_simple(
          "CREATE TABLE dehydrate_probe (id int8)",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("LISTEN probe_channel", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session with LISTEN registrations must not be dehydrated"
    );
    sql(
      session
        .execute_simple("UNLISTEN *", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple("BEGIN", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "an open transaction must keep the active session alive"
    );
    sql(
      session
        .execute_simple("ROLLBACK", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(session.can_dehydrate());

    let out = sql(
      session
        .execute_simple(
          "COPY dehydrate_probe FROM STDIN",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    let copy_in = matches!(out.first(), Some(ExecOutput::CopyIn { .. }));
    drop(out);
    assert!(copy_in, "expected an open COPY FROM STDIN stream");
    assert!(
      !session.can_dehydrate(),
      "an open COPY FROM STDIN stream must not be dehydrated"
    );
    sql(session.copy_in_abort().await)?;
    assert!(session.can_dehydrate());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cpu_budget_stops_work_and_allows_a_fresh_statement() -> TestResult {
  use std::num::NonZeroU32;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let source = AbortSource::new();
    let token = source.token();
    let budget = TimeoutBudget::empty();
    engine.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
    let err = session
      .execute_simple(
        "SELECT sum(i) FROM generate_series(1, 200000) AS t(i)",
        budget,
        &token,
      )
      .await
      .err()
      .ok_or("expected CPU timeout")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert!(session.take_usage(1).sql_cpu_us >= 1000);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;

    let heavy = "SELECT sum(i) FROM generate_series(1, 200000) AS t(i)";
    sql(session.execute_simple("BEGIN", budget, &token).await)?;
    sql(session.parse("s", heavy, &[], budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    engine.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
    let err = session
      .execute_portal("p", 0, budget, &token)
      .await
      .err()
      .ok_or("expected prepared statement CPU timeout")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    sql(session.execute_simple("ROLLBACK", budget, &token).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;
    Ok(())
  }))
}

#[test]
fn embedded_usage_collection_and_hosted_limits_are_independent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let session = instance.session()?;
    let login = session.auth();
    let policy = instance.engine().cpu_policy();
    assert!(policy.limit(login.org_id, login.role_id).is_none());
    policy.enable();
    assert_eq!(
      policy.limit(login.org_id, login.role_id).map(|ms| ms.get()),
      Some(1_000)
    );
    Ok(())
  }))
}

#[test]
fn unavailable_group_policy_rolls_back_open_transaction() -> TestResult {
  use std::time::Duration;

  use anydb_base::cpu::GroupCache;

  MockRuntime::new()?.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("BEGIN").await)?;
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);
    let (cache, queue) = GroupCache::channel(Duration::from_secs(5));
    instance.engine().cpu_policy().attach(cache);
    drop(queue);
    let err = session
      .execute("SELECT 1")
      .await
      .err()
      .ok_or("expected policy outage")?;
    assert!(
      err.message.contains("CPU group policy unavailable"),
      "{err:?}"
    );
    assert_eq!(session.txn_status(), TransactionStatus::Idle);
    Ok(())
  }))
}

#[test]
fn multi_statement_charges_each_statement_and_uses_login_role() -> TestResult {
  use std::num::NonZeroU32;
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut login = auth_lookup(org, db, role).identity;
    login.user_id = Some(UserId::new(909));
    let login_role = login.role_id;
    let login_org = login.org_id;
    let login_db = login.db_id;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), login);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    engine.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
    let heavy = "SELECT sum(i) FROM generate_series(1, 200000) AS t(i)";
    let err = session
      .execute_simple(&format!("SELECT 1; {heavy}"), budget, &token)
      .await
      .err()
      .ok_or("expected CPU timeout in second statement")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    let slice = session.take_usage(1);
    assert_eq!(slice.org_id, login_org.get());
    assert_eq!(slice.db_id, login_db.get());
    assert_eq!(slice.role_id, login_role.get());
    assert_eq!(slice.user_id, 909);
    assert_eq!(slice.cpu_ns / 1000, slice.sql_cpu_us);
    assert_eq!(session.take_usage(1).cpu_ns, 0);
    assert!(slice.sql_cpu_us >= 1000);

    // The statement after the failure receives a fresh budget.
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    let out = sql(
      session
        .execute_simple("SELECT 1; SELECT 2", budget, &token)
        .await,
    )?;
    assert_eq!(out.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn suspended_portal_keeps_one_cpu_budget_across_fetches() -> TestResult {
  use std::num::NonZeroU32;
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, db, role).identity,
    );
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    sql(
      session
        .execute_simple(
          "CREATE TABLE portal_cpu_tbl (id int); INSERT INTO portal_cpu_tbl SELECT i FROM generate_series(1, 50000) t(i)",
          budget,
          &token,
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "s",
          "SELECT id FROM portal_cpu_tbl",
          &[],
          budget,
          &token,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    engine.cpu_policy().set_default(NonZeroU32::new(50).unwrap());
    let mut suspended = 0usize;
    let mut limit = None;
    for _ in 0..200_000 {
      match session.execute_portal("p", 1, budget, &token).await {
        Ok(ExecOutput::RowSet(batch)) => {
          assert!(batch.suspended, "max_row=1 must keep the portal suspended");
          suspended += 1;
        }
        Ok(other) => return Err(format!("unexpected output: {other:?}").into()),
        Err(diag) => {
          limit = Some(diag);
          break;
        }
      }
    }
    assert!(suspended > 1, "portal must resume across several fetches: {suspended}");
    let diag = limit.ok_or("expected portal CPU limit")?;
    assert_eq!(diag.sqlstate, "57014", "{diag:?}");
    assert!(diag.message.contains("CPU"), "{diag:?}");
    let slice = session.take_usage(1);
    assert!(slice.sql_cpu_us >= 50_000);
    let closed = session
      .execute_portal("p", 1, budget, &token)
      .await
      .expect_err("CPU limit must close the portal");
    assert_eq!(closed.sqlstate, "22023", "{closed:?}");
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn role_switch_keeps_billing_on_the_login_role() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let login = auth_lookup(org, db, role).identity;
    let login_role = login.role_id;
    let login_org = login.org_id;
    let login_db = login.db_id;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), login);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    sql(
      session
        .execute_simple("CREATE ROLE bob", budget, &token)
        .await,
    )?;
    sql(session.execute_simple("SET ROLE bob", budget, &token).await)?;
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;
    let slice = session.take_usage(1);
    assert_eq!(slice.role_id, login_role.get());
    assert_eq!(slice.org_id, login_org.get());
    assert_eq!(slice.db_id, login_db.get());
    assert!(slice.sql_cpu_us > 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn low_cpu_long_wait_succeeds_under_cpu_limit() -> TestResult {
  use std::num::NonZeroU32;
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    // The sleep is five times the CPU budget, so any wall-clock charging would
    // trip the limit; the budget stays well above debug-build query overhead.
    sql(
      session
        .execute_simple(
          "SELECT pg_sleep(0.5)",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await,
    )?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn billing_view_excludes_remote_storage_cpu() -> TestResult {
  use anydb_base::{EngineKind, UsageSlice};
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let login = auth_lookup(org, db, role).identity;
    let mut slice = UsageSlice::new(EngineKind::Pg, 1, login.org_id, login.db_id, login.role_id);
    slice.sql_cpu_us = 8_000;
    slice.tikv_cpu_us = 500_000;
    engine.record_usage_compaction(slice);
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), login);
    let out = sql(
      session
        .execute_simple(
          "SELECT cpu_ms FROM pg_billing_current",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await,
    )?;
    let [ExecOutput::RowSet(batch)] = out.as_slice() else {
      return Err("row set expected".into());
    };
    let text = batch.row_li[0][0]
      .and_then(|raw| from_utf8(raw).ok())
      .ok_or("cpu_ms text missing")?;
    let cpu_ms: f64 = text.parse()?;
    assert!((cpu_ms - 8.0).abs() < 1e-9, "unexpected cpu_ms {cpu_ms}");
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn each_portal_execution_receives_a_fresh_cpu_budget() -> TestResult {
  use std::num::NonZeroU32;
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    sql(
      session
        .parse(
          "s_cost",
          "SELECT sum(i) FROM generate_series(1, 30000) AS t(i)",
          &[],
          budget,
          &token,
        )
        .await,
    )?;
    let bind_req = || BindReq {
      portal: "p_cost",
      stmt: "s_cost",
      param_format_li: &[],
      param_val_li: &[],
      result_format_li: &[],
    };
    sql(session.bind(bind_req()).await)?;
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(1_000).unwrap());
    let _ = session.take_usage(1);
    sql(session.execute_portal("p_cost", 0, budget, &token).await)?;
    let single_us = session.take_usage(1).sql_cpu_us.max(1);
    // Allow 1.8x one execution: each run fits, but a reused budget would not.
    let limit_ms = u32::try_from(single_us.saturating_mul(18) / 10_000 + 1)
      .unwrap_or(u32::MAX)
      .max(1);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(limit_ms).unwrap());
    sql(session.execute_portal("p_cost", 0, budget, &token).await)?;
    sql(session.bind(bind_req()).await)?;
    sql(session.execute_portal("p_cost", 0, budget, &token).await)?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn exact_storage_transition_tracks_commit_and_rollback() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    for stmt in [
      "CREATE TABLE usage_probe (id bigint primary key, n bigint, payload text)",
      "CREATE INDEX usage_idx ON usage_probe (n) INCLUDE (payload)",
    ] {
      sql(session.execute_simple(stmt, budget, &token).await)?;
    }
    let _ = session.take_usage(1);
    let insert = "INSERT INTO usage_probe VALUES (1, 7, 'payload')";
    for stmt in ["BEGIN", insert, "ROLLBACK"] {
      sql(session.execute_simple(stmt, budget, &token).await)?;
      let _ = session.take_usage(1);
      assert!(engine.take_storage_transition_pending().is_empty());
    }
    sql(session.execute_simple(insert, budget, &token).await)?;
    let _ = session.take_usage(1);
    let created = engine.take_storage_transition_pending();
    assert_eq!(created.len(), 1);
    assert!(created[0].before.is_none());
    let after = created[0].after.ok_or("missing created holder")?;
    assert!(after.byte > "payload".len() as u64);
    sql(
      session
        .execute_simple("DELETE FROM usage_probe WHERE id = 1", budget, &token)
        .await,
    )?;
    let _ = session.take_usage(1);
    let deleted = engine.take_storage_transition_pending();
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].before, Some(after));
    assert!(deleted[0].after.is_none());
    Ok(())
  }))
}

#[test]
fn stalled_usage_ring_aggregates_locally_and_never_rejects_sql() -> TestResult {
  use anydb_usage::channel;

  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let role_id = role.role_id;
    let (sink, mut collector) = channel(1);
    let fill_sink = sink.clone_sink();
    engine.set_usage_sink(sink);
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    sql(
      session
        .execute_simple(
          "CREATE TABLE usage_ok (id bigint primary key, v text)",
          budget,
          &abort,
        )
        .await,
    )?;
    for idx in 0..5_i64 {
      sql(session.execute_simple("SELECT 1", budget, &abort).await)?;
      sql(
        session
          .execute_simple(
            &format!("INSERT INTO usage_ok VALUES ({idx}, 'payload')"),
            budget,
            &abort,
          )
          .await,
      )?;
    }
    // Fill the capacity-1 ring and verify subsequent SQL still succeeds with
    // zero rollback and never returns "usage queue full".
    let mut dummy = anydb_base::UsageSlice::new(
      anydb_base::EngineKind::Pg,
      1,
      org_id,
      db_id,
      role_id,
    );
    dummy.sql_cpu_us = 1;
    dummy.window_start_ms = 1_000;
    assert!(anydb_engine_spi::UsageSinkSpi::record_slice(
      &fill_sink, dummy
    ));
    let buffered_before = engine.local_usage_len();
    assert!(buffered_before >= 1);
    engine.flush_local_usage();
    // Ring is full: batch stays buffered locally instead of failing SQL.
    assert!(engine.local_usage_len() >= buffered_before);
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    sql(
      session
        .execute_simple("INSERT INTO usage_ok VALUES (99, 'kept')", budget, &abort)
        .await,
    )?;
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;
    sql(session.execute_simple("SELECT 2", budget, &abort).await)?;

    // Drain the blocking slot, then flush once to observe batched totals.
    let mut drained_cnt = 0_usize;
    collector.drain_limit_with(1, |_| drained_cnt += 1);
    assert_eq!(drained_cnt, 1);
    engine.flush_local_usage();
    assert_eq!(engine.local_usage_len(), 0);
    let mut total_cpu_ns = 0_u64;
    let mut batch_slice_cnt = 0_usize;
    collector.drain_limit_with(8, |s| {
      total_cpu_ns = total_cpu_ns.saturating_add(s.cpu_ns);
      batch_slice_cnt += 1;
    });
    assert!(batch_slice_cnt >= 1);
    assert!(total_cpu_ns > 0);
    Ok(())
  }))
}

#[test]
fn dehydration_blocks_a_session_with_a_temporary_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple(
          "CREATE TEMP TABLE tmp (id int); INSERT INTO tmp VALUES (1);",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session owning temporary tables must not be dehydrated"
    );
    let rows = sql(
      session
        .execute_simple("SELECT id FROM tmp", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(matches!(rows.first(), Some(ExecOutput::RowSet(_))));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dehydration_blocks_a_session_with_sql_prepare() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple(
          "PREPARE p1 AS SELECT 1",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session with SQL PREPARE statements must not be dehydrated"
    );
    let rows = sql(
      session
        .execute_simple("EXECUTE p1", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(matches!(rows.first(), Some(ExecOutput::RowSet(_))));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dehydration_blocks_a_session_with_sequence_currval() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    assert!(session.can_dehydrate());

    sql(
      session
        .execute_simple(
          "CREATE SEQUENCE seq_a",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    sql(
      session
        .execute_simple(
          "SELECT nextval('seq_a')",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(
      !session.can_dehydrate(),
      "a session with sequence session state must not be dehydrated"
    );
    // The session keeps its sequence counter across idle time, so the next
    // call continues from the previously allocated value.
    let rows = sql(
      session
        .execute_simple(
          "SELECT nextval('seq_a')",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    assert!(matches!(rows.first(), Some(ExecOutput::RowSet(_))));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
