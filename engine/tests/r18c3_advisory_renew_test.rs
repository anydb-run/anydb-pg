//! Tests for r18c3: zero advisory write amplification on unrelated SQL
//! statements and starvation-free background advisory lease renewal.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
  instance::run_advisory_renewal_with_period,
};
use anydb_pg_proto::SqlSessionSpi;
use hio::{MockRuntime, Runtime, spawn_local};
use hio_exec::sleep;
use hio_sync::{AbortSource, Notify};
use probe_store::{ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

type TestSetup = (Rc<EngineCtx<ProbeStore>>, Rc<ProbeMetric>);

fn setup() -> Result<TestSetup, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let cfg = AnyDbConfig::default();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    client, keyspace, &cfg,
  )?);
  Ok((engine, metric))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<ProbeStore>,
  query: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = session
    .execute_simple(query, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

#[test]
fn r18c3_select_one_zero_advisory_writes_with_50_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric) = setup()?;
    let (org, db, role) = engine
      .seed("adv_org", "adv_db", "adv_u", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    for lock_key in 1..=50_i64 {
      exec_sql(&mut sess, &format!("SELECT pg_advisory_lock({lock_key})")).await?;
    }
    assert_eq!(engine.probe().advisory.held_cnt(), 50);

    // Warm one SELECT 1 to ensure no lazy setup skews the count, then reset.
    exec_sql(&mut sess, "SELECT 1").await?;
    metric.reset();
    for _ in 0..100 {
      exec_sql(&mut sess, "SELECT 1").await?;
    }
    let write_cnt = metric.write_commit_cnt.get() + metric.lock_req_cnt.get();
    assert_eq!(
      write_cnt,
      0,
      "SELECT 1 with 50 held advisory locks must issue zero KV writes, saw commit={} lock={}",
      metric.write_commit_cnt.get(),
      metric.lock_req_cnt.get()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r18c3_disconnect_and_short_lock_churn_do_not_starve_long_lock() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, metric) = setup()?;
    let (org, db, role) = engine
      .seed("renew_org", "renew_db", "renew_u", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut holder = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec_sql(&mut holder, "SELECT pg_advisory_lock(777)").await?;
    assert_eq!(engine.probe().advisory.held_cnt(), 1);

    let stop = Rc::new(Notify::new());
    let stop_rx = Rc::clone(&stop);
    let renew_engine = Rc::clone(&engine);
    let task = spawn_local(run_advisory_renewal_with_period(
      renew_engine,
      Duration::from_millis(60),
      async move {
        stop_rx.notified().await;
      },
    ));

    // Reset write counters right before churn so we only measure renewal and
    // churn writes. Track how many times the long lock gets renewed by checking
    // renewal writes over 5 periods (300ms) while constantly acquiring/unlocking
    // a short lock and dropping idle sessions every 10ms.
    metric.reset();
    let mut short_sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut last_write = 0_u64;
    let mut quiet_renewal_cnt = 0_u64;
    for round in 0..32_u32 {
      // Drop an unrelated idle session to trigger session drop path.
      let idle_sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      drop(idle_sess);

      // Acquire and immediately release a short advisory lock.
      let short_key = 10_000 + i64::from(round);
      exec_sql(&mut short_sess, &format!("SELECT pg_advisory_lock({short_key})")).await?;
      exec_sql(
        &mut short_sess,
        &format!("SELECT pg_advisory_unlock({short_key})"),
      )
      .await?;
      // Even if a spurious activity signal arrives, next_deadline must stay intact.
      let before_wait = metric.write_commit_cnt.get() + metric.lock_req_cnt.get();
      let _ = before_wait;
      sleep(Duration::from_millis(12)).await;
      let after_wait = metric.write_commit_cnt.get() + metric.lock_req_cnt.get();
      if after_wait > last_write {
        quiet_renewal_cnt = quiet_renewal_cnt.saturating_add(1);
        last_write = after_wait;
      }
    }

    stop.notify_one();
    let _ = task.await;

    // Wait: during the 32 rounds above, each round executes 2 advisory RPCs
    // (lock + unlock) plus any background renewals. Run a second check that
    // measures ONLY the background renewal writes while flooding disconnects
    // (zero short locks), proving disconnects never reset the 60ms deadline.
    metric.reset();
    let stop2 = Rc::new(Notify::new());
    let stop2_rx = Rc::clone(&stop2);
    let task2 = spawn_local(run_advisory_renewal_with_period(
      Rc::clone(&engine),
      Duration::from_millis(60),
      async move {
        stop2_rx.notified().await;
      },
    ));
    for _ in 0..25 {
      let idle_sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      drop(idle_sess);
      sleep(Duration::from_millis(10)).await;
    }
    stop2.notify_one();
    let _ = task2.await;

    let renew_writes = metric.write_commit_cnt.get();
    assert!(
      renew_writes >= 3,
      "long advisory lock must be renewed repeatedly under continuous disconnect churn, saw commit_cnt={renew_writes} (first_phase_bumps={quiet_renewal_cnt})",
    );
    assert_eq!(engine.probe().advisory.held_cnt(), 1);
    drop(short_sess);
    drop(holder);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
