//! End-to-end integration tests for `pg_cron`-compatible functions and system views:
//! `cron.schedule`, `cron.schedule_in_database`, `cron.unschedule`, `cron.job`,
//! `cron.job_run_details`, `worker:///path` syntax, expression validation, and tenant isolation.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, QueryOutcome,
  auth::try_auth_lookup,
  sql::cron::{StoredCronRun, record_cron_run},
};
use anydb_pg_err::{SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_QUERY_CANCELED};
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn pg_cron_schedule_unschedule_views_and_tenant_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org_a, db_a, role_a) = engine
      .seed(
        "cron_org_a",
        "cron_db_a",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("cron_org_b", "cron_db_b", "bob", TimeoutCeiling::default())
      .await?;
    let kv = engine.kv_backend();
    let org_a_id = org_a.tenant_id;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );

    // Invalid cron expression is rejected.
    assert!(
      try_exec(
        &mut sess_a,
        "SELECT cron.schedule('bad_job', 'not-a-cron', 'SELECT 1')",
      )
      .await
      .is_err()
    );

    // Schedule plain SQL job (2-arg form).
    let r1 = exec(
      &mut sess_a,
      "SELECT cron.schedule('*/5 * * * *', 'DELETE FROM expired_tok')",
    )
    .await?;
    let job_id_1: u64 = cell(&r1, 0, 0).parse()?;

    // Schedule worker:///path job (3-arg named form).
    let r2 = exec(
      &mut sess_a,
      "SELECT cron.schedule('cert_scan', '* * * * *', 'worker:///ops/cert/scan')",
    )
    .await?;
    let job_id_2: u64 = cell(&r2, 0, 0).parse()?;
    assert_ne!(job_id_1, job_id_2);

    // Schedule into an explicit database.
    let r3 = exec(
      &mut sess_a,
      "SELECT cron.schedule_in_database('nightly_cleanup', '0 3 * * *', 'VACUUM', 'ops_db')",
    )
    .await?;
    let job_id_3: u64 = cell(&r3, 0, 0).parse()?;

    // Re-scheduling an existing named job updates it in place (same jobid).
    let r2_upd = exec(
      &mut sess_a,
      "SELECT cron.schedule('cert_scan', '*/2 * * * *', 'worker:///ops/cert/scan')",
    )
    .await?;
    assert_eq!(cell(&r2_upd, 0, 0).parse::<u64>()?, job_id_2);

    // `cron.job` exposes all 3 jobs for tenant A with exact columns.
    let jobs_a = exec(
      &mut sess_a,
      "SELECT jobid, schedule, command, database, active, jobname FROM cron.job ORDER BY jobid",
    )
    .await?;
    assert_eq!(jobs_a.row_li.len(), 3);
    assert_eq!(cell(&jobs_a, 1, 1), "*/2 * * * *");
    assert_eq!(cell(&jobs_a, 1, 2), "worker:///ops/cert/scan");
    assert_eq!(cell(&jobs_a, 1, 5), "cert_scan");
    assert_eq!(cell(&jobs_a, 2, 3), "ops_db");

    // Tenant B sees zero jobs from tenant A.
    let jobs_b = exec(&mut sess_b, "SELECT jobid FROM cron.job").await?;
    assert!(jobs_b.row_li.is_empty());

    // Record a run detail row and inspect `cron.job_run_details`.
    record_cron_run(
      kv,
      &StoredCronRun {
        job_id: job_id_2,
        run_id: 1,
        tenant_id: org_a_id,
        job_pid: 42,
        db_name: String::from("cron_db_a"),
        username: String::from("alice"),
        command: String::from("worker:///ops/cert/scan"),
        status: String::from("succeeded"),
        return_message: Some(String::from("ok")),
        start_time: 1_700_000_000,
        end_time: 1_700_000_001,
      },
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|d| d.message.to_string())?;
    let runs_a = exec(
      &mut sess_a,
      "SELECT jobid, runid, status, return_message, start_time, end_time FROM cron.job_run_details",
    )
    .await?;
    assert_eq!(runs_a.row_li.len(), 1);
    assert_eq!(cell(&runs_a, 0, 0).parse::<u64>()?, job_id_2);
    assert_eq!(cell(&runs_a, 0, 1).parse::<i64>()?, 1_700_000_000);
    assert_eq!(cell(&runs_a, 0, 2), "succeeded");
    assert_eq!(cell(&runs_a, 0, 3), "ok");
    assert_eq!(cell(&runs_a, 0, 4).parse::<i64>()?, 1_700_000_000_000_000);
    assert_eq!(cell(&runs_a, 0, 5).parse::<i64>()?, 1_700_000_001_000_000);
    let runs_b = exec(&mut sess_b, "SELECT jobid FROM cron.job_run_details").await?;
    assert!(runs_b.row_li.is_empty());

    // Unschedule by id and by name.
    let u1 = exec(&mut sess_a, &format!("SELECT cron.unschedule({job_id_1})")).await?;
    assert_eq!(cell(&u1, 0, 0), "t");
    let u2 = exec(&mut sess_a, "SELECT cron.unschedule('cert_scan')").await?;
    assert_eq!(cell(&u2, 0, 0), "t");
    let u3 = exec(&mut sess_a, "SELECT cron.unschedule('nonexistent')").await?;
    assert_eq!(cell(&u3, 0, 0), "f");

    let rem = exec(&mut sess_a, "SELECT jobid FROM cron.job").await?;
    assert_eq!(rem.row_li.len(), 1);
    assert_eq!(cell(&rem, 0, 0).parse::<u64>()?, job_id_3);

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rel_cron_store_over_1024_jobs_list_and_unschedule_parity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "cron_1024_org",
        "cron_1024_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );

    // Schedule 1050 unnamed jobs (>1024) plus a named tail job so RelCronStore::list_job
    // must traverse all pages without truncating at 1024.
    for idx in 0..1050_usize {
      let _ = exec(
        &mut sess,
        &format!("SELECT cron.schedule('* * * * *', 'SELECT {idx}')"),
      )
      .await?;
    }
    let tail_1 = exec(
      &mut sess,
      "SELECT cron.schedule('tail_1051', '0 4 * * *', 'SELECT 1051')",
    )
    .await?;
    let tail_id: u64 = cell(&tail_1, 0, 0).parse()?;

    // Re-scheduling by name must look up all >1024 jobs via RelCronStore::list_job and reuse tail_id.
    let tail_2 = exec(
      &mut sess,
      "SELECT cron.schedule('tail_1051', '5 4 * * *', 'SELECT 1052')",
    )
    .await?;
    assert_eq!(cell(&tail_2, 0, 0).parse::<u64>()?, tail_id);

    let all_jobs = exec(&mut sess, "SELECT jobid FROM cron.job ORDER BY jobid").await?;
    assert_eq!(all_jobs.row_li.len(), 1051);
    assert_eq!(cell(&all_jobs, 1050, 0).parse::<u64>()?, tail_id);

    // Unschedule by name at index >1024 must succeed.
    let removed = exec(&mut sess, "SELECT cron.unschedule('tail_1051')").await?;
    assert_eq!(cell(&removed, 0, 0), "t");
    let after_jobs = exec(&mut sess, "SELECT count(*) FROM cron.job").await?;
    assert_eq!(cell(&after_jobs, 0, 0), "1050");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_cron_record_run_respects_budget_and_state_machine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "cron_run_org",
        "cron_run_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let kv = engine.kv_backend();
    let org_id = org.tenant_id;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );
    let sched = exec(
      &mut sess,
      "SELECT cron.schedule('state_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let job_id: u64 = cell(&sched, 0, 0).parse()?;

    let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
    let err = record_cron_run(
      kv.clone(),
      &StoredCronRun {
        job_id,
        run_id: 1,
        tenant_id: org_id,
        job_pid: 10,
        db_name: String::from("cron_run_db"),
        username: String::from("alice"),
        command: String::from("SELECT 1"),
        status: String::from("succeeded"),
        return_message: None,
        start_time: 1_700_000_100,
        end_time: 1_700_000_105,
      },
      expired,
    )
    .await
    .unwrap_err();
    assert_eq!(err.sqlstate, SQLSTATE_QUERY_CANCELED);
    let empty_runs = exec(&mut sess, "SELECT jobid FROM cron.job_run_details").await?;
    assert!(empty_runs.row_li.is_empty());

    // Start a running lease using microsecond timestamps.
    record_cron_run(
      kv.clone(),
      &StoredCronRun {
        job_id,
        run_id: 1_700_000_200,
        tenant_id: org_id,
        job_pid: 11,
        db_name: String::from("cron_run_db"),
        username: String::from("alice"),
        command: String::from("SELECT 1"),
        status: String::from("running"),
        return_message: None,
        start_time: 1_700_000_200_000_000,
        end_time: 0,
      },
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|d| d.message.to_string())?;

    // A competing running write at the same fire_sec must not overwrite the active lease.
    let conflict = record_cron_run(
      kv.clone(),
      &StoredCronRun {
        job_id,
        run_id: 1_700_000_200,
        tenant_id: org_id,
        job_pid: 12,
        db_name: String::from("cron_run_db"),
        username: String::from("alice"),
        command: String::from("SELECT 1"),
        status: String::from("running"),
        return_message: None,
        start_time: 1_700_000_200_000_000,
        end_time: 0,
      },
      TimeoutBudget::empty(),
    )
    .await
    .unwrap_err();
    assert_eq!(conflict.sqlstate, SQLSTATE_LOCK_NOT_AVAILABLE);

    // Completing the active run transitions cleanly to succeeded with microsecond end_time.
    record_cron_run(
      kv,
      &StoredCronRun {
        job_id,
        run_id: 1_700_000_200,
        tenant_id: org_id,
        job_pid: 11,
        db_name: String::from("cron_run_db"),
        username: String::from("alice"),
        command: String::from("SELECT 1"),
        status: String::from("succeeded"),
        return_message: Some(String::from("done")),
        start_time: 1_700_000_200_000_000,
        end_time: 1_700_000_203_000_000,
      },
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|d| d.message.to_string())?;

    let details = exec(
      &mut sess,
      "SELECT status, return_message, start_time, end_time FROM cron.job_run_details",
    )
    .await?;
    assert_eq!(details.row_li.len(), 1);
    assert_eq!(cell(&details, 0, 0), "succeeded");
    assert_eq!(cell(&details, 0, 1), "done");
    assert_eq!(cell(&details, 0, 2).parse::<i64>()?, 1_700_000_200_000_000);
    assert_eq!(cell(&details, 0, 3).parse::<i64>()?, 1_700_000_203_000_000);

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
