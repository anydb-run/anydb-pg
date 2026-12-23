//! End-to-end integration tests for `pg_cron`-compatible functions and system views:
//! `cron.schedule`, `cron.schedule_in_database`, `cron.unschedule`, `cron.job`,
//! `cron.job_run_details`, `worker:///path` syntax, expression validation, and tenant isolation.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  EmbedSqlSession, QueryOutcome, auth::auth_lookup,
  sql::cron::{StoredCronRun, record_cron_run},
};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

#[path = "support/mod.rs"]
mod support;
#[path = "support/simple.rs"]
mod simple;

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
      .seed("cron_org_a", "cron_db_a", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("cron_org_b", "cron_db_b", "bob", TimeoutCeiling::default())
      .await?;
    let kv = engine.kv_backend();
    let org_a_id = org_a.tenant_id;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org_a, db_a, role_a).identity.clone(),
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org_b, db_b, role_b).identity.clone(),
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
      "SELECT jobid, runid, status, return_message FROM cron.job_run_details",
    )
    .await?;
    assert_eq!(runs_a.row_li.len(), 1);
    assert_eq!(cell(&runs_a, 0, 0).parse::<u64>()?, job_id_2);
    assert_eq!(cell(&runs_a, 0, 2), "succeeded");
    assert_eq!(cell(&runs_a, 0, 3), "ok");
    let runs_b = exec(&mut sess_b, "SELECT jobid FROM cron.job_run_details").await?;
    assert!(runs_b.row_li.is_empty());

    // Unschedule by id and by name.
    let u1 = exec(
      &mut sess_a,
      &format!("SELECT cron.unschedule({job_id_1})"),
    )
    .await?;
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
