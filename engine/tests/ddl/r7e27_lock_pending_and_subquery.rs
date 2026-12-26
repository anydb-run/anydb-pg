//! Regression coverage for `r7e27`: failed table-lock transitions stay inside
//! the owning session, and FROM/expression subquery lock modes match the
//! calibrated PostgreSQL table-lock collection rules.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::MeshLockWake;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use ddl_error::run_err;
use ddl_query::run;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  ddl_error, ddl_query,
  shared_mock::{GatePoint, SharedMockClient},
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type SharedSession = EmbedSqlSession<SharedMockClient>;
type MockSession = EmbedSqlSession<ScopedMemKvStore>;

async fn exec_shared(session: &mut SharedSession, sql: &str) -> Result<(), (String, String)> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Ok(()),
    Err(diag) => Err((diag.sqlstate.to_string(), diag.message.to_string())),
  }
}

fn expect_ok(res: Result<(), (String, String)>, label: &str) {
  if let Err((code, message)) = res {
    panic!("expected success for {label}: {code} {message}");
  }
}

fn expect_sqlstate(res: Result<(), (String, String)>, sqlstate: &str, label: &str) {
  match res {
    Err((code, message)) => assert_eq!(code, sqlstate, "{label}: {message}"),
    Ok(()) => panic!("expected {sqlstate} for {label}"),
  }
}

async fn shared_pair()
-> Result<(SharedMockClient, SharedSession, SharedSession), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let client = SharedMockClient::new(cluster, keyspace);
  let wake = Rc::new(MeshLockWake::new()?);
  let engine = Rc::new(EngineCtx::from_backend_with_wake(
    client.clone(),
    &cfg,
    1,
    wake,
  )?);
  let (org, db, role) = engine
    .seed("r7e27_org", "r7e27_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let s2 = EmbedSqlSession::new(engine, auth);
  Ok((client, s1, s2))
}

async fn mock_pair() -> Result<(MockSession, MockSession), Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("r7e27_org", "r7e27_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let s2 = EmbedSqlSession::new(engine, auth);
  Ok((s1, s2))
}

#[test]
fn failed_release_does_not_block_other_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, mut s1, mut s2) = shared_pair().await?;
    expect_ok(
      exec_shared(&mut s1, "CREATE TABLE t (id int4)").await,
      "create t",
    );
    expect_ok(exec_shared(&mut s1, "BEGIN").await, "begin");
    expect_ok(
      exec_shared(&mut s1, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await,
      "lock t",
    );

    // The commit's release fails once and leaves a session-scoped retry.
    client.arm_fault_current(GatePoint::Prewrite);
    // A second fault would hit an unrelated session that flushed engine-wide.
    client.arm_fault_current(GatePoint::Prewrite);
    let commit_res = exec_shared(&mut s1, "COMMIT").await;
    assert!(commit_res.is_err(), "commit release failure must surface");

    // Another session on the same engine must not flush or surface s1's retry.
    expect_ok(exec_shared(&mut s2, "SELECT 1").await, "unrelated session");
    expect_ok(exec_shared(&mut s2, "BEGIN").await, "s2 begin");
    expect_sqlstate(
      exec_shared(&mut s2, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await,
      "55P03",
      "s1 durable lock remains before retry",
    );
    expect_ok(exec_shared(&mut s2, "ROLLBACK").await, "s2 rollback");

    // The owning session sees the failure, then its next retry clears it.
    let retry_res = exec_shared(&mut s1, "SELECT 1").await;
    assert!(
      retry_res.is_err(),
      "owning session retry failure must surface"
    );
    expect_ok(
      exec_shared(&mut s1, "SELECT 1").await,
      "owning session retry succeeds",
    );

    expect_ok(exec_shared(&mut s2, "BEGIN").await, "s2 begin after retry");
    expect_ok(
      exec_shared(&mut s2, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await,
      "lock released after retry",
    );
    expect_ok(
      exec_shared(&mut s2, "ROLLBACK").await,
      "s2 rollback after retry",
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn failed_downgrade_cleans_up_stronger_lock_on_disconnect() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, mut s1, mut s2) = shared_pair().await?;
    expect_ok(
      exec_shared(&mut s1, "CREATE TABLE t (id int4)").await,
      "create t",
    );
    expect_ok(exec_shared(&mut s1, "BEGIN").await, "begin");
    expect_ok(
      exec_shared(&mut s1, "LOCK TABLE t IN SHARE MODE").await,
      "lock share",
    );
    expect_ok(exec_shared(&mut s1, "SAVEPOINT s").await, "savepoint");
    expect_ok(
      exec_shared(&mut s1, "LOCK TABLE t IN EXCLUSIVE MODE").await,
      "lock exclusive",
    );
    client.arm_fault_current(GatePoint::Prewrite);
    let rollback_res = exec_shared(&mut s1, "ROLLBACK TO SAVEPOINT s").await;
    assert!(
      rollback_res.is_err(),
      "injected downgrade failure must surface"
    );

    // The durable row is still EXCLUSIVE while local state is SHARE. Dropping
    // the session must delete that stronger row instead of leaving a lock.
    drop(s1);
    expect_ok(exec_shared(&mut s2, "SELECT 1").await, "orphan cleanup");
    expect_ok(exec_shared(&mut s2, "BEGIN").await, "s2 begin");
    expect_ok(
      exec_shared(&mut s2, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await,
      "lock released after disconnect",
    );
    expect_ok(exec_shared(&mut s2, "ROLLBACK").await, "s2 rollback");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn exclusive_conflicts(
  s1: &mut MockSession,
  s2: &mut MockSession,
  query: &str,
) -> TestResult {
  run(s1, "BEGIN").await?;
  run(s1, query).await?;
  run(s2, "BEGIN").await?;
  let err = run_err(s2, "LOCK TABLE public.u IN EXCLUSIVE MODE NOWAIT").await?;
  assert_eq!(err.sqlstate, "55P03", "{query}");
  run(s2, "ROLLBACK").await?;
  run(s1, "ROLLBACK").await?;
  Ok(())
}

async fn exclusive_available(
  s1: &mut MockSession,
  s2: &mut MockSession,
  query: &str,
) -> TestResult {
  run(s1, "BEGIN").await?;
  run(s1, query).await?;
  run(s2, "BEGIN").await?;
  run(s2, "LOCK TABLE public.u IN EXCLUSIVE MODE NOWAIT").await?;
  run(s2, "ROLLBACK").await?;
  run(s1, "ROLLBACK").await?;
  Ok(())
}

#[test]
fn subquery_lock_modes_follow_calibrated_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (mut s1, mut s2) = mock_pair().await?;
    run(&mut s1, "CREATE TABLE public.t (id int4)").await?;
    run(&mut s1, "CREATE TABLE public.u (id int4)").await?;
    run(&mut s1, "INSERT INTO public.u VALUES (1)").await?;

    // A plain SELECT FROM subquery only takes AccessShare on its base table.
    exclusive_available(&mut s1, &mut s2, "SELECT * FROM (SELECT * FROM public.u) s").await?;

    // Outer FOR UPDATE/FOR SHARE propagate RowShare into a pull-up FROM
    // subquery, conflicting with LOCK TABLE EXCLUSIVE.
    exclusive_conflicts(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT * FROM public.u) s FOR UPDATE",
    )
    .await?;
    exclusive_conflicts(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT * FROM public.u) s FOR SHARE",
    )
    .await?;

    // A FROM subquery's own FOR UPDATE still takes RowShare on its table.
    exclusive_conflicts(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT * FROM public.u FOR UPDATE) s",
    )
    .await?;

    // Non-pull-up aggregate and set-operation subqueries do not propagate.
    exclusive_available(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT count(*) AS c FROM public.u) s FOR UPDATE",
    )
    .await?;
    exclusive_available(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT id FROM public.u UNION ALL SELECT id FROM public.u) s FOR UPDATE",
    )
    .await?;

    // Pull-up still propagates through plain target expressions.
    exclusive_conflicts(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT id + 1 AS x FROM public.u) s FOR UPDATE",
    )
    .await?;

    // Builtin, catalog and unrecognized function calls cannot be confirmed as
    // scalar at lock collection time, so they conservatively keep AccessShare.
    exclusive_available(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT unnest(ARRAY[1, 2]) AS x FROM public.u) s FOR UPDATE",
    )
    .await?;
    exclusive_available(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT (aclexplode('{}'::aclitem[])).grantee AS g FROM public.u) s FOR UPDATE",
    )
    .await?;
    run(
      &mut s1,
      "CREATE FUNCTION public.r7e37_scalar(v int4) RETURNS int4 LANGUAGE sql AS $$ SELECT v $$",
    )
    .await?;
    exclusive_available(
      &mut s1,
      &mut s2,
      "SELECT * FROM (SELECT public.r7e37_scalar(id) AS x FROM public.u) s FOR UPDATE",
    )
    .await?;

    // Expression subqueries stay AccessShare unless they request row locking.
    exclusive_available(
      &mut s1,
      &mut s2,
      "SELECT (SELECT count(*) FROM public.u) FROM public.t FOR UPDATE",
    )
    .await?;
    exclusive_conflicts(
      &mut s1,
      &mut s2,
      "SELECT (SELECT count(*) FROM public.u FOR UPDATE) FROM public.t",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
