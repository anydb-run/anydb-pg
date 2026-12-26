//! PostgreSQL database unique name key: concurrent create, dialect
//! normalization, cross-org isolation, rename, drop-recreate and rollback.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup, engine::normalize_db_name,
};
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::SimEngine;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn run_sql(session: &mut EmbedSqlSession<ScopedMemKvStore>, stmt: &str) -> PgResult<()> {
  let abort = AbortSource::new();
  let token = abort.token();
  session
    .execute_simple(stmt, TimeoutBudget::empty(), &token)
    .await
    .map(|_| ())
}

#[test]
fn concurrent_create_database_across_cores_allows_one_winner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let eng_a = Rc::new(support::mock_engine(&cfg)?);
    let eng_b = Rc::new(eng_a.clone_node(&cfg)?);
    let (org, db, role) = eng_a
      .seed("conc_t", "postgres", "admin", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&eng_a), auth.clone());
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&eng_b), auth);

    let (res_a, res_b) = hio::join(
      run_sql(&mut sess_a, "CREATE DATABASE shared_db"),
      run_sql(&mut sess_b, "CREATE DATABASE shared_db"),
    )
    .await;

    let ok_cnt = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(ok_cnt, 1, "only one concurrent CREATE DATABASE may succeed");
    let err = res_a
      .err()
      .or_else(|| res_b.err())
      .ok_or("expected duplicate error")?;
    assert_eq!(err.sqlstate, "42P04");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pg_dialect_normalization_cross_org_rename_drop_and_rollback() -> TestResult {
  assert_eq!(normalize_db_name("MyDb"), "MyDb");
  assert_eq!(normalize_db_name(&"x".repeat(80)).len(), 63);

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let eng_a = Rc::new(support::mock_engine(&cfg)?);
    let eng_b = Rc::new(eng_a.clone_node(&cfg)?);
    let (org_a, db_a, role_a) = eng_a
      .seed("org_a", "postgres", "admin", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = eng_b
      .seed("org_b", "postgres", "admin", TimeoutCeiling::default())
      .await?;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&eng_a),
      try_auth_lookup(org_a.clone(), db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&eng_b),
      try_auth_lookup(org_b, db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    // Unquoted identifiers fold to lowercase; quoted identifiers preserve case.
    sql(run_sql(&mut sess_a, "CREATE DATABASE AppDb").await)?;
    let dup = run_sql(&mut sess_a, "CREATE DATABASE appdb")
      .await
      .expect_err("unquoted AppDb and appdb fold to the same name");
    assert_eq!(dup.sqlstate, "42P04");

    sql(run_sql(&mut sess_a, r#"CREATE DATABASE "AppDb""#).await)?;

    // Names exceeding NAMEDATALEN - 1 (63 bytes) truncate to the same key.
    let long_a = format!(r#"CREATE DATABASE "{}1""#, "p".repeat(63));
    let long_b = format!(r#"CREATE DATABASE "{}2""#, "p".repeat(63));
    sql(run_sql(&mut sess_a, &long_a).await)?;
    let long_dup = run_sql(&mut sess_a, &long_b)
      .await
      .expect_err("truncated 63-byte identifiers must collide");
    assert_eq!(long_dup.sqlstate, "42P04");

    // Another org can create the exact same database name independently.
    sql(run_sql(&mut sess_b, "CREATE DATABASE appdb").await)?;

    // `ALTER DATABASE ... RENAME TO ...` checks conflicts, rejects active DB,
    // and releases the old name for immediate reuse (even when `seed_id` of the
    // old name stays held by the renamed database).
    let active_err = run_sql(
      &mut sess_a,
      "ALTER DATABASE postgres RENAME TO postgres_new",
    )
    .await
    .expect_err("renaming the open database must fail");
    assert_eq!(active_err.sqlstate, "55006");

    let rename_conflict = run_sql(&mut sess_a, r#"ALTER DATABASE appdb RENAME TO "AppDb""#)
      .await
      .expect_err("rename onto existing quoted name must fail");
    assert_eq!(rename_conflict.sqlstate, "42P04");

    sql(run_sql(&mut sess_a, "ALTER DATABASE appdb RENAME TO renamed_db").await)?;
    sql(run_sql(&mut sess_a, "CREATE DATABASE appdb").await)?;

    // Dropping removes both `db_key` and `db_name_key`, allowing recreation.
    sql(run_sql(&mut sess_a, "DROP DATABASE renamed_db").await)?;
    sql(run_sql(&mut sess_a, "CREATE DATABASE renamed_db").await)?;

    // Failed creation (missing template) rolls back cleanly without keeping `db_name_key`.
    let tpl_err = run_sql(
      &mut sess_a,
      "CREATE DATABASE rollback_db TEMPLATE missing_tpl",
    )
    .await
    .expect_err("missing template must fail");
    assert_eq!(tpl_err.sqlstate, "3D000");

    // Failed role update rolls back database creation including `db_name_key`.
    let fail_create = run_sql(
      &mut sess_a,
      "CREATE DATABASE rollback_db OWNER missing_owner",
    )
    .await
    .expect_err("missing owner must fail");
    assert_eq!(fail_create.sqlstate, "42704");
    sql(run_sql(&mut sess_a, "CREATE DATABASE rollback_db").await)?;

    let found = eng_a
      .probe()
      .kv
      .get_database_by_name(
        OrgId::new(org_a.tenant_id),
        "rollback_db",
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(found.is_some());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rollback_after_seed_failure_cleans_up_name_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let eng = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = eng
      .seed("rb_t", "postgres", "admin", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&eng),
      try_auth_lookup(org.clone(), db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    sql(run_sql(&mut sess, "CREATE DATABASE tpl_src").await)?;
    let mut src_sess = EmbedSqlSession::new(
      Rc::clone(&eng),
      try_auth_lookup(
        org.clone(),
        eng
          .probe()
          .kv
          .get_database_by_name(OrgId::new(org.tenant_id), "tpl_src", TimeoutBudget::empty())
          .await?
          .ok_or("tpl_src missing")?,
        eng
          .get_role_by_name(OrgId::new(org.tenant_id), "admin", TimeoutBudget::empty())
          .await?
          .ok_or("admin missing")?,
      )
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
    );
    sql(run_sql(&mut src_sess, "CREATE TABLE t(id int8 PRIMARY KEY)").await)?;

    // Failed clone/owner creation must leave `clone_fail_db` free.
    sql(run_sql(&mut sess, "CREATE ROLE limited_u LOGIN").await)?;
    let err = run_sql(
      &mut sess,
      "CREATE DATABASE clone_fail_db TEMPLATE tpl_src OWNER missing_role",
    )
    .await
    .expect_err("invalid owner must fail");
    assert_eq!(err.sqlstate, "42704");
    sql(run_sql(&mut sess, "CREATE DATABASE clone_fail_db").await)?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
