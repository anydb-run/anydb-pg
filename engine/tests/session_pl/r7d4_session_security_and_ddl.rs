//! End-to-end regression tests for card `r7d4`:
//! - `DISCARD ALL` / `TEMP` / `SEQUENCES` / `PLANS` and AST validation;
//! - Cross-schema `PartMap` isolation (`TableId`-keyed `part_map`);
//! - `ALTER ROLE` AST parsing (`RoleDef`), keyword role names, escaped passwords, and `CREATE ROLE` defaults;
//! - Non-empty `ATTACH PARTITION` validation (`NOT NULL`, `CHECK`, `UNIQUE`, `PRIMARY KEY`) and index backfill;
//! - Cross-session `pg_temp_<pid>` isolation;
//! - `ALTER SEQUENCE` immediate & post-reload `pg_sequence` consistency;
//! - `PRED_CACHE` invalidation across `ALTER TABLE ... RENAME COLUMN`.

use std::{error, future::Future, rc::Rc};

use anydb_base::{AuthCredential, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, QueryOutcome, auth::try_auth_lookup,
};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, TenantErr as Error};
use anydb_spi_type::EngineId;
use auth::login;
use hio::MockRuntime;
use hio_sync::AbortSource;
use simple::{exec, try_exec};
use stack::on_test_stack;
use support::{engine_parts, resolve_keyspace};

use crate::{auth, simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn run_on_stack<F, Fut>(body: F) -> TestResult
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = TestResult>,
{
  on_test_stack(move || {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(body())).map_err(|err| err.to_string())
  })
}

fn scalar(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(
      || String::from("NULL"),
      |raw| String::from_utf8_lossy(raw).into_owned(),
    )
}

async fn err_sqlstate(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("expected SQL error for: {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

#[test]
fn discard_all_resets_role_bypass_rls_temp_search_path_and_sequences() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, _root_role) = engine
      .seed("d_org", "d_db", "postgres", TimeoutCeiling::default())
      .await?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("d_org"));
    let admin_id = login(&org_auth, "d_org", "postgres", "d_db").await?;
    let mut admin_sess = EmbedSqlSession::new(Rc::clone(&engine), admin_id);

    exec(
      &mut admin_sess,
      "CREATE ROLE admin_rls WITH LOGIN BYPASSRLS;\
       CREATE ROLE app_user WITH LOGIN NOBYPASSRLS;\
       GRANT CONNECT ON DATABASE d_db TO app_user;\
       GRANT admin_rls TO app_user;\
       CREATE TABLE rls_secret (id int PRIMARY KEY);\
       ALTER TABLE rls_secret ENABLE ROW LEVEL SECURITY;\
       CREATE POLICY deny_app ON rls_secret FOR SELECT USING (false);\
       INSERT INTO rls_secret VALUES (42);\
       GRANT SELECT ON rls_secret TO app_user;\
       GRANT SELECT ON rls_secret TO admin_rls;\
       CREATE SEQUENCE seq_d;\
       GRANT USAGE, SELECT ON SEQUENCE seq_d TO app_user, admin_rls;",
    )
    .await?;

    let user_id = login(&org_auth, "d_org", "app_user", "d_db").await?;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), user_id);
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT current_user").await?),
      "app_user"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM rls_secret").await?),
      "0"
    );

    exec(&mut sess, "SET ROLE admin_rls").await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT current_user").await?),
      "admin_rls"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM rls_secret").await?),
      "1"
    );

    exec(
      &mut sess,
      "CREATE TEMP TABLE scratch_d (x int);\
       INSERT INTO scratch_d VALUES (7);\
       SET search_path = public;",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT nextval('seq_d')").await?),
      "1"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SHOW search_path").await?),
      "public"
    );

    exec(&mut sess, "DISCARD ALL").await?;

    // Identity & BYPASSRLS must reset back to login identity.
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT current_user").await?),
      "app_user"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM rls_secret").await?),
      "0"
    );

    // Temp tables must be dropped and search_path restored to include pg_temp_<pid>.
    assert_eq!(
      err_sqlstate(&mut sess, "SELECT * FROM scratch_d").await?,
      "42P01"
    );
    let sp = scalar(&exec(&mut sess, "SHOW search_path").await?);
    assert!(
      sp.starts_with("pg_temp_") && sp.contains("public"),
      "expected default pg_temp_<pid>, \"$user\", public search_path, got: {sp}"
    );
    let _ = (org, db);
    Ok(())
  })
}

#[test]
fn discard_targets_temp_sequences_plans_and_rejects_invalid() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("dt_org", "dt_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    // Invalid DISCARD target must fail via parser AST rejection (42601).
    assert_eq!(err_sqlstate(&mut sess, "DISCARD FOOBAR").await?, "42601");

    exec(
      &mut sess,
      "CREATE SEQUENCE s_dt;\
       SELECT nextval('s_dt');\
       CREATE TEMP TABLE t_dt (x int);\
       INSERT INTO t_dt VALUES (99);\
       SET search_path = public;",
    )
    .await?;

    let pid = scalar(&exec(&mut sess, "SELECT pg_backend_pid()").await?);
    let q_tmp = format!("pg_temp_{pid}.t_dt");
    exec(&mut sess, "DISCARD PLANS").await?;
    assert_eq!(
      scalar(&exec(&mut sess, &format!("SELECT x FROM {q_tmp}")).await?),
      "99"
    );

    // DISCARD SEQUENCES clears session sequence state while preserving temp tables.
    exec(&mut sess, "DISCARD SEQUENCES").await?;
    assert_eq!(
      scalar(&exec(&mut sess, &format!("SELECT x FROM {q_tmp}")).await?),
      "99"
    );

    // DISCARD TEMP / TEMPORARY drops temp tables without resetting GUCs like search_path.
    exec(&mut sess, "DISCARD TEMPORARY").await?;
    let missing_state = err_sqlstate(&mut sess, &format!("SELECT * FROM {q_tmp}")).await?;
    assert!(
      matches!(missing_state.as_str(), "42P01" | "3F000"),
      "expected dropped temp table sqlstate, got: {missing_state}"
    );
    assert_eq!(
      err_sqlstate(&mut sess, "SELECT * FROM t_dt").await?,
      "42P01"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SHOW search_path").await?),
      "public"
    );
    Ok(())
  })
}

#[test]
fn drop_table_same_name_across_schemas_keeps_other_partition_map_intact() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("pm_org", "pm_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE SCHEMA s1;\
       CREATE TABLE public.p (id int PRIMARY KEY, v text) PARTITION BY RANGE (id);\
       CREATE TABLE s1.p (id int PRIMARY KEY, v text) PARTITION BY RANGE (id);\
       CREATE TABLE public.p_1 PARTITION OF public.p FOR VALUES FROM (0) TO (10);\
       CREATE TABLE s1.p_1 PARTITION OF s1.p FOR VALUES FROM (0) TO (10);\
       INSERT INTO public.p VALUES (1, 'pub_row');\
       INSERT INTO s1.p VALUES (1, 's1_row');",
    )
    .await?;

    exec(&mut sess, "DROP TABLE s1.p").await?;

    assert_eq!(
      err_sqlstate(&mut sess, "SELECT * FROM s1.p").await?,
      "42P01"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT v FROM public.p WHERE id = 1").await?),
      "pub_row"
    );
    exec(&mut sess, "INSERT INTO public.p VALUES (5, 'pub_row_2')").await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM public.p").await?),
      "2"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM public.p_1").await?),
      "2"
    );
    Ok(())
  })
}

#[test]
fn alter_role_ast_and_create_role_default_attributes() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("ar_org", "ar_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    // CREATE ROLE defaults to NOLOGIN NOREPLICATION (while CREATE USER defaults to LOGIN NOREPLICATION).
    exec(
      &mut sess,
      "CREATE ROLE r_default; CREATE USER u_default;\
       GRANT CONNECT ON DATABASE ar_db TO r_default;",
    )
    .await?;
    let r_row = exec(
      &mut sess,
      "SELECT rolsuper, rolcreatedb, rolcreaterole, rolcanlogin, rolreplication, rolbypassrls \
       FROM pg_roles WHERE rolname = 'r_default'",
    )
    .await?;
    assert_eq!(cell(&r_row, 0, 0), "f");
    assert_eq!(cell(&r_row, 0, 1), "f");
    assert_eq!(cell(&r_row, 0, 2), "f");
    assert_eq!(cell(&r_row, 0, 3), "f");
    assert_eq!(cell(&r_row, 0, 4), "f");
    assert_eq!(cell(&r_row, 0, 5), "f");

    let u_row = exec(
      &mut sess,
      "SELECT rolcanlogin, rolreplication FROM pg_roles WHERE rolname = 'u_default'",
    )
    .await?;
    assert_eq!(cell(&u_row, 0, 0), "t");
    assert_eq!(cell(&u_row, 0, 1), "f");

    // Non-login role must be rejected at login.
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("ar_org"));
    let abort = AbortSource::new();
    let denied_login = org_auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "r_default",
          database_name: "ar_db",
          tenant_hint: Some("ar_org"),
          sni_host: None,
          is_tls: false,
          default_tenant: Some("ar_org"),
        },
        None,
        &abort.token(),
      )
      .await
      .expect_err("CREATE ROLE default NOLOGIN must reject login");
    assert!(matches!(denied_login, Error::InvalidCredential));

    // Role named `createdb` + escaped PASSWORD containing `SUPERUSER` keyword:
    // AST parsing must treat `createdb` strictly as role name and `SUPERUSER` inside
    // the password literal strictly as part of the password string.
    exec(
      &mut sess,
      "CREATE ROLE createdb; GRANT CONNECT ON DATABASE ar_db TO createdb;",
    )
    .await?;
    exec(&mut sess, "ALTER ROLE createdb PASSWORD 'pw1';").await?;
    exec(
      &mut sess,
      r"ALTER ROLE createdb LOGIN PASSWORD E'a\' SUPERUSER';",
    )
    .await?;

    let c_row = exec(
      &mut sess,
      "SELECT rolsuper, rolcreatedb, rolcanlogin, rolreplication \
       FROM pg_roles WHERE rolname = 'createdb'",
    )
    .await?;
    assert_eq!(
      cell(&c_row, 0, 0),
      "f",
      "SUPERUSER inside password must not escalate rolsuper"
    );
    assert_eq!(
      cell(&c_row, 0, 1),
      "f",
      "role name `createdb` must not set rolcreatedb"
    );
    assert_eq!(
      cell(&c_row, 0, 2),
      "t",
      "LOGIN option must enable rolcanlogin"
    );
    assert_eq!(cell(&c_row, 0, 3), "f");

    let lookup = org_auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "createdb",
          database_name: "ar_db",
          tenant_hint: Some("ar_org"),
          sni_host: None,
          is_tls: false,
          default_tenant: Some("ar_org"),
        },
        None,
        &abort.token(),
      )
      .await?;
    assert!(
      !matches!(lookup.credential, AuthCredential::None),
      "ALTER ROLE PASSWORD must store non-empty credential"
    );
    Ok(())
  })
}

#[test]
fn attach_partition_validates_constraints_and_backfills_indexes() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("ap_org", "ap_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE p_att (\
         id int NOT NULL,\
         code text,\
         val int NOT NULL CHECK (val > 0),\
         PRIMARY KEY (id),\
         UNIQUE (id, code)\
       ) PARTITION BY RANGE (id);\
       CREATE INDEX p_att_val_idx ON p_att (val);",
    )
    .await?;

    // 1. Existing child row violating inherited CHECK fails with 23514.
    exec(
      &mut sess,
      "CREATE TABLE c_bad_chk (id int NOT NULL, code text, val int NOT NULL);\
       INSERT INTO c_bad_chk VALUES (1, 'bad', -5);",
    )
    .await?;
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_att ATTACH PARTITION c_bad_chk FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "23514"
    );

    // 2. Existing child row with NULL for parent NOT NULL fails with 23502.
    exec(
      &mut sess,
      "CREATE TABLE c_bad_nn (id int NOT NULL, code text, val int);\
       INSERT INTO c_bad_nn VALUES (1, 'nn', NULL);",
    )
    .await?;
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_att ATTACH PARTITION c_bad_nn FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "23502"
    );

    // 3. Existing duplicate PK / UNIQUE rows fail with 23505.
    exec(
      &mut sess,
      "CREATE TABLE c_bad_pk (id int NOT NULL, code text, val int NOT NULL);\
       INSERT INTO c_bad_pk VALUES (1, 'a', 10), (1, 'b', 20);",
    )
    .await?;
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_att ATTACH PARTITION c_bad_pk FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "23505"
    );

    exec(
      &mut sess,
      "CREATE TABLE p_u (\
         id int NOT NULL,\
         code text NOT NULL,\
         val int NOT NULL,\
         UNIQUE (id, code)\
       ) PARTITION BY RANGE (id);\
       CREATE TABLE c_bad_u (id int NOT NULL, code text NOT NULL, val int NOT NULL);\
       INSERT INTO c_bad_u VALUES (1, 'dup', 10), (1, 'dup', 20);",
    )
    .await?;
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_u ATTACH PARTITION c_bad_u FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "23505"
    );

    // 4. Valid PK-less non-empty child succeeds: rows are re-keyed under parent PK,
    // missing indexes are backfilled before Public, and index lookup + uniqueness work.
    exec(
      &mut sess,
      "CREATE TABLE c_good (id int NOT NULL, code text, val int NOT NULL);\
       INSERT INTO c_good VALUES (2, 'two', 200), (3, 'three', 300);\
       ALTER TABLE p_att ATTACH PARTITION c_good FOR VALUES FROM (0) TO (10);",
    )
    .await?;

    assert_eq!(
      scalar(&exec(&mut sess, "SELECT code FROM p_att WHERE id = 2").await?),
      "two"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT code FROM p_att WHERE val = 300").await?),
      "three"
    );
    assert_eq!(
      err_sqlstate(&mut sess, "INSERT INTO p_att VALUES (2, 'dup_pk', 400)").await?,
      "23505"
    );
    Ok(())
  })
}

#[path = "r7d4_session_security_and_ddl/partition_and_cache.rs"]
mod partition_and_cache;
