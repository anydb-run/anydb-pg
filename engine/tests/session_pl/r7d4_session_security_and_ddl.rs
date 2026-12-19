//! End-to-end regression tests for card `r7d4`:
//! - `DISCARD ALL` / `TEMP` / `SEQUENCES` / `PLANS` and AST validation;
//! - Cross-schema `PartMap` isolation (`TableId`-keyed `part_map`);
//! - `ALTER ROLE` AST parsing (`RoleDef`), keyword role names, escaped passwords, and `CREATE ROLE` defaults;
//! - Non-empty `ATTACH PARTITION` validation (`NOT NULL`, `CHECK`, `UNIQUE`, `PRIMARY KEY`) and index backfill;
//! - Cross-session `pg_temp_<pid>` isolation;
//! - `ALTER SEQUENCE` immediate & post-reload `pg_sequence` consistency;
//! - `PRED_CACHE` invalidation across `ALTER TABLE ... RENAME COLUMN`.

use std::{error, future::Future, rc::Rc};

use anydb_base::{AuthCredential, EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgOrgAuth, QueryOutcome, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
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
  session: &mut EmbedSqlSession<MockTiKvClient>,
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
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("d_org"))?;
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
    let auth = auth_lookup(org, db, role).identity;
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
    let auth = auth_lookup(org, db, role).identity;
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
    let auth = auth_lookup(org, db, role).identity;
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
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("ar_org"))?;
    let abort = AbortSource::new();
    let denied_login = org_auth
      .resolve_auth(
        &EngineLoginReq {
          engine: EngineKind::Pg,
          role_name: "r_default",
          database_name: "ar_db",
          org_hint: Some("ar_org"),
          sni_host: None,
          is_tls: false,
          default_org: Some("ar_org"),
        },
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .expect_err("CREATE ROLE default NOLOGIN must reject login");
    assert_eq!(denied_login.sqlstate(), "28000");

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
          engine: EngineKind::Pg,
          role_name: "createdb",
          database_name: "ar_db",
          org_hint: Some("ar_org"),
          sni_host: None,
          is_tls: false,
          default_org: Some("ar_org"),
        },
        TimeoutBudget::empty(),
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
    let auth = auth_lookup(org, db, role).identity;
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

#[test]
fn temp_schema_isolated_between_sessions() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("ts_org", "ts_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut s1,
      "CREATE TEMP TABLE t_iso (id int); INSERT INTO t_iso VALUES (1);",
    )
    .await?;
    let pid1 = scalar(&exec(&mut s1, "SELECT pg_backend_pid()").await?);
    assert_eq!(scalar(&exec(&mut s1, "SELECT id FROM t_iso").await?), "1");
    assert_eq!(
      scalar(&exec(&mut s1, &format!("SELECT id FROM pg_temp_{pid1}.t_iso")).await?),
      "1"
    );

    // Same role in another session must not resolve or access session 1's temp table.
    assert_eq!(err_sqlstate(&mut s2, "SELECT * FROM t_iso").await?, "42P01");
    assert_eq!(
      err_sqlstate(&mut s2, &format!("SELECT * FROM pg_temp_{pid1}.t_iso")).await?,
      "42P01"
    );
    Ok(())
  })
}

#[test]
fn alter_sequence_persists_pg_sequence_immediately_and_across_reload() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let (engine1, cluster) = engine_parts(&cfg)?;
    let engine1 = Rc::new(engine1);
    let (org, db, role) = engine1
      .seed("sq_org", "sq_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
    let mut s1 = EmbedSqlSession::new(Rc::clone(&engine1), auth.clone());

    exec(
      &mut s1,
      "CREATE SEQUENCE seq_p INCREMENT BY 1 MINVALUE 1 MAXVALUE 100;\
       SELECT nextval('seq_p');\
       ALTER SEQUENCE seq_p INCREMENT BY 5 MINVALUE 2 MAXVALUE 500;",
    )
    .await?;

    let row1 = exec(
      &mut s1,
      "SELECT seqincrement, seqmin, seqmax FROM pg_sequence WHERE seqrelid = 'seq_p'::regclass",
    )
    .await?;
    assert_eq!(cell(&row1, 0, 0), "5");
    assert_eq!(cell(&row1, 0, 1), "2");
    assert_eq!(cell(&row1, 0, 2), "500");
    let next = scalar(&exec(&mut s1, "SELECT nextval('seq_p')").await?)
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert!(
      next > 1,
      "ALTER SEQUENCE INCREMENT must not rewind the reserved watermark: {next}"
    );
    drop(s1);
    drop(engine1);

    // Reload a fresh EngineCtx over the same persisted cluster storage.
    let keyspace = resolve_keyspace(&cluster, &cfg)?;
    let engine2 = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster, keyspace),
      &cfg,
    )?);
    engine2
      .ensure_db_loaded(org.org_id, db.db_id, TimeoutBudget::empty())
      .await?;
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine2), auth);
    let row2 = exec(
      &mut s2,
      "SELECT seqincrement, seqmin, seqmax FROM pg_sequence WHERE seqrelid = 'seq_p'::regclass",
    )
    .await?;
    assert_eq!(cell(&row2, 0, 0), "5");
    assert_eq!(cell(&row2, 0, 1), "2");
    assert_eq!(cell(&row2, 0, 2), "500");
    let _ = role;
    Ok(())
  })
}

#[test]
fn pred_cache_invalidates_after_alter_table_rename_column() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("pc_org", "pc_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE pc_e2e (id int PRIMARY KEY, flag int, v text);\
       CREATE UNIQUE INDEX pc_e2e_idx ON pc_e2e (id) WHERE flag > 0;\
       INSERT INTO pc_e2e VALUES (1, 1, 'a');\
       INSERT INTO pc_e2e VALUES (1, 1, 'b') \
         ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v;",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT v FROM pc_e2e WHERE id = 1").await?),
      "b"
    );

    exec(&mut sess, "ALTER TABLE pc_e2e RENAME COLUMN flag TO active").await?;
    exec(
      &mut sess,
      "INSERT INTO pc_e2e VALUES (1, 1, 'c') \
         ON CONFLICT (id) WHERE active > 0 DO UPDATE SET v = excluded.v;",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT v FROM pc_e2e WHERE id = 1").await?),
      "c"
    );
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "INSERT INTO pc_e2e VALUES (2, 1, 'd') \
           ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v",
      )
      .await?,
      "42703"
    );
    Ok(())
  })
}

#[test]
fn attach_partition_rejects_out_of_range_and_overlap_without_mutating() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "ap_oob_org",
        "ap_oob_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE p_ord (id int PRIMARY KEY, val int) PARTITION BY RANGE (id);\
       CREATE INDEX p_ord_val_idx ON p_ord (val);\
       CREATE TABLE c_oob (id int NOT NULL, val int);\
       INSERT INTO c_oob VALUES (15, 1), (99, 2);",
    )
    .await?;

    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_ord ATTACH PARTITION c_oob FOR VALUES FROM (10) TO (20)",
      )
      .await?,
      "23514"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM c_oob").await?),
      "2"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM p_ord").await?),
      "0"
    );

    exec(
      &mut sess,
      "CREATE TABLE c_ok (id int NOT NULL, val int);\
       INSERT INTO c_ok VALUES (15, 10);\
       ALTER TABLE p_ord ATTACH PARTITION c_ok FOR VALUES FROM (10) TO (20);\
       CREATE TABLE c_ov (id int NOT NULL, val int);\
       INSERT INTO c_ov VALUES (18, 20);",
    )
    .await?;
    let ov_err = try_exec(
      &mut sess,
      "ALTER TABLE p_ord ATTACH PARTITION c_ov FOR VALUES FROM (15) TO (25)",
    )
    .await;
    assert!(ov_err.is_err(), "overlapping partition bound must fail");
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM c_ov").await?),
      "1"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM p_ord").await?),
      "1"
    );
    Ok(())
  })
}

#[test]
fn attach_partition_rejects_explicit_txn_and_rekeys_secondary_index() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "ap_tx_org",
        "ap_tx_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE p_tx (id int PRIMARY KEY, k text, val int NOT NULL) PARTITION BY RANGE (id);\
       CREATE TABLE c_tx (id int NOT NULL, k text, val int NOT NULL);\
       INSERT INTO c_tx VALUES (5, 'hello', 50);\
       CREATE INDEX c_tx_k_idx ON c_tx (k);",
    )
    .await?;

    exec(&mut sess, "BEGIN").await?;
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_tx ATTACH PARTITION c_tx FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "25001"
    );
    exec(&mut sess, "ROLLBACK").await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM p_tx").await?),
      "0"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM c_tx").await?),
      "1"
    );

    exec(
      &mut sess,
      "ALTER TABLE p_tx ATTACH PARTITION c_tx FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    let c_row = exec(&mut sess, "SELECT id, val FROM c_tx WHERE k = 'hello'").await?;
    assert_eq!(cell(&c_row, 0, 0), "5");
    assert_eq!(cell(&c_row, 0, 1), "50");
    let p_row = exec(&mut sess, "SELECT id, val FROM p_tx WHERE k = 'hello'").await?;
    assert_eq!(cell(&p_row, 0, 0), "5");
    assert_eq!(cell(&p_row, 0, 1), "50");
    exec(&mut sess, "INSERT INTO p_tx VALUES (6, 'world', 60)").await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM c_tx WHERE k = 'world'").await?),
      "6"
    );
    Ok(())
  })
}

#[test]
fn view_trigger_cache_cleared_on_reload_and_db_drop() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let (engine1, cluster) = engine_parts(&cfg)?;
    let engine1 = Rc::new(engine1);
    let (org, db, role) = engine1
      .seed("vt_org", "vt_db", "postgres", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let auth1 = auth_lookup(org, db, role).identity;
    let mut s1 = EmbedSqlSession::new(Rc::clone(&engine1), auth1.clone());

    exec(
      &mut s1,
      "CREATE TABLE v_base (id int);\
       CREATE VIEW v_ev AS SELECT id FROM v_base;\
       CREATE FUNCTION v_ev_fn() RETURNS trigger AS $$ \
       BEGIN INSERT INTO v_base VALUES (NEW.id); RETURN NEW; END; \
       $$ LANGUAGE plpgsql;\
       CREATE TRIGGER trg_v_ev INSTEAD OF INSERT ON v_ev FOR EACH ROW EXECUTE FUNCTION v_ev_fn();",
    )
    .await?;
    assert!(
      engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_ev")
    );

    let keyspace2 = resolve_keyspace(&cluster, &cfg)?;
    let engine2 = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), keyspace2),
      &cfg,
    )?);
    engine2
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine2), auth1);
    exec(&mut s2, "DROP TRIGGER trg_v_ev ON v_ev").await?;

    engine1.mark_db_stale(org_id, db_id, 0, None);
    engine1
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(
      !engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_ev")
    );

    exec(&mut s1, "CREATE DATABASE vt_drop_db").await?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine1), 1, Some("vt_org"))?;
    let auth_drop = login(&org_auth, "vt_org", "postgres", "vt_drop_db").await?;
    let mut s_drop = EmbedSqlSession::new(Rc::clone(&engine1), auth_drop);
    exec(
      &mut s_drop,
      "CREATE TABLE v_drop_base (id int);\
       CREATE VIEW v_drop AS SELECT id FROM v_drop_base;\
       CREATE FUNCTION v_drop_fn() RETURNS trigger AS $$ \
       BEGIN INSERT INTO v_drop_base VALUES (NEW.id); RETURN NEW; END; \
       $$ LANGUAGE plpgsql;\
       CREATE TRIGGER trg_v_drop INSTEAD OF INSERT ON v_drop FOR EACH ROW EXECUTE FUNCTION v_drop_fn();",
    )
    .await?;
    assert!(
      engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_drop")
    );

    drop(s_drop);
    exec(&mut s1, "DROP DATABASE vt_drop_db").await?;
    assert!(
      !engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_drop")
    );
    Ok(())
  })
}

#[test]
fn attach_partition_preserves_sorted_index_li_with_two_child_indexes() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "ap_sort_org",
        "ap_sort_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    // Parent created BEFORE child, with PRIMARY KEY + p_tx_val_idx (smaller index_id).
    exec(
      &mut sess,
      "CREATE TABLE p_tx (id int PRIMARY KEY, k text, val int) PARTITION BY RANGE (id);\
       CREATE INDEX p_tx_val_idx ON p_tx (val);\
       CREATE TABLE c_tx (id int NOT NULL, k text, val int);\
       CREATE INDEX c_tx_k_idx ON c_tx (k);\
       CREATE INDEX c_tx_val_idx2 ON c_tx (val);\
       INSERT INTO c_tx VALUES (5, 'hello', 50);",
    )
    .await?;

    exec(
      &mut sess,
      "ALTER TABLE p_tx ATTACH PARTITION c_tx FOR VALUES FROM (0) TO (10)",
    )
    .await?;

    // Verify child `index_li` stays strictly ascending by `index_id` and every index lookup works.
    let child_meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "c_tx")
      .ok_or("missing c_tx")?
      .meta
      .clone();
    assert!(
      child_meta
        .index_li
        .windows(2)
        .all(|pair| pair[0].index_id < pair[1].index_id),
      "c_tx index_li must stay strictly sorted: {:?}",
      child_meta.index_li
    );

    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM c_tx WHERE k = 'hello'").await?),
      "5"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT k FROM c_tx WHERE val = 50").await?),
      "hello"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM p_tx WHERE val = 50").await?),
      "5"
    );

    exec(&mut sess, "DROP INDEX p_tx_val_idx").await?;
    assert_eq!(
      scalar(
        &exec(
          &mut sess,
          "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'p_tx_val_idx'",
        )
        .await?,
      ),
      "0"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM p_tx WHERE val = 50").await?),
      "5"
    );
    Ok(())
  })
}
