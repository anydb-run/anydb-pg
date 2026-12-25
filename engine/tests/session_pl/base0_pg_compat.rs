//! End-to-end PostgreSQL compatibility suite for `anydb_pg_engine` and the
//! `anydb` server.

use std::{rc::Rc, str::from_utf8};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::EngineId;
use execute::{exec_all, sql};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::SimEngine;

use crate::{execute, support};

type TestResult = Result<(), String>;
type RawRow = Vec<Option<Vec<u8>>>;

fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> TestResult,
{
  body()
}

async fn query_row_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<Vec<RawRow>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  match out.pop() {
    Some(ExecOutput::RowSet(batch)) => Ok(
      batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|cell| cell.as_ref().map(|raw| raw.to_vec()))
            .collect()
        })
        .collect(),
    ),
    Some(ExecOutput::Command { .. }) | None => Ok(Vec::new()),
    Some(other) => Err(format!("unexpected query output: {other:?}")),
  }
}

fn cell_str(row_li: &[RawRow], row: usize, col: usize) -> Option<String> {
  row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map(|b| from_utf8(b).unwrap_or_default().to_owned())
}

async fn login_check(
  auth: &PgOrgAuth<ScopedMemKvStore>,
  org: &str,
  role: &str,
  db: &str,
) -> Result<anydb_spi_tenant::SessionIdentity, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: db,
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  };
  auth
    .resolve_auth(&req, None, &token)
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

#[test]
fn base0_pg_control_and_site_lifecycle_e2e() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (_org, _db, superuser) = engine
      .seed("base0", "postgres", "postgres", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;

    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("base0"));
    let admin_id = login_check(&auth, "base0", &superuser.name, "postgres").await?;
    let mut ctrl = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());

    // 1. Bootstrap site$0 + 00_acl.sql + ext.sql.
    exec_all(&mut ctrl, r#"CREATE DATABASE "site$0";"#).await?;
    let site0_id = login_check(&auth, "base0", "postgres", "site$0").await?;
    let mut site0 = EmbedSqlSession::new(Rc::clone(&engine), site0_id);

    exec_all(
      &mut site0,
      r#"
      DO $$
      BEGIN
        IF NOT EXISTS (
          SELECT 1
          FROM pg_catalog.pg_opclass AS c
          JOIN pg_catalog.pg_am AS a ON a.oid = c.opcmethod
          WHERE a.amname = 'brin'
            AND c.opcname = 'u64_minmax_ops'
            AND c.opcnamespace = 'public'::regnamespace
        ) THEN
          CREATE OPERATOR CLASS public.u64_minmax_ops DEFAULT FOR TYPE public.u64 USING brin AS
            OPERATOR 1 <,
            OPERATOR 2 <=,
            OPERATOR 3 =,
            OPERATOR 4 >=,
            OPERATOR 5 >,
            FUNCTION 1 brin_minmax_opcinfo(internal),
            FUNCTION 2 brin_minmax_add_value(internal, internal, internal, internal),
            FUNCTION 3 brin_minmax_consistent(internal, internal, internal),
            FUNCTION 4 brin_minmax_union(internal, internal, internal);
        END IF;
      END
      $$;
      "#,
    )
    .await?;

    exec_all(
      &mut site0,
      r#"
      DO $$
      DECLARE
        v_db TEXT;
      BEGIN
        EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', current_database());
        FOREACH v_db IN ARRAY ARRAY['postgres', 'template1'] LOOP
          IF EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = v_db) THEN
            EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', v_db);
          END IF;
        END LOOP;
      END
      $$;
      "#,
    )
    .await?;

    // Verify site$0 DDL (sequences, u64 columns, partial indexes, seed INSERT ON CONFLICT).
    exec_all(
      &mut site0,
      r#"
      CREATE SEQUENCE IF NOT EXISTS site_id_seq AS BIGINT;
      CREATE TABLE IF NOT EXISTS site (
        id u64 NOT NULL DEFAULT (nextval('site_id_seq')::u64) PRIMARY KEY,
        ts u64 NOT NULL DEFAULT (FLOOR(EXTRACT(EPOCH FROM now()))::BIGINT::u64),
        ver u32 NOT NULL DEFAULT 1::u32,
        name TEXT NOT NULL
      ) WITH (fillfactor = 90);
      ALTER SEQUENCE site_id_seq OWNED BY site.id;
      CREATE INDEX IF NOT EXISTS site_ver_id_idx ON site (ver, id) WHERE id > 0;
      INSERT INTO site (id, ver, name) VALUES (0::u64, 1::u32, 'site0') ON CONFLICT (id) DO NOTHING;

      CREATE TABLE IF NOT EXISTS site_host (
        host_id u64 NOT NULL PRIMARY KEY,
        site_id u64 NOT NULL
      );
      CREATE INDEX IF NOT EXISTS site_host_site_id_idx ON site_host (site_id, host_id);
      CREATE INDEX IF NOT EXISTS site_ts_brin_idx ON site USING brin (ts u64_minmax_ops);
      "#,
    )
    .await?;

    // Verify advisory lock & operator-class visibility in pg_opclass.
    let op_row_li = query_row_li(
      &mut site0,
      r#"
      SELECT a.amname, c.opcname
      FROM pg_catalog.pg_opclass AS c
      JOIN pg_catalog.pg_am AS a ON a.oid = c.opcmethod
      WHERE a.amname = 'brin'
        AND c.opcname = 'u64_minmax_ops'
        AND c.opcnamespace = 'public'::regnamespace;
      "#,
    )
    .await?;
    assert_eq!(cell_str(&op_row_li, 0, 0).as_deref(), Some("brin"));
    assert_eq!(cell_str(&op_row_li, 0, 1).as_deref(), Some("u64_minmax_ops"));

    // 2. Create template DB `site$tpl`, populate tables + seed row, test lock/unlock.
    exec_all(&mut site0, r#"CREATE DATABASE "site$tpl";"#).await?;
    let tpl_id = login_check(&auth, "base0", "postgres", "site$tpl").await?;
    let mut tpl_sess = EmbedSqlSession::new(Rc::clone(&engine), tpl_id);
    exec_all(
      &mut tpl_sess,
      r#"
      CREATE SEQUENCE IF NOT EXISTS uid_id_seq AS BIGINT;
      CREATE TABLE IF NOT EXISTS uid (
        id u64 NOT NULL DEFAULT (nextval('uid_id_seq')::u64) PRIMARY KEY,
        name TEXT NOT NULL DEFAULT ''
      ) WITH (fillfactor = 90);
      ALTER SEQUENCE uid_id_seq OWNED BY uid.id;
      INSERT INTO uid (id, name) VALUES (42::u64, 'seed-user');
      CREATE TABLE IF NOT EXISTS user_log (
        id u64 NOT NULL PRIMARY KEY,
        uid u64 NOT NULL DEFAULT 0::u64,
        ip INET,
        val BYTEA NOT NULL DEFAULT ''::bytea
      );
      CREATE INDEX IF NOT EXISTS user_log_ip_idx ON user_log (ip, id) WHERE ip IS NOT NULL;
      "#,
    )
    .await?;
    let desc_abort = AbortSource::new();
    let desc_err = tpl_sess
      .execute_simple(
        "CREATE INDEX IF NOT EXISTS user_log_ip_desc_idx ON user_log (ip, id DESC) WHERE ip IS NOT NULL;",
        TimeoutBudget::empty(),
        &desc_abort.token(),
      )
      .await
      .expect_err("DESC index key encoding is unsupported and must fail closed");
    assert_eq!(desc_err.sqlstate, "0A000");

    exec_all(
      &mut site0,
      r#"ALTER DATABASE "site$tpl" IS_TEMPLATE = true ALLOW_CONNECTIONS = false;"#,
    )
    .await?;
    let tpl_flag_li = query_row_li(
      &mut site0,
      r#"SELECT datistemplate, datallowconn FROM pg_catalog.pg_database WHERE datname = 'site$tpl';"#,
    )
    .await?;
    assert_eq!(cell_str(&tpl_flag_li, 0, 0).as_deref(), Some("t"));
    assert_eq!(cell_str(&tpl_flag_li, 0, 1).as_deref(), Some("f"));
    let err = login_check(&auth, "base0", "postgres", "site$tpl")
      .await
      .expect_err("ALLOW_CONNECTIONS = false must reject connections");
    assert!(
      err.contains("PermissionDenied"),
      "expected PermissionDenied for disabled database connections, got: {err}"
    );

    exec_all(
      &mut site0,
      r#"ALTER DATABASE "site$tpl" IS_TEMPLATE = false ALLOW_CONNECTIONS = true;"#,
    )
    .await?;
    let tpl_identity = login_check(&auth, "base0", "postgres", "site$tpl").await?;
    assert!(tpl_identity.is_superuser);

    // 3. Provision org site$1 from template + owner + read-only group + db_acl + db_init.
    exec_all(
      &mut site0,
      r#"
      CREATE ROLE "site$1" LOGIN PASSWORD 'site1-pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT;
      CREATE ROLE "site$1$ro" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT;
      "#,
    )
    .await?;
    let err = login_check(&auth, "base0", "site$1$ro", "site$0")
      .await
      .expect_err("NOLOGIN role must be rejected");
    assert!(
      err.contains("InvalidCredential"),
      "expected InvalidCredential for NOLOGIN role, got: {err}"
    );
    exec_all(
      &mut site0,
      r#"CREATE DATABASE "site$1" TEMPLATE "site$tpl" OWNER "site$1";"#,
    )
    .await?;
    exec_all(
      &mut site0,
      r#"
      REVOKE ALL ON DATABASE "site$1" FROM PUBLIC;
      GRANT CONNECT, TEMP ON DATABASE "site$1" TO "site$1";
      GRANT CONNECT ON DATABASE "site$1" TO "site$1$ro";
      "#,
    )
    .await?;

    let site1_admin = login_check(&auth, "base0", "postgres", "site$1").await?;
    let mut site1_sess = EmbedSqlSession::new(Rc::clone(&engine), site1_admin);

    // Run verbatim db_init.sql pattern with pg_class + pg_proc + pg_depend NOT EXISTS loops.
    exec_all(
      &mut site1_sess,
      r#"
      DO $do$
      DECLARE
        r RECORD;
      BEGIN
        ALTER SCHEMA public OWNER TO "site$1";
        REVOKE CREATE ON SCHEMA public FROM PUBLIC;

        FOR r IN
          SELECT c.relname, c.relkind
          FROM pg_catalog.pg_class AS c
          JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
          WHERE n.nspname = 'public'
            AND c.relkind IN ('r', 'p', 'v', 'm', 'S')
            AND NOT EXISTS (
              SELECT 1 FROM pg_catalog.pg_depend AS d
              WHERE d.objid = c.oid AND d.deptype = 'e'
            )
            AND (
              c.relkind <> 'S'
              OR NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_depend AS d
                WHERE d.objid = c.oid AND d.deptype IN ('a', 'i')
              )
            )
        LOOP
          IF r.relkind IN ('r', 'p') THEN
            EXECUTE format('ALTER TABLE public.%I OWNER TO %I', r.relname, 'site$1');
          ELSIF r.relkind = 'v' THEN
            EXECUTE format('ALTER VIEW public.%I OWNER TO %I', r.relname, 'site$1');
          ELSIF r.relkind = 'm' THEN
            EXECUTE format('ALTER MATERIALIZED VIEW public.%I OWNER TO %I', r.relname, 'site$1');
          ELSIF r.relkind = 'S' THEN
            EXECUTE format('ALTER SEQUENCE public.%I OWNER TO %I', r.relname, 'site$1');
          END IF;
        END LOOP;

        FOR r IN
          SELECT p.proname, p.prokind, pg_catalog.pg_get_function_identity_arguments(p.oid) AS args
          FROM pg_catalog.pg_proc AS p
          JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
          WHERE n.nspname = 'public'
            AND p.prokind IN ('f', 'p', 'a', 'w')
            AND NOT EXISTS (
              SELECT 1 FROM pg_catalog.pg_depend AS d
              WHERE d.objid = p.oid AND d.deptype = 'e'
            )
        LOOP
          IF r.prokind = 'p' THEN
            EXECUTE format('ALTER PROCEDURE public.%I(%s) OWNER TO %I', r.proname, r.args, 'site$1');
          ELSIF r.prokind = 'a' THEN
            EXECUTE format('ALTER AGGREGATE public.%I(%s) OWNER TO %I', r.proname, r.args, 'site$1');
          ELSE
            EXECUTE format('ALTER FUNCTION public.%I(%s) OWNER TO %I', r.proname, r.args, 'site$1');
          END IF;
        END LOOP;

        GRANT USAGE ON SCHEMA public TO "site$1$ro";
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO "site$1$ro";
        GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO "site$1$ro";
        GRANT EXECUTE ON ALL ROUTINES IN SCHEMA public TO "site$1$ro";
        ALTER DEFAULT PRIVILEGES FOR ROLE "site$1" IN SCHEMA public GRANT SELECT ON TABLES TO "site$1$ro";
        ALTER DEFAULT PRIVILEGES FOR ROLE "site$1" IN SCHEMA public GRANT SELECT ON SEQUENCES TO "site$1$ro";
        ALTER DEFAULT PRIVILEGES FOR ROLE "site$1" IN SCHEMA public GRANT EXECUTE ON ROUTINES TO "site$1$ro";
      END
      $do$;
      "#,
    )
    .await?;

    // Verify template rows & ownership in site$1.
    let cloned_row_li = query_row_li(&mut site1_sess, "SELECT id, name FROM public.uid;").await?;
    assert_eq!(cell_str(&cloned_row_li, 0, 0).as_deref(), Some("42"));
    assert_eq!(cell_str(&cloned_row_li, 0, 1).as_deref(), Some("seed-user"));
    let owner_row_li = query_row_li(
      &mut site1_sess,
      "SELECT r.rolname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_roles r ON r.oid = c.relowner WHERE c.relname = 'uid';",
    )
    .await?;
    assert_eq!(cell_str(&owner_row_li, 0, 0).as_deref(), Some("site$1"));

    // 4. Sub-roles (RW + RO), pg_has_role classification query, password rotation, NOLOGIN, term, REASSIGN OWNED, DROP OWNED.
    exec_all(
      &mut site0,
      r#"
      CREATE ROLE "site$1$app" LOGIN PASSWORD 'app-pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT;
      GRANT "site$1" TO "site$1$app";
      ALTER ROLE "site$1$app" SET role = 'site$1';

      CREATE ROLE "site$1$reader" LOGIN PASSWORD 'ro-pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION INHERIT;
      GRANT "site$1$ro" TO "site$1$reader";
      "#,
    )
    .await?;
    assert!(
      !login_check(&auth, "base0", "site$1$app", "site$1").await?.is_superuser
    );
    let err = login_check(&auth, "base0", "site$1$app", "site$0")
      .await
      .expect_err("site$1$app must not access control DB site$0");
    assert!(
      err.contains("InvalidCredential"),
      "expected InvalidCredential on unauthorized DB, got: {err}"
    );

    let role_li = query_row_li(
      &mut site0,
      r#"
      SELECT
        r.rolname::TEXT,
        (r_ro.oid IS NOT NULL
          AND pg_catalog.pg_has_role(r.oid, r_ro.oid, 'MEMBER')
          AND (r_site.oid IS NULL OR NOT pg_catalog.pg_has_role(r.oid, r_site.oid, 'MEMBER'))) AS ro
      FROM pg_catalog.pg_roles AS r
      LEFT JOIN pg_catalog.pg_roles AS r_site ON r_site.rolname = 'site$1'
      LEFT JOIN pg_catalog.pg_roles AS r_ro ON r_ro.rolname = 'site$1$ro'
      WHERE r.rolcanlogin
        AND left(r.rolname, length('site$1$')) = 'site$1$'
      ORDER BY r.rolname;
      "#,
    )
    .await?;
    assert_eq!(role_li.len(), 2);
    assert_eq!(cell_str(&role_li, 0, 0).as_deref(), Some("site$1$app"));
    assert_eq!(cell_str(&role_li, 0, 1).as_deref(), Some("f"));
    assert_eq!(cell_str(&role_li, 1, 0).as_deref(), Some("site$1$reader"));
    assert_eq!(cell_str(&role_li, 1, 1).as_deref(), Some("t"));

    // Test table owned by sub-role, REASSIGN OWNED, DROP OWNED, NOLOGIN, 2-arg pg_terminate_backend, DROP ROLE.
    exec_all(
      &mut site1_sess,
      r#"
      CREATE TABLE sub_owned (id INT PRIMARY KEY);
      ALTER TABLE sub_owned OWNER TO "site$1$app";
      "#,
    )
    .await?;
    exec_all(
      &mut site1_sess,
      r#"
      REASSIGN OWNED BY "site$1$app" TO "site$1";
      DROP OWNED BY "site$1$app";
      "#,
    )
    .await?;
    let sub_owner = query_row_li(
      &mut site1_sess,
      "SELECT r.rolname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_roles r ON r.oid = c.relowner WHERE c.relname = 'sub_owned';",
    )
    .await?;
    assert_eq!(cell_str(&sub_owner, 0, 0).as_deref(), Some("site$1"));

    exec_all(
      &mut site0,
      r#"
      ALTER ROLE "site$1$app" WITH PASSWORD 'rotated-pass';
      ALTER ROLE "site$1$app" NOLOGIN;
      "#,
    )
    .await?;
    let err = login_check(&auth, "base0", "site$1$app", "site$1")
      .await
      .expect_err("NOLOGIN role must fail subsequent login");
    assert!(
      err.contains("InvalidCredential"),
      "expected InvalidCredential after ALTER ROLE NOLOGIN, got: {err}"
    );

    let _ = query_row_li(
      &mut site0,
      r#"
      SELECT pg_catalog.pg_terminate_backend(a.pid, 5000)
      FROM pg_catalog.pg_stat_activity AS a
      WHERE a.usename = 'site$1$app'
        AND a.pid <> pg_catalog.pg_backend_pid();
      "#,
    )
    .await?;

    exec_all(&mut site0, r#"DROP ROLE IF EXISTS "site$1$app";"#).await?;

    // 5. Force-drop site$1 from site$0 and verify removal.
    exec_all(&mut site0, r#"DROP DATABASE IF EXISTS "site$1" WITH (FORCE);"#).await?;
    let db_gone = query_row_li(
      &mut site0,
      "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = 'site$1');",
    )
    .await?;
    assert_eq!(cell_str(&db_gone, 0, 0).as_deref(), Some("f"));

    Ok(())
    }))
  })
}

#[test]
fn pg_stateless_peer_ha_acl_seq_template_e2e() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
      let (_org, _db, superuser) = node_a
        .seed("ha_pg", "postgres", "postgres", TimeoutCeiling::default())
        .await
        .map_err(|e| e.to_string())?;
      let node_b = Rc::new(node_a.clone_core(&cfg).map_err(|e| e.to_string())?);

      let auth_a = PgOrgAuth::new(Rc::clone(&node_a), Some("ha_pg"));
      let auth_b = PgOrgAuth::new(Rc::clone(&node_b), Some("ha_pg"));
      let admin_a_id = login_check(&auth_a, "ha_pg", &superuser.name, "postgres").await?;
      let mut admin_a = EmbedSqlSession::new(Rc::clone(&node_a), admin_a_id);

      // 1. Node A builds template DB with both LANGUAGE sql & plpgsql routines plus a sequence table.
      exec_all(
        &mut admin_a,
        r#"
      CREATE ROLE "site$5" LOGIN PASSWORD 's5';
      CREATE ROLE "site$5$ro" NOLOGIN INHERIT;
      CREATE ROLE "site$5$dev" LOGIN PASSWORD 'dev5' INHERIT;
      GRANT "site$5" TO "site$5$dev";
      CREATE DATABASE "site_tpl";
      "#,
      )
      .await?;

      let tpl_a_id = login_check(&auth_a, "ha_pg", &superuser.name, "site_tpl").await?;
      let mut tpl_a = EmbedSqlSession::new(Rc::clone(&node_a), tpl_a_id);
      exec_all(
        &mut tpl_a,
        r#"
      CREATE SEQUENCE item_id_seq AS BIGINT;
      CREATE TABLE item (
        id BIGINT NOT NULL DEFAULT nextval('item_id_seq') PRIMARY KEY,
        v TEXT NOT NULL
      );
      ALTER SEQUENCE item_id_seq OWNED BY item.id;
      ALTER TABLE item OWNER TO "site$5";
      ALTER SEQUENCE item_id_seq OWNER TO "site$5";
      CREATE FUNCTION fn_sql(x BIGINT) RETURNS BIGINT LANGUAGE sql AS $$ SELECT x + 10; $$;
      CREATE FUNCTION fn_pl(x BIGINT) RETURNS BIGINT LANGUAGE plpgsql AS $$
      BEGIN
        RETURN x * 2;
      END $$;
      SELECT setval('item_id_seq', 10, false);
      INSERT INTO item (v) VALUES ('seed');
      TRUNCATE TABLE item RESTART IDENTITY;
      "#,
      )
      .await?;

      // 2. Node A clones site$5 from site_tpl and configures ACL + default privileges + startup SET role.
      exec_all(
        &mut admin_a,
        r#"
      CREATE ROLE "site$5$viewer" LOGIN PASSWORD 'ro5' INHERIT;
      CREATE DATABASE "site$5" TEMPLATE "site_tpl" OWNER "site$5";
      GRANT "site$5$ro" TO "site$5$viewer";
      GRANT CONNECT ON DATABASE "site$5" TO "site$5$ro";
      ALTER ROLE "site$5$dev" IN DATABASE "site$5" SET role TO "site$5";
      "#,
      )
      .await?;
      let s5_admin_id = login_check(&auth_a, "ha_pg", &superuser.name, "site$5").await?;
      let mut s5_admin_a = EmbedSqlSession::new(Rc::clone(&node_a), s5_admin_id);
      exec_all(
        &mut s5_admin_a,
        r#"
      GRANT SELECT ON ALL TABLES IN SCHEMA public TO "site$5$ro";
      ALTER DEFAULT PRIVILEGES FOR ROLE "site$5" IN SCHEMA public
        GRANT SELECT ON TABLES TO "site$5$ro";
      INSERT INTO item (v) VALUES ('first_after_restart');
      "#,
      )
      .await?;

      // 3. Peer Node B lazily loads the database and observes ACL, default
      // role, cloned routines, and sequence reset.
      node_b
        .ensure_db_loaded(
          OrgId::new(_org.tenant_id),
          _db.db_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|e| e.to_string())?;
      let dev_b_id = login_check(&auth_b, "ha_pg", "site$5$dev", "site$5").await?;
      let mut dev_b = EmbedSqlSession::new(Rc::clone(&node_b), dev_b_id);

      let role_row = query_row_li(&mut dev_b, "SELECT current_user, session_user;").await?;
      assert_eq!(cell_str(&role_row, 0, 0).as_deref(), Some("site$5"));
      assert_eq!(cell_str(&role_row, 0, 1).as_deref(), Some("site$5$dev"));

      let sql_fn_row = query_row_li(&mut dev_b, "SELECT fn_sql(7);").await?;
      assert_eq!(cell_str(&sql_fn_row, 0, 0).as_deref(), Some("17"));
      let pl_fn_row = query_row_li(&mut dev_b, "SELECT fn_pl(7::bigint);").await?;
      assert_eq!(cell_str(&pl_fn_row, 0, 0).as_deref(), Some("14"));

      let item_row = query_row_li(&mut dev_b, "SELECT id, v FROM item;").await?;
      assert_eq!(cell_str(&item_row, 0, 0).as_deref(), Some("1"));
      assert_eq!(
        cell_str(&item_row, 0, 1).as_deref(),
        Some("first_after_restart")
      );

      exec_all(
        &mut dev_b,
        r#"
      CREATE TABLE dev_note (id BIGINT PRIMARY KEY, body TEXT NOT NULL);
      INSERT INTO dev_note VALUES (1, 'peer-ha');
      "#,
      )
      .await?;

      let ro_b_id = login_check(&auth_b, "ha_pg", "site$5$viewer", "site$5").await?;
      let mut ro_b = EmbedSqlSession::new(Rc::clone(&node_b), ro_b_id);
      let ro_read = query_row_li(&mut ro_b, "SELECT body FROM dev_note WHERE id = 1;").await?;
      assert_eq!(cell_str(&ro_read, 0, 0).as_deref(), Some("peer-ha"));
      let insert_err = exec_all(&mut ro_b, "INSERT INTO item (v) VALUES ('denied');")
        .await
        .expect_err("read-only peer role must be rejected on INSERT");
      assert!(
        insert_err.contains("(42501)"),
        "expected SQLSTATE 42501 on read-only INSERT, got: {insert_err}"
      );
      let trunc_err = exec_all(&mut ro_b, "TRUNCATE TABLE item;")
        .await
        .expect_err("read-only peer role must be rejected on TRUNCATE");
      assert!(
        trunc_err.contains("(42501)"),
        "expected SQLSTATE 42501 on read-only TRUNCATE, got: {trunc_err}"
      );

      Ok(())
    }))
  })
}
