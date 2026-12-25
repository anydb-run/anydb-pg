//! End-to-end tests for Item 1 (`WITH GRANT OPTION` / `REVOKE GRANT OPTION FOR`)
//! and Item 2 (multi-database, view, materialized view, sequence, schema, and
//! enum type ACL + `OWNER TO`).

use std::{error, rc::Rc};

use anydb_base::{OrgId, RoleId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{MetaKind, MetaObject, meta_object_key};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use hio::MockRuntime;

use super::login;
use crate::{
  pl_sql::{cell_str, exec_all, exec_err},
  support::{SimEngine, mock_engine},
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn encode_legacy_table_acl_v1(table_id: u64, role_id: u64, bits: u16) -> Vec<u8> {
  let mut payload = Vec::with_capacity(26);
  payload.push(1_u8); // PAYLOAD_VER
  payload.push(4_u8); // EXT_TAG_TABLE_ACL (legacy v1)
  payload.extend_from_slice(&table_id.to_be_bytes());
  payload.extend_from_slice(&1_u32.to_be_bytes());
  payload.extend_from_slice(&role_id.to_be_bytes());
  payload.extend_from_slice(&u32::from(bits).to_be_bytes());
  payload
}

#[test]
fn grant_option_delegation_revoke_grant_option_and_legacy_codec() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_grant_opt";
    let (org, db, _) = engine
      .seed(org_name, "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_name));
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "admin", "main_db").await?,
    );
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE carol LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE dave LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE eve LOGIN PASSWORD 'p' NOSUPERUSER;
      GRANT CONNECT ON DATABASE main_db TO alice, bob, carol, dave, eve;
      GRANT CREATE ON SCHEMA public TO alice;
      "#,
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "alice", "main_db").await?,
    );
    exec_all(
      &mut alice,
      r#"
      CREATE TABLE public.docs (id int8 PRIMARY KEY, body text);
      INSERT INTO public.docs VALUES (1, 'hello');
      CREATE TABLE public.legacy_t (id int8 PRIMARY KEY, body text);
      INSERT INTO public.legacy_t VALUES (1, 'v1');
      GRANT SELECT ON TABLE public.docs TO bob WITH GRANT OPTION;
      "#,
    )
    .await?;

    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "bob", "main_db").await?,
    );
    exec_all(&mut bob, "GRANT SELECT ON TABLE public.docs TO carol;").await?;
    assert_eq!(
      exec_err(&mut bob, "GRANT INSERT ON TABLE public.docs TO carol;").await?,
      "42501"
    );
    let mut carol = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "carol", "main_db").await?,
    );
    assert_eq!(
      cell_str(&mut carol, "SELECT body FROM public.docs WHERE id = 1;")
        .await?
        .as_deref(),
      Some("hello")
    );

    // Reload on a second core and verify grant_option survived persistence.
    let node_b = Rc::new(engine.clone_core(&cfg)?);
    node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    node_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let auth_b = PgOrgAuth::new(Rc::clone(&node_b), Some(org_name));
    let mut bob_b = EmbedSqlSession::new(
      Rc::clone(&node_b),
      login(&auth_b, org_name, "bob", "main_db").await?,
    );
    exec_all(&mut bob_b, "GRANT SELECT ON TABLE public.docs TO dave;").await?;
    let mut dave_b = EmbedSqlSession::new(
      Rc::clone(&node_b),
      login(&auth_b, org_name, "dave", "main_db").await?,
    );
    assert_eq!(
      cell_str(&mut dave_b, "SELECT body FROM public.docs WHERE id = 1;")
        .await?
        .as_deref(),
      Some("hello")
    );

    // `REVOKE GRANT OPTION FOR` strips delegation while keeping `SELECT` alive.
    exec_all(
      &mut alice,
      "REVOKE GRANT OPTION FOR SELECT ON TABLE public.docs FROM bob;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut bob, "SELECT body FROM public.docs WHERE id = 1;")
        .await?
        .as_deref(),
      Some("hello")
    );
    assert_eq!(
      exec_err(&mut bob, "GRANT SELECT ON TABLE public.docs TO eve;").await?,
      "42501"
    );
    // Owner can revoke `carol`'s grant regardless of who granted it (`bob`).
    exec_all(&mut alice, "REVOKE SELECT ON TABLE public.docs FROM carol;").await?;
    assert_eq!(
      exec_err(&mut carol, "SELECT body FROM public.docs WHERE id = 1;").await?,
      "42501"
    );

    // Legacy `EXT_TAG_TABLE_ACL = 4` payloads must be rejected on reload.
    let legacy_tid = engine
      .probe()
      .dir
      .borrow()
      .table(OrgId::new(org.tenant_id), db.db_id, "legacy_t")
      .ok_or("missing legacy_t")?
      .meta
      .table_id;
    let dave_id = RoleId::new(
      login(&auth, org_name, "dave", "main_db")
        .await?
        .principal_id
        .get(),
    );
    let raw_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org.tenant_id,
      db.db_id.get(),
      0,
      legacy_tid.get(),
    );
    let obj = MetaObject {
      org_id: OrgId::new(org.tenant_id),
      db_id: db.db_id,
      schema_id: SchemaId::new(0),
      object_id: legacy_tid.get(),
      name: format!("acl:t:{}", legacy_tid.get()).into(),
      pg_oid: 0,
      version: 0,
      payload: encode_legacy_table_acl_v1(legacy_tid.get(), dave_id.get(), 1),
    };
    engine
      .probe()
      .kv
      .put_raw(&raw_key, &obj.encode()?, TimeoutBudget::empty())
      .await?;

    let node_c = Rc::new(engine.clone_core(&cfg)?);
    node_c.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    let err = node_c
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await
      .expect_err("legacy v1 table ACL payload must be rejected");
    assert!(
      err.to_string().contains("invalid extension payload tag"),
      "unexpected legacy ACL decode error: {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_database_acl_and_create_schema() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_multidb";
    let (org, ..) = engine
      .seed(org_name, "db_a", "admin", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_name));
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "admin", "db_a").await?,
    );
    exec_all(
      &mut admin,
      r#"
      CREATE DATABASE db_b;
      CREATE ROLE scoped LOGIN PASSWORD 'p' NOSUPERUSER;
      GRANT CONNECT ON DATABASE db_a, db_b TO scoped;
      GRANT CREATE ON DATABASE db_b TO scoped;
      "#,
    )
    .await?;
    let mut scoped_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "scoped", "db_a").await?,
    );
    let mut scoped_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "scoped", "db_b").await?,
    );
    assert_eq!(
      exec_err(&mut scoped_a, "CREATE SCHEMA denied_s;").await?,
      "42501"
    );
    exec_all(&mut scoped_b, "CREATE SCHEMA allowed_s;").await?;

    exec_all(&mut admin, "REVOKE CONNECT ON DATABASE db_a FROM scoped;").await?;
    let err = login(&auth, org_name, "scoped", "db_a")
      .await
      .expect_err("revoked DB login must fail");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    let kept = login(&auth, org_name, "scoped", "db_b").await?;
    assert_eq!(kept.db_name.as_str(), "db_b");

    // Verify multi-DB grants survive a fresh core reload.
    let node_b = Rc::new(engine.clone_core(&cfg)?);
    let auth_b = PgOrgAuth::new(Rc::clone(&node_b), Some(org_name));
    let err = login(&auth_b, org_name, "scoped", "db_a")
      .await
      .expect_err("revoked DB login must remain rejected after reload");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    let kept_reloaded = login(&auth_b, org_name, "scoped", "db_b").await?;
    assert_eq!(kept_reloaded.db_name.as_str(), "db_b");
    let _ = org;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn view_matview_sequence_schema_type_acl_and_owner_to_persistence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_multi_obj";
    let (org, db, _) = engine
      .seed(org_name, "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_name));
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "admin", "main_db").await?,
    );
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE carol LOGIN PASSWORD 'p' NOSUPERUSER;
      GRANT CONNECT, CREATE ON DATABASE main_db TO alice;
      GRANT CONNECT ON DATABASE main_db TO bob, carol;
      "#,
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "alice", "main_db").await?,
    );
    exec_all(
      &mut alice,
      r#"
      CREATE SCHEMA app_s;
      CREATE TABLE app_s.items (id int8 PRIMARY KEY, label text);
      INSERT INTO app_s.items VALUES (1, 'alpha');
      CREATE VIEW app_s.v_items AS SELECT id, label FROM app_s.items;
      CREATE MATERIALIZED VIEW app_s.mv_items AS SELECT id, label FROM app_s.items;
      CREATE SEQUENCE app_s.seq_id;
      CREATE TYPE app_s.color AS ENUM ('red', 'blue');
      GRANT SELECT ON TABLE app_s.items TO bob;
      "#,
    )
    .await?;

    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "bob", "main_db").await?,
    );
    // Schema `USAGE`, view `SELECT`, matview `SELECT`, and sequence `USAGE` all block `bob`.
    for denied in [
      "SELECT label FROM app_s.items WHERE id = 1;",
      "SELECT label FROM app_s.v_items WHERE id = 1;",
      "SELECT label FROM app_s.mv_items WHERE id = 1;",
      "SELECT nextval('app_s.seq_id');",
      "CREATE TABLE app_s.bob_t (id int8 PRIMARY KEY);",
    ] {
      assert_eq!(exec_err(&mut bob, denied).await?, "42501", "sql: {denied}");
    }

    exec_all(
      &mut alice,
      r#"
      GRANT USAGE, CREATE ON SCHEMA app_s TO bob;
      GRANT SELECT ON TABLE app_s.v_items TO bob WITH GRANT OPTION;
      GRANT SELECT ON TABLE app_s.mv_items TO bob;
      GRANT USAGE, UPDATE ON SEQUENCE app_s.seq_id TO bob;
      REVOKE USAGE ON TYPE app_s.color FROM PUBLIC;
      "#,
    )
    .await?;

    assert_eq!(
      cell_str(&mut bob, "SELECT label FROM app_s.v_items WHERE id = 1;")
        .await?
        .as_deref(),
      Some("alpha")
    );
    assert_eq!(
      cell_str(&mut bob, "SELECT label FROM app_s.mv_items WHERE id = 1;")
        .await?
        .as_deref(),
      Some("alpha")
    );
    assert_eq!(
      cell_str(&mut bob, "SELECT nextval('app_s.seq_id');")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      cell_str(&mut bob, "SELECT setval('app_s.seq_id', 9);")
        .await?
        .as_deref(),
      Some("9")
    );
    // View grant option delegation to `carol` (requires schema USAGE on `app_s` too).
    exec_all(&mut bob, "GRANT SELECT ON TABLE app_s.v_items TO carol;").await?;
    exec_all(
      &mut alice,
      "GRANT USAGE ON SCHEMA app_s TO carol; GRANT SELECT ON TABLE app_s.items TO carol;",
    )
    .await?;
    let mut carol = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&auth, org_name, "carol", "main_db").await?,
    );
    assert_eq!(
      cell_str(&mut carol, "SELECT label FROM app_s.v_items WHERE id = 1;")
        .await?
        .as_deref(),
      Some("alpha")
    );

    // Revoked type USAGE blocks CREATE TABLE referencing enum until explicitly granted.
    assert_eq!(
      exec_err(&mut bob, "CREATE TABLE app_s.bob_col (c app_s.color);").await?,
      "42501"
    );
    exec_all(&mut alice, "GRANT USAGE ON TYPE app_s.color TO bob;").await?;
    exec_all(&mut bob, "CREATE TABLE app_s.bob_col (c app_s.color);").await?;

    // Real `OWNER TO` persistence & reload for view, matview, sequence, and enum type.
    exec_all(
      &mut alice,
      r#"
      ALTER VIEW app_s.v_items OWNER TO bob;
      ALTER MATERIALIZED VIEW app_s.mv_items OWNER TO bob;
      ALTER SEQUENCE app_s.seq_id OWNER TO bob;
      ALTER TYPE app_s.color OWNER TO bob;
      "#,
    )
    .await?;

    let node_b = Rc::new(engine.clone_core(&cfg)?);
    node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    node_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let auth_b = PgOrgAuth::new(Rc::clone(&node_b), Some(org_name));
    let mut bob_b = EmbedSqlSession::new(
      Rc::clone(&node_b),
      login(&auth_b, org_name, "bob", "main_db").await?,
    );
    exec_all(
      &mut bob_b,
      r#"
      ALTER TYPE app_s.color ADD VALUE 'green';
      ALTER SEQUENCE app_s.seq_id RESTART 50;
      ALTER VIEW app_s.v_items RENAME TO v_items2;
      ALTER MATERIALIZED VIEW app_s.mv_items RENAME TO mv_items2;
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut bob_b, "SELECT nextval('app_s.seq_id');")
        .await?
        .as_deref(),
      Some("50")
    );

    // `REASSIGN OWNED BY bob TO carol` moves object owners cleanly; `bob` loses DDL rights.
    let mut admin_b = EmbedSqlSession::new(
      Rc::clone(&node_b),
      login(&auth_b, org_name, "admin", "main_db").await?,
    );
    exec_all(&mut admin_b, "REASSIGN OWNED BY bob TO carol;").await?;
    assert_eq!(
      exec_err(&mut bob_b, "ALTER TYPE app_s.color ADD VALUE 'gold';").await?,
      "42501"
    );
    let mut carol_b = EmbedSqlSession::new(
      Rc::clone(&node_b),
      login(&auth_b, org_name, "carol", "main_db").await?,
    );
    exec_all(&mut carol_b, "ALTER TYPE app_s.color ADD VALUE 'gold';").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
