//! Ownership enforcement for relation renames, schema moves, policies and
//! triggers: a non-owner must receive `42501`.

use std::rc::Rc;

use anydb_base::{OrgId, SchemaId, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use hio::MockRuntime;

use super::login;
use crate::{
  pl_sql::{exec_all, exec_err},
  support::mock_engine,
};

type TestResult = Result<(), String>;

const ORG: &str = "rev07f3e3_owner_guard";

#[test]
fn non_owner_relation_policy_and_trigger_changes_are_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine
      .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(ORG)).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, ORG, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec_all(
      &mut admin,
      r#"
      CREATE SCHEMA alt;
      CREATE ROLE owner_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE other_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT, CREATE ON DATABASE main_db TO owner_u, other_u;
      GRANT USAGE, CREATE ON SCHEMA public TO owner_u, other_u;
      CREATE FUNCTION trg_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
      "#,
    )
    .await?;
    let _ = (org, db);

    let owner_id = login(&auth, ORG, "owner_u", "main_db").await?;
    let mut owner = EmbedSqlSession::new(Rc::clone(&engine), owner_id);
    exec_all(
      &mut owner,
      r#"
      CREATE TABLE own_t (id int8 PRIMARY KEY, v text);
      CREATE VIEW own_v AS SELECT id FROM own_t;
      CREATE POLICY pol ON own_t USING (id > 0);
      CREATE TRIGGER own_trg BEFORE INSERT ON own_t
        FOR EACH ROW EXECUTE FUNCTION trg_fn();
      "#,
    )
    .await?;

    let other_id = login(&auth, ORG, "other_u", "main_db").await?;
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), other_id);
    for stmt in [
      "ALTER TABLE own_t RENAME TO own_t2",
      "ALTER TABLE own_t SET SCHEMA alt",
      "ALTER VIEW own_v RENAME TO own_v2",
      "DROP POLICY pol ON own_t",
      "DROP TRIGGER own_trg ON own_t",
      "CREATE TRIGGER other_trg BEFORE INSERT ON own_t FOR EACH ROW EXECUTE FUNCTION trg_fn()",
      "ALTER TABLE own_t DISABLE TRIGGER own_trg",
      "ALTER TRIGGER own_trg ON own_t RENAME TO own_trg2",
    ] {
      assert_eq!(exec_err(&mut other, stmt).await?, "42501", "{stmt}");
    }

    // The owner keeps the capability the non-owner was denied.
    exec_all(&mut owner, "ALTER TABLE own_t RENAME TO own_t3").await?;
    Ok(())
  })
}

#[test]
fn drop_policy_and_trigger_resolve_a_schema_qualified_table() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine
      .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(ORG)).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, ORG, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec_all(
      &mut admin,
      r#"
      CREATE SCHEMA policy_s;
      CREATE FUNCTION q_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
      CREATE TABLE qt (id int8);
      CREATE POLICY q_pol ON qt USING (id > 0);
      CREATE TRIGGER q_trg_t BEFORE INSERT ON qt
        FOR EACH ROW EXECUTE FUNCTION q_trg();
      CREATE TABLE policy_s.qt (id int8);
      CREATE POLICY q_pol ON policy_s.qt USING (id > 0);
      CREATE TRIGGER q_trg_t BEFORE INSERT ON policy_s.qt
        FOR EACH ROW EXECUTE FUNCTION q_trg();
      "#,
    )
    .await?;

    // `public.qt` shadows the unqualified name, so only a schema-aware lookup
    // reaches the policy and trigger of `policy_s.qt`.
    exec_all(&mut admin, "DROP POLICY q_pol ON policy_s.qt").await?;
    {
      let dir = engine.probe().dir.borrow();
      let schema_id = dir
        .schema(OrgId::new(org.tenant_id), db.db_id, "policy_s")
        .ok_or("policy_s missing")?
        .schema_id;
      let target = dir
        .table_in(OrgId::new(org.tenant_id), db.db_id, schema_id, "qt")
        .ok_or("policy_s.qt missing")?;
      assert!(
        target.policy_li.is_empty(),
        "the schema-qualified DROP POLICY must remove the targeted policy"
      );
      let shadowed = dir
        .table_in(OrgId::new(org.tenant_id), db.db_id, SchemaId::new(1), "qt")
        .ok_or("public.qt missing")?;
      assert_eq!(
        shadowed.policy_li.len(),
        1,
        "the same-named policy of public.qt must survive"
      );
    }
    exec_all(&mut admin, "DROP TRIGGER q_trg_t ON policy_s.qt").await?;
    assert_eq!(
      exec_err(&mut admin, "DROP TRIGGER q_trg_t ON policy_s.qt").await?,
      "42704",
      "the schema-qualified DROP TRIGGER must remove the targeted trigger"
    );
    assert_eq!(
      exec_err(&mut admin, "DROP POLICY q_pol ON policy_s.missing").await?,
      "42P01",
      "a missing policy table must be reported as an undefined table"
    );
    exec_all(
      &mut admin,
      "DROP POLICY IF EXISTS q_pol ON policy_s.missing",
    )
    .await?;
    // The shadowed trigger of `public.qt` is still live and drops on its own.
    exec_all(&mut admin, "DROP TRIGGER q_trg_t ON qt").await?;
    Ok(())
  })
}
