//! Template cloning preserves object owners and table ACLs.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all};

use crate::{statement as pl_sql, support};

type TestResult = Result<(), String>;

fn owner_pair(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
) -> Result<(RoleId, RoleId), String> {
  let dir = engine.probe().dir.borrow();
  let schema = dir
    .schema(org, db, "s_own")
    .ok_or("cloned schema s_own is not resident")?;
  let table_owner = dir
    .table_in(org, db, schema.schema_id, "t")
    .ok_or("cloned table s_own.t is not resident")?
    .meta
    .owner;
  Ok((schema.owner_role_id, table_owner))
}

#[test]
fn clone_preserves_owner_and_table_acl() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, site0, admin_role) = engine
      .seed(
        "rev07f3e4a_own",
        "site0",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let tpl = engine
      .create_database(OrgId::new(org.tenant_id), "tpl_own", admin_role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), tpl.clone(), admin_role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut admin,
      "CREATE ROLE owner_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;\
       CREATE ROLE reader_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;\
       CREATE SCHEMA s_own;\
       ALTER SCHEMA s_own OWNER TO owner_u;\
       CREATE TABLE s_own.t (id int4, v text);\
       ALTER TABLE s_own.t OWNER TO owner_u;\
       GRANT SELECT ON s_own.t TO reader_u;",
    )
    .await?;

    let src_owner = owner_pair(&engine, OrgId::new(org.tenant_id), tpl.db_id)?;
    assert_eq!(
      cell_str(
        &mut admin,
        "SELECT has_table_privilege('owner_u', 's_own.t', 'SELECT')",
      )
      .await?
      .as_deref(),
      Some("t")
    );

    let mut clone_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), site0, admin_role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut clone_sess, "CREATE DATABASE dst_own TEMPLATE tpl_own").await?;
    let dst = engine
      .probe()
      .kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_own")
      .ok_or("missing cloned dst_own")?;
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), dst.clone(), admin_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    let dst_owner = owner_pair(&engine, OrgId::new(org.tenant_id), dst.db_id)?;
    assert_eq!(
      dst_owner, src_owner,
      "a clone must keep the source schema and table owners"
    );
    assert_eq!(
      cell_str(
        &mut dst_sess,
        "SELECT has_table_privilege('reader_u', 's_own.t', 'SELECT')",
      )
      .await?
      .as_deref(),
      Some("t"),
      "a clone must copy the source table ACL"
    );
    // The owner keeps implicit privileges only while it remains the owner.
    assert_eq!(
      cell_str(
        &mut dst_sess,
        "SELECT has_table_privilege('owner_u', 's_own.t', 'SELECT')",
      )
      .await?
      .as_deref(),
      Some("t")
    );
    Ok(())
  })
}
