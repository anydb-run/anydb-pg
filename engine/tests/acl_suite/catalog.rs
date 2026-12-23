//! `r4e3c` end-to-end tests for `pg_class.relacl`, `pg_default_acl.defaclacl`, and `aclexplode`.

use core::str::from_utf8;
use std::rc::Rc;

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgOrgAuth};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::login;
use crate::{
  pl_sql::{cell_str, exec_all, sql},
  support::mock_engine,
};

type TestResult = Result<(), String>;

const ORG: &str = "r4e3c_real_acl_e2e";

async fn setup_session() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  String,
> {
  let engine = Rc::new(mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(ORG)).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, ORG, "admin", "main_db").await?;
  let session = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
  Ok((engine, session))
}

async fn query_row_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<Vec<Vec<Option<String>>>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  let mut row_li = Vec::with_capacity(batch.row_li.len());
  for row in batch.row_li {
    let mut cell_li = Vec::with_capacity(row.len());
    for cell in row.iter() {
      let parsed = match cell {
        Some(raw) => Some(from_utf8(raw).map_err(|err| err.to_string())?.to_owned()),
        None => None,
      };
      cell_li.push(parsed);
    }
    row_li.push(cell_li);
  }
  Ok(row_li)
}

#[test]
fn e2e_relacl_aclexplode_default_acl_and_record_field() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (_engine, mut session) = setup_session().await?;
    exec_all(
      &mut session,
      r#"
      CREATE ROLE role_a NOLOGIN;
      CREATE TABLE orders (id int8 PRIMARY KEY);
      GRANT INSERT ON orders TO role_a WITH GRANT OPTION;
      GRANT SELECT ON orders TO role_a;
      GRANT SELECT ON orders TO PUBLIC;
      GRANT USAGE, CREATE ON SCHEMA public TO role_a;
      GRANT CONNECT ON DATABASE main_db TO role_a;
      ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO role_a;
      "#,
    )
    .await?;

    let admin_oid = cell_str(
      &mut session,
      "SELECT oid FROM pg_roles WHERE rolname = 'admin'",
    )
    .await?
    .ok_or_else(|| String::from("missing admin oid"))?;
    let role_a_oid = cell_str(
      &mut session,
      "SELECT oid FROM pg_roles WHERE rolname = 'role_a'",
    )
    .await?
    .ok_or_else(|| String::from("missing role_a oid"))?;

    let relacl = cell_str(
      &mut session,
      "SELECT relacl::text FROM pg_class WHERE relname = 'orders'",
    )
    .await?
    .ok_or_else(|| String::from("missing orders relacl"))?;
    assert_eq!(relacl, "{=r/admin,role_a=a*r/admin}");

    let exploded = query_row_li(
      &mut session,
      "SELECT grantor, grantee, privilege_type, is_grantable
       FROM pg_class, aclexplode(relacl)
       WHERE relname = 'orders'
       ORDER BY grantee, privilege_type",
    )
    .await?;
    assert_eq!(
      exploded,
      vec![
        vec![
          Some(admin_oid.clone()),
          Some(String::from("0")),
          Some(String::from("SELECT")),
          Some(String::from("f")),
        ],
        vec![
          Some(admin_oid.clone()),
          Some(role_a_oid.clone()),
          Some(String::from("INSERT")),
          Some(String::from("t")),
        ],
        vec![
          Some(admin_oid.clone()),
          Some(role_a_oid.clone()),
          Some(String::from("SELECT")),
          Some(String::from("f")),
        ],
      ]
    );

    let field_li = query_row_li(
      &mut session,
      "SELECT (aclexplode(relacl)).grantee FROM pg_class WHERE relname = 'orders'",
    )
    .await?;
    assert_eq!(
      field_li,
      vec![
        vec![Some(String::from("0"))],
        vec![Some(role_a_oid.clone())],
        vec![Some(role_a_oid.clone())],
      ]
    );

    let star_li = query_row_li(
      &mut session,
      "SELECT (aclexplode(relacl)).* FROM pg_class WHERE relname = 'orders'",
    )
    .await?;
    assert_eq!(star_li, exploded);

    let sub_li = query_row_li(
      &mut session,
      "SELECT (d).privilege_type, (d).is_grantable
       FROM (SELECT aclexplode(relacl) AS d FROM pg_class WHERE relname = 'orders') sub",
    )
    .await?;
    assert_eq!(
      sub_li,
      vec![
        vec![Some(String::from("SELECT")), Some(String::from("f"))],
        vec![Some(String::from("INSERT")), Some(String::from("t"))],
        vec![Some(String::from("SELECT")), Some(String::from("f"))],
      ]
    );

    let lateral_li = query_row_li(
      &mut session,
      "SELECT relname, a.grantee, a.privilege_type
       FROM pg_class, LATERAL aclexplode(relacl) AS a
       WHERE relname = 'orders'",
    )
    .await?;
    assert_eq!(lateral_li.len(), 3);

    // NULL and empty aclitem[] produce zero rows.
    assert!(
      query_row_li(&mut session, "SELECT * FROM aclexplode(NULL)")
        .await?
        .is_empty()
    );
    assert!(
      query_row_li(&mut session, "SELECT * FROM aclexplode('{}'::aclitem[])")
        .await?
        .is_empty()
    );
    assert!(
      query_row_li(&mut session, "SELECT (aclexplode(NULL)).grantee")
        .await?
        .is_empty()
    );

    // Schema, database, and default ACL catalog columns are populated.
    let nspacl = cell_str(
      &mut session,
      "SELECT nspacl::text FROM pg_namespace WHERE nspname = 'public'",
    )
    .await?;
    assert_eq!(nspacl.as_deref(), Some("{=U/admin,role_a=UC/admin}"));

    let datacl = cell_str(
      &mut session,
      "SELECT datacl::text FROM pg_database WHERE datname = 'main_db'",
    )
    .await?;
    assert_eq!(datacl.as_deref(), Some("{role_a=c/admin}"));

    let defacl_li = query_row_li(
      &mut session,
      "SELECT defaclobjtype, a.grantee, a.privilege_type
       FROM pg_default_acl, aclexplode(defaclacl) AS a",
    )
    .await?;
    assert_eq!(
      defacl_li,
      vec![vec![
        Some(String::from("r")),
        Some(role_a_oid),
        Some(String::from("SELECT")),
      ]]
    );

    // NULL field inside composite record decodes as SQL NULL.
    let null_row = query_row_li(&mut session, "SELECT (ROW(10, NULL::text)).f2 IS NULL").await?;
    assert_eq!(null_row, vec![vec![Some(String::from("t"))]]);
    Ok(())
  })
}
