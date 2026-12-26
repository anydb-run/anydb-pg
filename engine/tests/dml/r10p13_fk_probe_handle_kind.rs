//! Regression coverage for `r10p13`: FK probes must compile index specs with
//! the owning table's handle kind so non-integer primary keys decode cleanly.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::{exec, try_exec};

use crate::{simple, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn setup_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed(
      "r10p13_org",
      "r10p13_db",
      "r10p13_user",
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

#[test]
fn r10p13_text_primary_key_fk_probe_and_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = setup_session().await?;
    exec(
      &mut sess,
      "CREATE TABLE p (id text PRIMARY KEY, code int UNIQUE);
       CREATE TABLE c (id text PRIMARY KEY, pcode int REFERENCES p(code));
       CREATE INDEX idx_c_pcode ON c(pcode);
       INSERT INTO p VALUES ('p1', 100);
       INSERT INTO c VALUES ('c1', 100);",
    )
    .await?;

    let err = try_exec(&mut sess, "DELETE FROM p WHERE id = 'p1';")
      .await
      .expect_err("deleting a referenced parent must fail with 23503");
    assert_eq!(err.sqlstate, "23503");

    exec(&mut sess, "UPDATE c SET pcode = 100 WHERE id = 'c1';").await?;
    let rows = exec(&mut sess, "SELECT id, pcode FROM c ORDER BY id;").await?;
    assert_eq!(rows.row_li.len(), 1);
    assert_eq!(rows.row_li[0][0].as_deref(), Some(b"c1".as_slice()));
    assert_eq!(rows.row_li[0][1].as_deref(), Some(b"100".as_slice()));

    exec(&mut sess, "DELETE FROM c WHERE id = 'c1';").await?;
    exec(&mut sess, "DELETE FROM p WHERE id = 'p1';").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p13_composite_primary_key_fk_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = setup_session().await?;
    exec(
      &mut sess,
      "CREATE TABLE pc (a text, b text, code int UNIQUE, PRIMARY KEY (a, b));
       CREATE TABLE cc (a text, b text, pcode int REFERENCES pc(code), PRIMARY KEY (a, b));
       CREATE INDEX idx_cc_pcode ON cc(pcode);
       INSERT INTO pc VALUES ('a', 'b', 100);
       INSERT INTO cc VALUES ('c', 'd', 100);",
    )
    .await?;

    let err = try_exec(&mut sess, "DELETE FROM pc WHERE a = 'a' AND b = 'b';")
      .await
      .expect_err("deleting a referenced composite-key parent must fail with 23503");
    assert_eq!(err.sqlstate, "23503");
    exec(
      &mut sess,
      "UPDATE cc SET pcode = 100 WHERE a = 'c' AND b = 'd';",
    )
    .await?;

    exec(&mut sess, "DELETE FROM cc WHERE a = 'c' AND b = 'd';").await?;
    exec(&mut sess, "DELETE FROM pc WHERE a = 'a' AND b = 'b';").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p13_uuid_primary_key_fk_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = setup_session().await?;
    exec(
      &mut sess,
      "CREATE TABLE pu (id uuid PRIMARY KEY, code int UNIQUE);
       CREATE TABLE cu (id uuid PRIMARY KEY, pcode int REFERENCES pu(code));
       CREATE INDEX idx_cu_pcode ON cu(pcode);
       INSERT INTO pu VALUES ('11111111-1111-1111-1111-111111111111'::uuid, 100);
       INSERT INTO cu VALUES ('22222222-2222-2222-2222-222222222222'::uuid, 100);",
    )
    .await?;

    let err = try_exec(
      &mut sess,
      "DELETE FROM pu WHERE id = '11111111-1111-1111-1111-111111111111'::uuid;",
    )
    .await
    .expect_err("deleting a referenced UUID-key parent must fail with 23503");
    assert_eq!(err.sqlstate, "23503");
    exec(
      &mut sess,
      "UPDATE cu SET pcode = 100 WHERE id = '22222222-2222-2222-2222-222222222222'::uuid;",
    )
    .await?;

    exec(
      &mut sess,
      "DELETE FROM cu WHERE id = '22222222-2222-2222-2222-222222222222'::uuid;",
    )
    .await?;
    exec(
      &mut sess,
      "DELETE FROM pu WHERE id = '11111111-1111-1111-1111-111111111111'::uuid;",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
