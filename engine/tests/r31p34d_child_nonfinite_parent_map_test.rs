//! `r31p34d`: a child partition NaN must mark the mapped parent column.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

#[test]
fn child_nan_marks_mapped_parent_numeric_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_sql(
      &mut session,
      "CREATE TABLE nf_parent (a numeric, k int) PARTITION BY RANGE (k)",
    )
    .await?;
    exec_sql(&mut session, "CREATE TABLE nf_child (k int, a numeric)").await?;
    exec_sql(
      &mut session,
      "ALTER TABLE nf_parent ATTACH PARTITION nf_child FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    exec_sql(
      &mut session,
      "INSERT INTO nf_parent (a, k) VALUES ('NaN', 5)",
    )
    .await?;

    let dir = engine.probe().dir.borrow();
    let parent = dir
      .table(org_id, db_id, "nf_parent")
      .ok_or("missing parent metadata")?;
    let child = dir
      .table(org_id, db_id, "nf_child")
      .ok_or("missing child metadata")?;
    let parent_a = parent
      .meta
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "a")
      .ok_or("missing parent column a")?;
    let parent_k = parent
      .meta
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "k")
      .ok_or("missing parent column k")?;
    let child_a = child
      .meta
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "a")
      .ok_or("missing child column a")?;
    assert!(child_a.has_non_finite_numeric);
    assert!(parent_a.has_non_finite_numeric);
    assert!(!parent_k.has_non_finite_numeric);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn direct_child_nan_marks_parent_numeric_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_sql(
      &mut session,
      "CREATE TABLE nfd_parent (a numeric, k int) PARTITION BY RANGE (k)",
    )
    .await?;
    exec_sql(&mut session, "CREATE TABLE nfd_child (k int, a numeric)").await?;
    exec_sql(
      &mut session,
      "ALTER TABLE nfd_parent ATTACH PARTITION nfd_child FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    exec_sql(
      &mut session,
      "INSERT INTO nfd_child (k, a) VALUES (5, 'NaN')",
    )
    .await?;

    let dir = engine.probe().dir.borrow();
    let parent = dir
      .table(org_id, db_id, "nfd_parent")
      .ok_or("missing parent metadata")?;
    let child = dir
      .table(org_id, db_id, "nfd_child")
      .ok_or("missing child metadata")?;
    let parent_a = parent
      .meta
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "a")
      .ok_or("missing parent column a")?;
    let child_a = child
      .meta
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "a")
      .ok_or("missing child column a")?;
    assert!(child_a.has_non_finite_numeric);
    assert!(parent_a.has_non_finite_numeric);
    Ok::<(), Box<dyn error::Error>>(())
  })
}
