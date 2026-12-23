//! Correlated `EXISTS` / `NOT EXISTS` with inequality residuals.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all};

use crate::{auth, pl_sql, support};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed("exists_org", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("exists_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "exists_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn exists_and_not_exists_keep_inequality_correlation_residuals() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE e21_line (l_orderkey int8, l_suppkey int8, l_receiptdate date, l_commitdate date);",
    )
    .await?;
    exec_all(
      &mut session,
      "INSERT INTO e21_line VALUES \
         (1, 10, '1993-01-10', '1993-01-05'), \
         (1, 11, '1993-01-04', '1993-01-05'), \
         (2, 20, '1993-01-10', '1993-01-05'), \
         (2, 21, '1993-01-10', '1993-01-05'), \
         (3, 30, '1993-01-10', '1993-01-05'), \
         (4, 40, '1993-01-10', '1993-01-05'), \
         (4, 41, '1993-01-09', '1993-01-05'), \
         (4, 42, '1993-01-10', '1993-01-05');",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT string_agg(l_orderkey::text || ':' || l_suppkey::text, ',' ORDER BY l_orderkey, l_suppkey) \
         FROM e21_line l1 \
         WHERE l1.l_receiptdate > l1.l_commitdate \
           AND EXISTS (SELECT * FROM e21_line l2 \
             WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) \
           AND NOT EXISTS (SELECT * FROM e21_line l3 \
             WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey \
               AND l3.l_receiptdate > l3.l_commitdate)"
      )
      .await?
      .as_deref(),
      Some("1:10")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
