//! Nested correlated scalar subquery inside an uncorrelated `IN` subquery.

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
    .seed("nested_org", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("nested_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "nested_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn nested_correlated_scalar_subquery_inside_in_filters_by_part_and_supplier() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE n_part (p_partkey int8, p_name text);\n\
       CREATE TABLE n_ps (ps_partkey int8, ps_suppkey int8, ps_availqty int8);\n\
       CREATE TABLE n_line (l_partkey int8, l_suppkey int8, l_quantity int8, l_shipdate date);",
    )
    .await?;
    exec_all(
      &mut session,
      "INSERT INTO n_part VALUES (1, 'green a'), (2, 'green b'), (3, 'blue'), (4, 'green c');\n\
       INSERT INTO n_ps VALUES (1, 10, 100), (1, 11, 100), (2, 20, 100), (3, 30, 100), (4, 40, 100);\n\
       INSERT INTO n_line VALUES\n\
         (1, 10, 10, '1993-06-01'),\n\
         (1, 10, 10, '1993-07-01'),\n\
         (1, 11, 300, '1993-06-01'),\n\
         (2, 20, 200, '1993-06-01'),\n\
         (4, 40, 10, '1992-06-01');",
    )
    .await?;

    assert_eq!(
      cell_str(
        &mut session,
        "SELECT string_agg(ps_suppkey::text, ',' ORDER BY ps_suppkey) FROM n_ps \
         WHERE ps_partkey IN (SELECT p_partkey FROM n_part WHERE p_name LIKE 'green%') \
           AND ps_availqty > (SELECT 0.5 * sum(l_quantity) FROM n_line \
             WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey \
               AND l_shipdate >= '1993-01-01' AND l_shipdate < '1994-01-01')"
      )
      .await?
      .as_deref(),
      Some("10")
    );

    // The nested scalar subquery uses both correlation columns, so a row with
    // the right part but a different supplier must not reuse the other sum.
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT count(*) FROM n_ps \
         WHERE ps_availqty > (SELECT 0.5 * sum(l_quantity) FROM n_line \
           WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey \
             AND l_shipdate >= '1993-01-01' AND l_shipdate < '1994-01-01')"
      )
      .await?
      .as_deref(),
      Some("1")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
