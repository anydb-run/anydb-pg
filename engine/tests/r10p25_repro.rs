//! Temporary reproduction for correlated EXISTS work_mem failure.

#[path = "support/mod.rs"]
mod support;
#[path = "support/auth.rs"]
mod auth;
#[path = "support/pl_sql.rs"]
mod pl_sql;

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<MockTiKvClient>, String> {
  let mut cfg = AnyDbConfig::default();
  cfg.work_mem = 64 * 1024;
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
  engine
    .seed("probe_org", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("probe_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "probe_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn repro_q4_local_filter_prefix_memory() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    eprintln!("step build done");
    exec_all(
      &mut session,
      "CREATE TABLE orders (o_orderkey int8 PRIMARY KEY, o_orderdate int8);",
    )
    .await?;
    exec_all(
      &mut session,
      "CREATE TABLE lineitem (l_orderkey int8, l_linenumber int4, l_commitdate int8, l_receiptdate int8, PRIMARY KEY (l_orderkey, l_linenumber));",
    )
    .await?;
    eprintln!("step create done");
    for k in 0..1024_i64 {
      let date = if k < 5 { 15 } else { 100 };
      exec_all(
        &mut session,
        &format!("INSERT INTO orders VALUES ({k}, {date});"),
      )
      .await?;
    }
    eprintln!("step orders done");
    for k in 0..1024_i64 {
      for ln2 in 0..4 {
        exec_all(
          &mut session,
          &format!("INSERT INTO lineitem VALUES ({k}, {ln2}, 1, 2);"),
        )
        .await?;
      }
    }
    eprintln!("step lineitem done");
    let sql = "SELECT string_agg(o_orderkey::text, ',' ORDER BY o_orderkey) \
      FROM orders o WHERE o.o_orderdate >= 10 AND o.o_orderdate < 20 \
      AND EXISTS (SELECT 1 FROM lineitem l WHERE l.l_orderkey = o.o_orderkey AND l.l_commitdate < l.l_receiptdate)";
    let explain = cell_str(&mut session, &format!("EXPLAIN {sql}")).await?;
    eprintln!("EXPLAIN:\n{explain:?}");
    let result = cell_str(&mut session, sql).await;
    eprintln!("RESULT: {result:?}");
    assert_eq!(result?.as_deref(), Some("0,1,2,3,4"));
    Ok::<(), String>(())
  })?;
  Ok(())
}
