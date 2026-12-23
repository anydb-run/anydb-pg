//! r10p26: Q20-style correlated scalar aggregate over a large inner table
//! stays within `work_mem` when the outer filter selects only a few keys.

#[path = "support/auth.rs"]
mod auth;
#[path = "support/mod.rs"]
mod support;

use core::str::from_utf8;
use std::rc::Rc;

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), String>;

async fn exec_all(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

async fn cell_str(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<Option<String>, String> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(query, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.into_iter().last() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
  )
}

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let cfg = AnyDbConfig {
    work_mem: 64 * 1024,
    ..AnyDbConfig::default()
  };
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
  engine
    .seed(
      "scalar_mem_org",
      "main_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("scalar_mem_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "scalar_mem_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn correlated_scalar_agg_dual_key_survives_work_mem() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE part (p_partkey int8 PRIMARY KEY, p_name text);",
    )
    .await?;
    exec_all(
      &mut session,
      "CREATE TABLE partsupp (ps_partkey int8, ps_suppkey int8, ps_availqty int8, PRIMARY KEY (ps_partkey, ps_suppkey));",
    )
    .await?;
    exec_all(
      &mut session,
      "CREATE TABLE lineitem (l_partkey int8, l_suppkey int8, l_quantity int8);",
    )
    .await?;
    for (key, name) in [
      (1_i64, "forest a"),
      (2, "forest b"),
      (3, "other c"),
      (4, "forest d"),
    ] {
      exec_all(
        &mut session,
        &format!("INSERT INTO part VALUES ({key}, '{name}');"),
      )
      .await?;
    }
    for (partkey, suppkey, avail) in [
      (1_i64, 1_i64, 10_i64),
      (1, 2, 20),
      (2, 1, 30),
      (3, 1, 40),
      (4, 1, 50),
    ] {
      exec_all(
        &mut session,
        &format!("INSERT INTO partsupp VALUES ({partkey}, {suppkey}, {avail});"),
      )
      .await?;
    }
    for (partkey, suppkey, quantity) in [(1_i64, 1_i64, 2_i64), (1, 1, 3), (1, 2, 7)] {
      exec_all(
        &mut session,
        &format!("INSERT INTO lineitem VALUES ({partkey}, {suppkey}, {quantity});"),
      )
      .await?;
    }
    exec_all(
      &mut session,
      "INSERT INTO lineitem VALUES (2, 1, NULL);",
    )
    .await?;
    // Unrelated inner groups alone exceed the 64 KiB work_mem budget.
    for key in 1..=1500_i64 {
      exec_all(
        &mut session,
        &format!("INSERT INTO lineitem VALUES ({}, {}, 1);", 10_000 + key, key),
      )
      .await?;
    }
    let sql = "SELECT string_agg( \
      ps.ps_partkey::text || '/' || ps.ps_suppkey::text || '=' || \
      coalesce((SELECT sum(l.l_quantity)::text FROM lineitem l \
        WHERE l.l_partkey = ps.ps_partkey AND l.l_suppkey = ps.ps_suppkey), 'null') || ':' || \
      coalesce((SELECT count(*)::text FROM lineitem l \
        WHERE l.l_partkey = ps.ps_partkey AND l.l_suppkey = ps.ps_suppkey \
        HAVING count(*) > 1), 'null'), ',' ORDER BY ps.ps_partkey, ps.ps_suppkey) \
      FROM partsupp ps \
      WHERE ps.ps_partkey IN (SELECT p.p_partkey FROM part p WHERE p.p_name LIKE 'forest%')";
    assert_eq!(
      cell_str(&mut session, sql).await?.as_deref(),
      Some("1/1=5:2,1/2=7:null,2/1=null:null,4/1=null:null")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
