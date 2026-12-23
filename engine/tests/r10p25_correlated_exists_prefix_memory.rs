//! r10p25: correlated EXISTS over a partial primary-key prefix stays within
//! `work_mem` when an outer local filter and multiple outer batches are used.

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
use hio::Runtime;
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
      "exists_mem_org",
      "main_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("exists_mem_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "exists_mem_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn correlated_exists_partial_prefix_probe_survives_outer_batches_under_work_mem() -> TestResult {
  let rt = Runtime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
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
    let selected_li: Vec<i64> = (1..=200_i64).chain(1025..=1224).collect();
    for key in 1..=2048_i64 {
      let date = if selected_li.contains(&key) { 15 } else { 100 };
      exec_all(
        &mut session,
        &format!("INSERT INTO orders VALUES ({key}, {date});"),
      )
      .await?;
    }
    for key in selected_li.iter().copied().chain(10_000..=12_000) {
      exec_all(
        &mut session,
        &format!("INSERT INTO lineitem VALUES ({key}, 1, 1, 2);"),
      )
      .await?;
    }
    let expected = selected_li
      .iter()
      .map(i64::to_string)
      .collect::<Vec<_>>()
      .join(",");
    let sql = "SELECT string_agg(o_orderkey::text, ',' ORDER BY o_orderkey) \
      FROM orders o WHERE o.o_orderdate >= 10 AND o.o_orderdate < 20 \
      AND EXISTS (SELECT 1 FROM lineitem l \
        WHERE l.l_orderkey = o.o_orderkey AND l.l_commitdate < l.l_receiptdate)";
    assert_eq!(
      cell_str(&mut session, sql).await?.as_deref(),
      Some(expected.as_str())
    );
    let not_exists = "SELECT string_agg(o_orderkey::text, ',' ORDER BY o_orderkey) \
      FROM orders o WHERE o.o_orderdate >= 10 AND o.o_orderdate < 20 \
      AND NOT EXISTS (SELECT 1 FROM lineitem l \
        WHERE l.l_orderkey = o.o_orderkey AND l.l_commitdate < l.l_receiptdate)";
    assert_eq!(cell_str(&mut session, not_exists).await?, None);
    Ok::<(), String>(())
  })?;
  Ok(())
}
