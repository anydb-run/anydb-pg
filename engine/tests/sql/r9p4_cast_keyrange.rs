//! r9p4 regressions: cast width direction and type modifiers must keep range
//! pruning aligned with PostgreSQL full-scan semantics.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use hio::MockRuntime;

use crate::{encoded::run_row_li, support};

type TestResult = Result<(), Box<dyn error::Error>>;
type RawRow = Vec<Option<Vec<u8>>>;
type RawTable = Vec<RawRow>;

async fn session_of() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let lookup = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids");
  Ok(EmbedSqlSession::new(engine, lookup.identity))
}

fn text_cell_li(row_li: &RawTable) -> Vec<String> {
  row_li
    .iter()
    .map(|row| {
      row
        .first()
        .and_then(|cell| cell.as_ref())
        .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
    })
    .collect()
}

#[test]
fn r9p4_cast_typmod_and_narrowing_match_pg() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session_of().await?;
    let rows = run_row_li(&mut session, "SELECT 'abcdef'::varchar(2)").await?;
    assert_eq!(text_cell_li(&rows), vec![String::from("ab")]);
    let rows = run_row_li(&mut session, "SELECT 'ab'::char(4)").await?;
    assert_eq!(text_cell_li(&rows), vec![String::from("ab  ")]);

    run_row_li(
      &mut session,
      "CREATE TABLE cast_t (k text PRIMARY KEY, v int4)",
    )
    .await?;
    run_row_li(
      &mut session,
      "INSERT INTO cast_t VALUES ('ab', 1), ('abcdef', 2), ('z', 3)",
    )
    .await?;
    let rows = run_row_li(
      &mut session,
      "SELECT k FROM cast_t WHERE k::varchar(2) = 'ab' ORDER BY k",
    )
    .await?;
    assert_eq!(
      text_cell_li(&rows),
      vec![String::from("ab"), String::from("abcdef")]
    );

    let rows = run_row_li(
      &mut session,
      "SELECT k FROM cast_t WHERE k = 'abcdef'::varchar(2) ORDER BY k",
    )
    .await?;
    assert_eq!(text_cell_li(&rows), vec![String::from("ab")]);

    run_row_li(
      &mut session,
      "CREATE TABLE narrow_t (id int8 PRIMARY KEY, v int4)",
    )
    .await?;
    run_row_li(
      &mut session,
      "INSERT INTO narrow_t VALUES (1, 10), (100000, 20)",
    )
    .await?;
    let err = run_row_li(
      &mut session,
      "SELECT v FROM narrow_t WHERE id::smallint = 1",
    )
    .await
    .expect_err("narrowing cast must overflow big row");
    assert!(err.to_string().contains("22003"), "err={err}");

    let rows = run_row_li(&mut session, "SELECT v FROM narrow_t WHERE id::bigint = 1").await?;
    assert_eq!(text_cell_li(&rows), vec![String::from("10")]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p4_widening_text_cast_keeps_range_pruning() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session_of().await?;
    run_row_li(
      &mut session,
      "CREATE TABLE cast_prune_t (k text PRIMARY KEY, v int4)",
    )
    .await?;
    run_row_li(
      &mut session,
      "INSERT INTO cast_prune_t VALUES ('ab', 1), ('abcdef', 2), ('z', 3)",
    )
    .await?;
    let rows = run_row_li(
      &mut session,
      "SELECT k FROM cast_prune_t WHERE k::varchar = 'ab' ORDER BY k",
    )
    .await?;
    assert_eq!(text_cell_li(&rows), vec![String::from("ab")]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
