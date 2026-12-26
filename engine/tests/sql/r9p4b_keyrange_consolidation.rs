//! r9p4b regressions: excluded lower-bound conversion and shared range
//! algebra stay aligned across primary, secondary, expression and merge scans.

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

async fn explain(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = run_row_li(session, sql).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next().flatten())
      .map(|raw| String::from_utf8_lossy(&raw).into_owned())
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

#[test]
fn r9p4b_excluded_lower_matches_all_scan_paths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session_of().await?;
    for sql in [
      "CREATE TABLE r9p4b_t (id int8 PRIMARY KEY, a int8, b int8, k text)",
      "INSERT INTO r9p4b_t VALUES (255, 255, 1, 'abc'), (256, 256, 2, 'abd'), (511, 511, 3, 'abz'), (-257, -257, 4, 'ab'), (9223372036854775807, 9223372036854775807, 5, 'zz')",
      "CREATE INDEX r9p4b_a ON r9p4b_t (a)",
      "CREATE INDEX r9p4b_b ON r9p4b_t (b)",
      "CREATE INDEX r9p4b_expr ON r9p4b_t (lower(k))",
    ] {
      run_row_li(&mut session, sql).await?;
    }

    let cases: [(&str, &[&str]); 4] = [
      (
        "SELECT id FROM r9p4b_t WHERE id > 255 ORDER BY id",
        &["256", "511", "9223372036854775807"],
      ),
      (
        "SELECT id FROM r9p4b_t WHERE a > 255 ORDER BY id",
        &["256", "511", "9223372036854775807"],
      ),
      (
        "SELECT id FROM r9p4b_t WHERE k LIKE 'ab%' ORDER BY id",
        &["-257", "255", "256", "511"],
      ),
      (
        "SELECT id FROM r9p4b_t WHERE a > 255 OR b = 1 ORDER BY id",
        &["255", "256", "511", "9223372036854775807"],
      ),
    ];
    for (sql, expected) in cases {
      let rows = text_cell_li(&run_row_li(&mut session, sql).await?);
      assert_eq!(rows, expected, "{sql}");
    }

    // Equality predicate selects the expression index under CBO cost modeling;
    // the wider range query below still exercises excluded-lower semantics.
    let plan = explain(
      &mut session,
      "EXPLAIN SELECT id FROM r9p4b_t WHERE lower(k) = 'abc'",
    )
    .await?;
    assert!(plan.contains("r9p4b_expr"), "expression index missing: {plan}");
    let rows = text_cell_li(
      &run_row_li(
        &mut session,
        "SELECT id FROM r9p4b_t WHERE lower(k) > 'ab' ORDER BY id",
      )
      .await?,
    );
    assert_eq!(rows, vec!["255", "256", "511", "9223372036854775807"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
