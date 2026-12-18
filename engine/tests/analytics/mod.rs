//! Calendar, grouping, window and analytics regressions.

use anydb_pg_engine::QueryOutcome;
use hio::MockRuntime;
use session::{new_session, sql};

use crate::session;

type TestResult = Result<(), String>;

fn first_text(out: &QueryOutcome) -> String {
  cell_text(out, 0, 0)
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|row| row.get(col))
    .and_then(Option::as_deref)
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

macro_rules! run {
  ($session:expr, $query:expr $(,)?) => {
    sql($session.execute($query).await)
  };
}

mod issue07g1_analytic;
mod issue07g1a_regression;
mod issue07g2b_umami_query;
