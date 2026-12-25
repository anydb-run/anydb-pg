//! Regression tests for PG1_02 (`USING`/`NATURAL` record metadata & scaling)
//! and PG1_03 (wide-scope / multi-join column resolution).

use std::fmt::Write;

use anydb_base::{SQLSTATE_AMBIGUOUS_COLUMN, SQLSTATE_UNDEFINED_COLUMN, SqlType};
use anydb_plan::{Error, PlanIr};

use crate::support::{bind, out_type, snapshot};

fn bind_plain(sql: &str) -> Result<PlanIr, Error> {
  let schema = snapshot("");
  bind(&schema, sql)
}

#[test]
fn using_passthrough_composite_preserves_record_key() -> Result<(), Error> {
  let plan = bind_plain(
    "SELECT (d).f2 FROM (SELECT 1 AS k, ROW(7, 'ok') AS d) a JOIN (SELECT 1 AS k) b USING (k)",
  )?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Text));
  Ok(())
}

#[test]
fn natural_join_passthrough_composite_preserves_record_key() -> Result<(), Error> {
  let plan = bind_plain(
    "SELECT (d).f1 FROM (SELECT 1 AS k, ROW(42, 'ok') AS d) a NATURAL JOIN (SELECT 1 AS k) b",
  )?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Int4));
  Ok(())
}

#[test]
fn using_full_join_passthrough_composite_preserves_record_key() -> Result<(), Error> {
  let plan = bind_plain(
    "SELECT (d).f2 FROM (SELECT 1 AS k, ROW(7, 'ok') AS d) a FULL JOIN (SELECT 1 AS k) b USING (k)",
  )?;
  assert_eq!(out_type(&plan, 0), Some(SqlType::Text));
  Ok(())
}

#[test]
fn using_merged_composite_key_matches_field_layout_or_clears() -> Result<(), Error> {
  let matching = bind_plain(
    "SELECT (r).f2 FROM (SELECT ROW(1, 'ok') AS r) a JOIN (SELECT ROW(1, 'ok') AS r) b USING (r)",
  )?;
  assert_eq!(out_type(&matching, 0), Some(SqlType::Text));

  let mismatched = bind_plain(
    "SELECT (r).f2 FROM (SELECT ROW(1, 'a') AS r) a JOIN (SELECT ROW(1, 2) AS r) b USING (r)",
  );
  assert!(matches!(
    mismatched,
    Err(Error::Unsupported("anonymous record field"))
  ));
  Ok(())
}

#[test]
fn wide_table_unqualified_and_qualified_resolution_semantics() -> Result<(), Error> {
  let mut ddl = String::from("CREATE TABLE wide (");
  let mut unqual = String::from("SELECT ");
  let mut qual = String::from("SELECT ");
  let col_cnt = 600usize;
  for idx in 0..col_cnt {
    if idx > 0 {
      ddl.push_str(", ");
      unqual.push_str(", ");
      qual.push_str(", ");
    }
    let _ = write!(ddl, "c{idx} int");
    let _ = write!(unqual, "c{idx}");
    let _ = write!(qual, "w.c{idx}");
  }
  ddl.push_str(");");
  unqual.push_str(" FROM wide;");
  qual.push_str(" FROM wide w;");

  let schema = snapshot(&ddl);
  let unqual_plan = bind(&schema, &unqual)?;
  assert_eq!(unqual_plan.output_li().len(), col_cnt);
  assert_eq!(out_type(&unqual_plan, col_cnt - 1), Some(SqlType::Int4));

  let qual_plan = bind(&schema, &qual)?;
  assert_eq!(qual_plan.output_li().len(), col_cnt);
  assert_eq!(out_type(&qual_plan, col_cnt - 1), Some(SqlType::Int4));

  let missing_qual = bind(&schema, "SELECT ghost.c599 FROM wide w");
  match missing_qual {
    Err(Error::MissingFromEntry { table }) => assert_eq!(table.as_ref(), "ghost"),
    other => panic!("expected MissingFromEntry for ghost, got {other:?}"),
  }

  let missing_col = bind(&schema, "SELECT w.no_such_col FROM wide w");
  match missing_col {
    Err(err) => assert_eq!(err.sqlstate(), SQLSTATE_UNDEFINED_COLUMN),
    Ok(_) => panic!("unknown column bound"),
  }
  Ok(())
}

#[test]
fn wide_natural_join_and_twenty_way_join_bind_cleanly() -> Result<(), Error> {
  let mut ddl = String::from("CREATE TABLE n1 (");
  let col_cnt = 500usize;
  for idx in 0..col_cnt {
    if idx > 0 {
      ddl.push_str(", ");
    }
    let _ = write!(ddl, "c{idx} int");
  }
  ddl.push_str(");\nCREATE TABLE n2 (");
  for idx in 0..col_cnt {
    if idx > 0 {
      ddl.push_str(", ");
    }
    let _ = write!(ddl, "c{idx} int");
  }
  ddl.push_str(");");

  let schema = snapshot(&ddl);
  let natural_plan = bind(&schema, "SELECT * FROM n1 NATURAL JOIN n2")?;
  assert_eq!(natural_plan.output_li().len(), col_cnt);

  let natural_last = bind(
    &schema,
    "SELECT c499, n1.c0, n2.c499 FROM n1 NATURAL JOIN n2",
  )?;
  assert_eq!(natural_last.output_li().len(), 3);

  let mut join_ddl = String::new();
  for tbl in 0..20usize {
    let _ = write!(join_ddl, "CREATE TABLE j{tbl} (id int, ");
    for c in 0..59usize {
      if c > 0 {
        join_ddl.push_str(", ");
      }
      let _ = write!(join_ddl, "u{tbl}_{c} int");
    }
    join_ddl.push_str(");\n");
  }
  let join_schema = snapshot(&join_ddl);
  let mut join_sql = String::from("SELECT j0.u0_0, j10.u10_30, j19.u19_58 FROM j0");
  for tbl in 1..20usize {
    let prev = tbl - 1;
    let _ = write!(join_sql, " JOIN j{tbl} ON j{prev}.id = j{tbl}.id");
  }
  let join_plan = bind(&join_schema, &join_sql)?;
  assert_eq!(join_plan.output_li().len(), 3);

  let ambig = bind(
    &join_schema,
    "SELECT id FROM j0 JOIN j1 ON j0.id = j1.id JOIN j2 ON j1.id = j2.id JOIN j3 ON j2.id = j3.id",
  );
  match ambig {
    Err(err) => assert_eq!(err.sqlstate(), SQLSTATE_AMBIGUOUS_COLUMN),
    Ok(_) => panic!("ambiguous column bound"),
  }
  Ok(())
}
