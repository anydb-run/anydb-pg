//! Issue 07e review: target-list SRFs, row 3VL and empty `VALUES` expansion.

use std::error;

use anydb_pg_engine::AnyDbConfig;
use handle::{cell, run};
use hio::MockRuntime;

use crate::{handle, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn target_list_jsonb_array_elements_expands_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    let out = run(
      &mut session,
      "SELECT JSONB_ARRAY_ELEMENTS('[1,2,3]'::JSONB)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 3);
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 1, 0), "2");
    assert_eq!(cell(&out, 2, 0), "3");

    let out = run(
      &mut session,
      "SELECT JSONB_ARRAY_ELEMENTS_TEXT('[1,2]'::JSONB)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 1, 0), "2");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn row_any_uses_three_valued_logic_per_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    // `(NULL, 1)` is definitely unequal to `(3, 2)` because the second column
    // differs, so the result is FALSE rather than NULL.
    let out = run(&mut session, "SELECT (NULL, 1) = ANY(SELECT 3, 2)").await?;
    assert_eq!(cell(&out, 0, 0), "f");

    let out = run(&mut session, "SELECT NOT ((NULL, 1) = ANY(SELECT 3, 2))").await?;
    assert_eq!(cell(&out, 0, 0), "t");

    // No column is definitely unequal, so the NULL stays visible.
    let out = run(&mut session, "SELECT (NULL, 1) = ANY(SELECT 1, 1)").await?;
    assert_eq!(cell(&out, 0, 0), "");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn correlated_update_filter_and_assignment_use_the_current_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    run(
      &mut session,
      "CREATE TABLE corr_item (id INT4 PRIMARY KEY, v INT4, seen INT4)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO corr_item VALUES (1, 10, 0), (2, 20, 0)",
    )
    .await?;
    run(&mut session, "CREATE TABLE corr_log (id INT4, pts INT4)").await?;
    run(
      &mut session,
      "INSERT INTO corr_log VALUES (1, 5), (1, 7), (2, 3)",
    )
    .await?;

    let out = run(
      &mut session,
      "UPDATE corr_item s SET seen = (SELECT count(*) FROM corr_log l WHERE l.id = s.id) \
       WHERE EXISTS (SELECT 1 FROM corr_log l WHERE l.id = s.id AND l.pts > 4)",
    )
    .await?;
    assert_eq!(out.tag, "UPDATE 1");

    let out = run(&mut session, "SELECT id, seen FROM corr_item ORDER BY id").await?;
    assert_eq!(cell(&out, 0, 1), "2");
    assert_eq!(cell(&out, 1, 1), "0");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn row_any_over_unnest_cross_product_keeps_null_array_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    run(&mut session, "CREATE TABLE cp_item (a INT4, b INT4)").await?;
    run(
      &mut session,
      "INSERT INTO cp_item VALUES (1, 3), (1, 4), (2, 3), (2, 4), (3, 3)",
    )
    .await?;

    let out = run(
      &mut session,
      "SELECT a, b FROM cp_item \
       WHERE (a, b) = ANY(SELECT x, y FROM UNNEST(ARRAY[1,2]) x, UNNEST(ARRAY[3,4]) y) \
       ORDER BY a, b",
    )
    .await?;
    assert_eq!(out.row_li.len(), 4);

    // `unnest(NULL)` yields an empty row set, so the membership test is FALSE
    // rather than NULL.
    let out = run(
      &mut session,
      "SELECT count(*) FROM cp_item \
       WHERE (a, b) = ANY(SELECT x, y FROM UNNEST(CAST(NULL AS INT[])) x, \
       UNNEST(ARRAY[3,4]) y)",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn empty_unnest_in_values_inserts_no_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    run(&mut session, "CREATE TABLE unnest_insert (x INT4)").await?;
    let out = run(
      &mut session,
      "INSERT INTO unnest_insert VALUES (UNNEST(ARRAY[]::INT[]))",
    )
    .await?;
    assert_eq!(out.tag, "INSERT 0 0");

    let out = run(&mut session, "SELECT count(*) FROM unnest_insert").await?;
    assert_eq!(cell(&out, 0, 0), "0");

    let out = run(
      &mut session,
      "INSERT INTO unnest_insert VALUES (UNNEST(ARRAY[1, 2]))",
    )
    .await?;
    assert_eq!(out.tag, "INSERT 0 2");

    let out = run(&mut session, "SELECT count(*) FROM unnest_insert").await?;
    assert_eq!(cell(&out, 0, 0), "2");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
