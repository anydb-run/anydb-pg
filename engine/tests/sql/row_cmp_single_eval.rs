//! Ordered row comparison evaluates each operand at most once.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_engine::AnyDbConfig;
use auth::login;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{auth, pl_sql, support};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed("row_cmp", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("row_cmp")).map_err(|e| e.to_string())?;
  let admin = login(&auth, "row_cmp", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn volatile_row_operand_runs_once_in_the_deciding_column() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(&mut session, "CREATE SEQUENCE rc_decide;").await?;
    // `nextval` is the leading column and decides the order, so the whole
    // comparison must consume exactly one sequence value.
    assert_eq!(
      cell_str(&mut session, "SELECT (nextval('rc_decide'), 10) < (2, 0)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_decide')")
        .await?
        .as_deref(),
      Some("2")
    );
    // A volatile right operand is also evaluated once.
    assert_eq!(
      cell_str(&mut session, "SELECT (2, 9) < (nextval('rc_decide'), 10)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_decide')")
        .await?
        .as_deref(),
      Some("4")
    );
    // Both rows carry one volatile operand; each side runs once.
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT (nextval('rc_decide'), 1) < (nextval('rc_decide'), 2)"
      )
      .await?
      .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_decide')")
        .await?
        .as_deref(),
      Some("7")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn volatile_row_operand_runs_once_in_a_non_deciding_column() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(&mut session, "CREATE SEQUENCE rc_second;").await?;
    // The second column decides, and its volatile operand still runs once.
    assert_eq!(
      cell_str(&mut session, "SELECT (1, nextval('rc_second')) <= (1, 20)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_second')")
        .await?
        .as_deref(),
      Some("2")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT (1, nextval('rc_second')) < (1, 0)")
        .await?
        .as_deref(),
      Some("f")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_second')")
        .await?
        .as_deref(),
      Some("4")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn row_comparison_keeps_ordering_and_null_behavior() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    for (query, want) in [
      ("SELECT (1, 2) < (1, 3)", Some("t")),
      ("SELECT (1, 3) < (1, 2)", Some("f")),
      ("SELECT (1, 2) <= (1, 2)", Some("t")),
      ("SELECT (1, 2) < (1, 2)", Some("f")),
      ("SELECT (1, 2) >= (1, 2)", Some("t")),
      ("SELECT (1, 2) > (1, 2)", Some("f")),
      ("SELECT (2, 0) < (1, 9)", Some("f")),
      ("SELECT (1, NULL) < (2, 0)", Some("t")),
      ("SELECT (1, NULL) < (1, 0)", None),
      ("SELECT (NULL, 1) < (2, 0)", None),
      ("SELECT ((1, 2), 3) < ((1, 2), 4)", Some("t")),
      ("SELECT ((1, 2), 3) < ((1, 3), 0)", Some("t")),
    ] {
      assert_eq!(
        cell_str(&mut session, query).await?.as_deref(),
        want,
        "row comparison result for {query}"
      );
    }
    assert_eq!(
      exec_err(&mut session, "SELECT (1, 2) < (1, 2, 3)").await?,
      "42804"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn row_comparison_filters_table_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE rc_t (a int4, b int4);\
       INSERT INTO rc_t VALUES (1, 2), (1, 3), (2, 0);\
       INSERT INTO rc_t VALUES (1, NULL);",
    )
    .await?;
    for (query, want) in [
      ("SELECT count(*) FROM rc_t WHERE (a, b) < (2, 0)", "3"),
      ("SELECT count(*) FROM rc_t WHERE (a, b) >= (1, 3)", "2"),
      ("SELECT count(*) FROM rc_t WHERE (a, b) < (1, 0)", "0"),
    ] {
      assert_eq!(
        cell_str(&mut session, query).await?.as_deref(),
        Some(want),
        "row comparison count for {query}"
      );
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn later_row_column_is_skipped_after_a_decision() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(&mut session, "CREATE SEQUENCE rc_lazy;").await?;
    // The first column decides, so the later volatile operand never runs.
    assert_eq!(
      cell_str(&mut session, "SELECT (1, nextval('rc_lazy')) < (2, 0)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_lazy')")
        .await?
        .as_deref(),
      Some("1")
    );
    // The first column ties, so the later operand runs exactly once.
    assert_eq!(
      cell_str(&mut session, "SELECT (2, nextval('rc_lazy')) < (2, 0)")
        .await?
        .as_deref(),
      Some("f")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_lazy')")
        .await?
        .as_deref(),
      Some("3")
    );
    // A skipped later column also hides its error.
    assert_eq!(
      cell_str(&mut session, "SELECT (1, 1 / 0) < (2, 0)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      exec_err(&mut session, "SELECT (2, 1 / 0) < (2, 0)").await?,
      "22012"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn random_row_operand_is_accepted_and_comparable() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    // `random()` lies in `[0, 1)`, so these results are deterministic even
    // though the operand is volatile.
    assert_eq!(
      cell_str(&mut session, "SELECT (random(), 1) < (2, 0)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT (random(), 1) < (0, 0)")
        .await?
        .as_deref(),
      Some("f")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT (1, random()) <= (1, 1.0)")
        .await?
        .as_deref(),
      Some("t")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn row_comparison_treats_a_right_side_null_symmetrically() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    for (query, want) in [
      ("SELECT (1, 2) < (1, NULL)", None),
      ("SELECT (1, 2) < (2, NULL)", Some("t")),
      ("SELECT (1, 2) < (NULL, 0)", None),
      ("SELECT (1, 2) > (2, NULL)", Some("f")),
    ] {
      assert_eq!(
        cell_str(&mut session, query).await?.as_deref(),
        want,
        "row comparison result for {query}"
      );
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn volatile_filter_operand_runs_once_per_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE rc_filter (a int4);\
       INSERT INTO rc_filter VALUES (2);\
       CREATE SEQUENCE rc_filter_seq;",
    )
    .await?;
    // The leading column ties, so the volatile second column runs once and the
    // comparison is false.
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT count(*) FROM rc_filter WHERE (a, nextval('rc_filter_seq')) < (2, 0)"
      )
      .await?
      .as_deref(),
      Some("0")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_filter_seq')")
        .await?
        .as_deref(),
      Some("2")
    );
    // A scalar subquery operand is evaluated from the executor, not folded
    // into a constant at plan time.
    assert_eq!(
      cell_str(&mut session, "SELECT (1, (SELECT 2)) < (1, 3)")
        .await?
        .as_deref(),
      Some("t")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn sql_udf_row_comparison_runs_a_volatile_operand_once() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE SEQUENCE rc_udf_seq;\
       CREATE FUNCTION rc_udf_cmp(x int4) RETURNS bool LANGUAGE sql \
       AS $$ SELECT (nextval('rc_udf_seq'), x) < (2, 0) $$;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut session, "SELECT rc_udf_cmp(5)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT nextval('rc_udf_seq')")
        .await?
        .as_deref(),
      Some("2")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn internal_row_function_is_not_user_callable() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    assert_eq!(
      exec_err(&mut session, "SELECT __row_lt(1, 2)").await?,
      "42883"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn partial_index_row_predicate_roundtrips_through_indexdef_and_conflict() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE rc_idx (a int4, b int4);\
       CREATE UNIQUE INDEX rc_idx_open ON rc_idx (a) WHERE (a, b) < (10, 20);",
    )
    .await?;
    let def = cell_str(
      &mut session,
      "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i \
       JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'rc_idx_open'",
    )
    .await?
    .ok_or("missing index definition")?;
    // The stored predicate deparses through the PostgreSQL expression writer,
    // which normalizes the row constructors to `ROW(...)`.
    assert!(def.contains("ROW(a, b) < ROW(10, 20)"), "{def}");
    assert!(!def.contains("__row"), "{def}");
    exec_all(&mut session, "INSERT INTO rc_idx VALUES (1, 5)").await?;
    assert_eq!(
      exec_err(&mut session, "INSERT INTO rc_idx VALUES (1, 6)").await?,
      "23505"
    );
    exec_all(
      &mut session,
      "INSERT INTO rc_idx VALUES (1, 6) \
       ON CONFLICT (a) WHERE (a, b) < (10, 20) DO NOTHING",
    )
    .await?;
    assert_eq!(
      cell_str(&mut session, "SELECT count(*) FROM rc_idx")
        .await?
        .as_deref(),
      Some("1")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn expression_index_row_key_deparses_without_internal_name() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE rc_expr (a int4, b int4);\
       CREATE UNIQUE INDEX rc_expr_open ON rc_expr (((a, b) < (10, 20)));",
    )
    .await?;
    let def = cell_str(
      &mut session,
      "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i \
       JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'rc_expr_open'",
    )
    .await?
    .ok_or("missing index definition")?;
    assert!(def.contains("ROW(a, b) < ROW(10, 20)"), "{def}");
    assert!(!def.contains("__row"), "{def}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn reserved_keyword_partial_index_deparses_to_valid_sql() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE rc_reserved (id int4, \"order\" int4);\
       CREATE INDEX rc_reserved_open ON rc_reserved (id) WHERE \"order\" > 0;",
    )
    .await?;
    let def = cell_str(
      &mut session,
      "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i \
       JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'rc_reserved_open'",
    )
    .await?
    .ok_or("missing index definition")?;
    assert!(def.contains("\"order\""), "{def}");
    assert!(!def.contains("WHERE order"), "{def}");
    Ok::<(), String>(())
  })?;
  Ok(())
}
