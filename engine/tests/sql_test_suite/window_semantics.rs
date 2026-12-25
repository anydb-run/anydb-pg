use super::*;

async fn setup(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
) -> Result<(), Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  run_sql(
    session,
    "CREATE TABLE win_sem (id int4, grp int4, x int4)",
    budget,
  )
  .await?;
  run_sql(
    session,
    "INSERT INTO win_sem VALUES \
       (1, 1, 10), (2, 1, 20), (3, 1, 20), (4, 1, NULL), (5, 2, 5), (6, 1, 30)",
    budget,
  )
  .await?;
  Ok(())
}

async fn query(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let out = run_sql(session, sql, TimeoutBudget::empty()).await?;
  let Some(ExecOutput::RowSet(batch)) = out.first() else {
    return Err(format!("expected RowSet for {sql}").into());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
          })
          .collect()
      })
      .collect(),
  )
}

fn expect_err_text(error: Box<dyn error::Error>) -> String {
  error.to_string()
}

fn cell(row: &[Option<String>], index: usize) -> Option<&str> {
  row.get(index).and_then(|value| value.as_deref())
}

#[test]
fn first_last_nth_value_follow_default_frames() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    setup(&mut session).await?;
    let out = query(
      &mut session,
      "SELECT id, first_value(x) OVER (PARTITION BY grp ORDER BY id), \
         last_value(x) OVER (PARTITION BY grp ORDER BY id), \
         nth_value(x, 2) OVER (PARTITION BY grp ORDER BY id) \
       FROM win_sem ORDER BY id",
    )
    .await?;
    let expected = [
      ("1", Some("10"), Some("10"), None),
      ("2", Some("10"), Some("20"), Some("20")),
      ("3", Some("10"), Some("20"), Some("20")),
      ("4", Some("10"), None, Some("20")),
      ("5", Some("5"), Some("5"), None),
      ("6", Some("10"), Some("30"), Some("20")),
    ];
    assert_eq!(out.len(), expected.len());
    for (row, (id, fv, lv, nv)) in out.iter().zip(expected) {
      assert_eq!(cell(row, 0), Some(id));
      assert_eq!(cell(row, 1), fv, "first_value for id {id}");
      assert_eq!(cell(row, 2), lv, "last_value for id {id}");
      assert_eq!(cell(row, 3), nv, "nth_value for id {id}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn value_functions_respect_peer_frames_descending_and_multi_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    setup(&mut session).await?;
    // Tied ordering values share one peer group, so the default RANGE frame
    // includes both peers of x = 20.
    let out = query(
      &mut session,
      "SELECT id, last_value(x) OVER (ORDER BY x), nth_value(x, 2) OVER (ORDER BY x) \
       FROM win_sem WHERE grp = 1 ORDER BY id",
    )
    .await?;
    let expected = [
      ("1", Some("10"), None),
      ("2", Some("20"), Some("20")),
      ("3", Some("20"), Some("20")),
      ("4", None, Some("20")),
      ("6", Some("30"), Some("20")),
    ];
    for (row, (id, lv, nv)) in out.iter().zip(expected) {
      assert_eq!(cell(row, 0), Some(id));
      assert_eq!(cell(row, 1), lv, "tied last_value for id {id}");
      assert_eq!(cell(row, 2), nv, "tied nth_value for id {id}");
    }

    let out = query(
      &mut session,
      "SELECT id, first_value(x) OVER (PARTITION BY grp ORDER BY x DESC NULLS LAST, id DESC), \
         last_value(x) OVER (PARTITION BY grp ORDER BY x DESC NULLS LAST, id DESC) \
       FROM win_sem WHERE grp = 1 ORDER BY id",
    )
    .await?;
    // Every `(x, id)` pair is unique, so each frame ends at the current row.
    let expected = [
      ("1", Some("30"), Some("10")),
      ("2", Some("30"), Some("20")),
      ("3", Some("30"), Some("20")),
      ("4", Some("30"), None),
      ("6", Some("30"), Some("30")),
    ];
    for (row, (id, fv, lv)) in out.iter().zip(expected) {
      assert_eq!(cell(row, 0), Some(id));
      assert_eq!(cell(row, 1), fv, "descending first_value for id {id}");
      assert_eq!(cell(row, 2), lv, "descending last_value for id {id}");
    }

    // An empty frame yields NULL for every value function.
    let out = query(
      &mut session,
      "SELECT id, first_value(x) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING), \
         last_value(x) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING), \
         nth_value(x, 1) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) \
       FROM win_sem WHERE grp = 2",
    )
    .await?;
    assert_eq!(out.len(), 1);
    assert_eq!(cell(&out[0], 1), None);
    assert_eq!(cell(&out[0], 2), None);
    assert_eq!(cell(&out[0], 3), None);

    // Frame exclusion applies to value arguments, and the argument can be an
    // arbitrary expression evaluated on the selected row.
    let out = query(
      &mut session,
      "SELECT id, \
         first_value(x + 1) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING \
           AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW), \
         last_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING \
           AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) \
       FROM win_sem WHERE grp = 1 ORDER BY id",
    )
    .await?;
    let expected = [
      ("1", Some("21"), Some("30")),
      ("2", Some("11"), Some("30")),
      ("3", Some("11"), Some("30")),
      ("4", Some("11"), Some("30")),
      ("6", Some("11"), None),
    ];
    for (row, (id, fv, lv)) in out.iter().zip(expected) {
      assert_eq!(cell(row, 0), Some(id));
      assert_eq!(cell(row, 1), fv, "excluded first_value for id {id}");
      assert_eq!(cell(row, 2), lv, "excluded last_value for id {id}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn nth_value_validates_offset_and_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    setup(&mut session).await?;
    let out = query(
      &mut session,
      "SELECT id, nth_value(x, NULL) OVER (ORDER BY id) FROM win_sem ORDER BY id",
    )
    .await?;
    assert!(out.iter().all(|row| cell(row, 1).is_none()));

    let budget = TimeoutBudget::empty();
    let err = run_sql(
      &mut session,
      "SELECT nth_value(x, 0) OVER (ORDER BY id) FROM win_sem",
      budget,
    )
    .await
    .expect_err("zero offset must fail");
    let text = expect_err_text(err);
    assert!(
      text.contains("argument of nth_value must be greater than zero"),
      "{text}"
    );
    assert!(text.contains("22016"), "{text}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_aggregate_filter_skips_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    setup(&mut session).await?;
    let out = query(
      &mut session,
      "SELECT id, sum(x) FILTER (WHERE x >= 20) OVER (PARTITION BY grp ORDER BY id), \
         count(*) FILTER (WHERE x IS NULL) OVER (PARTITION BY grp) \
       FROM win_sem ORDER BY id",
    )
    .await?;
    let expected = [
      ("1", None, Some("1")),
      ("2", Some("20"), Some("1")),
      ("3", Some("40"), Some("1")),
      ("4", Some("40"), Some("1")),
      ("5", None, Some("0")),
      ("6", Some("70"), Some("1")),
    ];
    for (row, (id, sum, null_cnt)) in out.iter().zip(expected) {
      assert_eq!(cell(row, 0), Some(id));
      assert_eq!(cell(row, 1), sum, "filtered sum for id {id}");
      assert_eq!(cell(row, 2), null_cnt, "filtered null count for id {id}");
    }

    // A rolling frame exercises the sliding aggregate path with FILTER.
    let out = query(
      &mut session,
      "SELECT id, sum(x) FILTER (WHERE x > 0) \
         OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
       FROM win_sem ORDER BY id",
    )
    .await?;
    let expected = [
      ("1", Some("10")),
      ("2", Some("30")),
      ("3", Some("40")),
      ("4", Some("20")),
      ("5", Some("5")),
      ("6", Some("35")),
    ];
    for (row, (id, sum)) in out.iter().zip(expected) {
      assert_eq!(cell(row, 0), Some(id));
      assert_eq!(cell(row, 1), sum, "rolling filtered sum for id {id}");
    }

    // The sliding min/max deque path also honors FILTER.
    let out = query(
      &mut session,
      "SELECT id, \
         min(x) FILTER (WHERE x >= 10) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
         max(x) FILTER (WHERE x >= 10) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
       FROM win_sem ORDER BY id",
    )
    .await?;
    let expected = [
      ("1", Some("10"), Some("10")),
      ("2", Some("10"), Some("20")),
      ("3", Some("20"), Some("20")),
      ("4", Some("20"), Some("20")),
      ("5", None, None),
      ("6", Some("30"), Some("30")),
    ];
    for (row, (id, min, max)) in out.iter().zip(expected) {
      assert_eq!(cell(row, 0), Some(id));
      assert_eq!(cell(row, 1), min, "filtered min for id {id}");
      assert_eq!(cell(row, 2), max, "filtered max for id {id}");
    }

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_distinct_order_by_and_non_aggregate_filter_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    setup(&mut session).await?;
    let budget = TimeoutBudget::empty();
    for (sql, message) in [
      (
        "SELECT sum(DISTINCT x) OVER () FROM win_sem",
        "DISTINCT is not implemented for window functions",
      ),
      (
        "SELECT array_agg(x ORDER BY x) OVER () FROM win_sem",
        "aggregate ORDER BY is not implemented for window functions",
      ),
      (
        "SELECT first_value(x) FILTER (WHERE x > 0) OVER () FROM win_sem",
        "FILTER is not implemented for non-aggregate window functions",
      ),
    ] {
      let err = run_sql(&mut session, sql, budget)
        .await
        .expect_err("unsupported window clause must be rejected");
      let text = expect_err_text(err);
      assert!(text.contains(message), "{sql}: {text}");
      assert!(text.contains("0A000"), "{sql}: {text}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
