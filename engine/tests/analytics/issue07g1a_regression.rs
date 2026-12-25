//! Issue 07g1a: interval cascades, session-zone `date_part`, ordered-set
//! aggregates, empty grouping sets and implicit `LATERAL` regressions.

use super::{MockRuntime, TestResult, first_text, new_session, sql};

#[test]
fn interval_fraction_cascade_and_division() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    for (query, want) in [
      (
        "SELECT (interval '1 day' / 2 = interval '12 hours')::text",
        "true",
      ),
      (
        "SELECT (interval '1 month' * 0.5 = interval '15 days')::text",
        "true",
      ),
      (
        "SELECT (interval '1 month' / 3 = interval '10 days')::text",
        "true",
      ),
      (
        "SELECT (interval '1 month' * 0.25 = interval '7 days 12 hours')::text",
        "true",
      ),
      (
        "SELECT (interval '1 day' * 0.00001 = interval '00:00:00.864')::text",
        "true",
      ),
      (
        "SELECT (interval '1 day' * 0.000001 = interval '00:00:00.0864')::text",
        "true",
      ),
      (
        "SELECT (interval '1 day' / 1000000 = interval '00:00:00.0864')::text",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn date_part_and_extract_follow_the_session_zone() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    run!(&mut session, "SET timezone = 'Asia/Shanghai'")?;
    for (query, want) in [
      (
        "SELECT (date_part('hour', timestamptz '2024-01-01 20:30:00+00') = 4)::text",
        "true",
      ),
      (
        "SELECT (date_part('hour', timestamp '2024-01-01 20:30:00') = 20)::text",
        "true",
      ),
      (
        "SELECT (extract(hour FROM timestamptz '2024-01-01 20:30:00+00') = 4)::text",
        "true",
      ),
      (
        "SELECT (extract(julian FROM timestamp '2000-01-01 00:00:00') = 2451545)::text",
        "true",
      ),
      (
        "SELECT (extract(julian FROM timestamp '2000-01-01 12:00:00') = 2451545.5)::text",
        "true",
      ),
      (
        "SELECT (extract(milliseconds FROM timestamp '2024-01-01 00:00:30.5005') = 30500.5)::text",
        "true",
      ),
      (
        "SELECT (extract(epoch FROM timetz '12:00:00+05:30') = 23400)::text",
        "true",
      ),
      (
        "SELECT (date_trunc('centuries', timestamp '2000-06-01') = timestamp '1901-01-01')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('millennia', timestamp '2000-06-01') = timestamp '1001-01-01')::text",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    // A time-zone field on a timezone-less value is rejected.
    let err = sql(
      session
        .execute("SELECT extract(timezone FROM timestamp '2024-01-01')")
        .await,
    )
    .expect_err("timezone-less timestamp must reject extract(timezone)");
    assert!(
      err.contains("time zone extent not supported for type timestamp") && err.contains("(22023)"),
      "unexpected error: {err}"
    );
    for (query, want) in [
      // POSIX `UTC+8` means eight hours west of UTC.
      (
        "SELECT (timestamptz '2024-01-01 00:00:00+00' AT TIME ZONE 'UTC+8' \
         = timestamp '2023-12-31 16:00:00')::text",
        "true",
      ),
      // POSIX `GMT-5` means five hours east of UTC.
      (
        "SELECT (timestamptz '2024-01-01 00:00:00+00' AT TIME ZONE 'GMT-5' \
         = timestamp '2024-01-01 05:00:00')::text",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    // `SET TIME ZONE` reaches the calendar built-ins and the wire text.
    run!(&mut session, "SET TIME ZONE 'UTC+8'")?;
    for (query, want) in [
      (
        "SELECT (date_part('hour', timestamptz '2024-01-01 00:30:00+00') = 16)::text",
        "true",
      ),
      (
        "SELECT timestamptz '2024-01-01 00:00:00+00'",
        "2023-12-31 16:00:00-08",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    // A `date` promotes to `timestamptz` at midnight in the session zone.
    for (zone, instant) in [
      ("+08:00", "2024-01-01 00:00:00+08"),
      ("-08:00", "2024-01-01 00:00:00-08"),
    ] {
      run!(&mut session, &format!("SET timezone = '{zone}'"))?;
      let query =
        format!("SELECT (date_trunc('day', date '2024-01-01') = timestamptz '{instant}')::text");
      assert_eq!(
        first_text(&run!(&mut session, &query)?),
        "true",
        "{query} under {zone}"
      );
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn table_projection_uses_the_session_zone_without_a_sys_host() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    run!(&mut session, "CREATE TABLE tzv (ts timestamptz)",)?;
    run!(
      &mut session,
      "INSERT INTO tzv VALUES (timestamptz '2024-01-01 00:00:00+00')",
    )?;
    run!(&mut session, "SET timezone = '+05:30'")?;
    let query = "SELECT (extract(hour FROM ts) = 5)::text FROM tzv";
    assert_eq!(first_text(&run!(&mut session, query)?), "true", "{query}");
    assert_eq!(
      first_text(&run!(&mut session, "SELECT ts FROM tzv")?),
      "2024-01-01 05:30:00+05:30"
    );
    let query = "SELECT '{{\"2024-01-01 00:00:00+00\",\"2024-01-01 01:00:00+00\"},\
                  {\"2024-01-01 02:00:00+00\",\"2024-01-01 03:00:00+00\"}}'::timestamptz[]";
    assert_eq!(
      first_text(&run!(&mut session, query)?),
      "{{\"2024-01-01 05:30:00+05:30\",\"2024-01-01 06:30:00+05:30\"},\
       {\"2024-01-01 07:30:00+05:30\",\"2024-01-01 08:30:00+05:30\"}}",
      "{query}"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn cached_plan_is_invalidated_by_set_time_zone() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    let query = "SELECT (date_part('hour', timestamptz '2024-01-01 20:30:00+00') = 20)::text";
    run!(&mut session, "SET timezone = 'UTC'")?;
    assert_eq!(first_text(&run!(&mut session, query)?), "true");
    run!(&mut session, "SET timezone = 'Asia/Shanghai'")?;
    let query = "SELECT (date_part('hour', timestamptz '2024-01-01 20:30:00+00') = 4)::text";
    assert_eq!(first_text(&run!(&mut session, query)?), "true");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn ordered_set_aggregates_honor_direction_and_interval() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    run!(&mut session, "CREATE TABLE pc (x float8)")?;
    run!(&mut session, "INSERT INTO pc VALUES (1), (2), (3), (4)")?;
    for (query, want) in [
      (
        "SELECT (percentile_cont(0.5) WITHIN GROUP (ORDER BY x) = 2.5)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_cont(0.25) WITHIN GROUP (ORDER BY x DESC) = 3.25)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_disc(0.5) WITHIN GROUP (ORDER BY x) = 2)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_disc(0.5) WITHIN GROUP (ORDER BY x DESC) = 3)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_cont(NULL) WITHIN GROUP (ORDER BY x) IS NULL)::text FROM pc",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    run!(&mut session, "CREATE TABLE piv (v interval)")?;
    run!(
      &mut session,
      "INSERT INTO piv VALUES (interval '1 day'), (interval '3 days')",
    )?;
    let query = "SELECT (percentile_cont(0.5) WITHIN GROUP (ORDER BY v) = interval '2 days')::text \
                 FROM piv";
    assert_eq!(first_text(&run!(&mut session, query)?), "true", "{query}");
    // Interval interpolation keeps microsecond precision.
    run!(&mut session, "CREATE TABLE piv_us (v interval)")?;
    run!(
      &mut session,
      "INSERT INTO piv_us VALUES (interval '0'), (interval '00:00:00.000004')",
    )?;
    let query = "SELECT (percentile_cont(0.25) WITHIN GROUP (ORDER BY v) \
                 = interval '00:00:00.000001')::text FROM piv_us";
    assert_eq!(first_text(&run!(&mut session, query)?), "true", "{query}");
    // An out-of-range direct argument fails even with no input rows.
    let err = sql(
      session
        .execute("SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY x) FROM pc WHERE false")
        .await,
    )
    .expect_err("out-of-range percentile fraction must fail");
    assert!(
      err.contains("percentile value is not between 0 and 1") && err.contains("(22000)"),
      "unexpected error: {err}"
    );
    // The same check runs when `FILTER` removes every row of an existing group.
    let err = sql(
      session
        .execute(
          "SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY x) \
           FILTER (WHERE false) FROM pc",
        )
        .await,
    )
    .expect_err("filtered-empty percentile_cont with bad fraction must fail");
    assert!(
      err.contains("percentile value is not between 0 and 1") && err.contains("(22000)"),
      "unexpected error: {err}"
    );
    let query = "SELECT (percentile_cont(0.5) WITHIN GROUP (ORDER BY x) \
                 FILTER (WHERE false) IS NULL)::text FROM pc";
    assert_eq!(first_text(&run!(&mut session, query)?), "true", "{query}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn point_scan_and_dml_evaluate_calendar_predicates_in_the_session_zone() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    run!(
      &mut session,
      "CREATE TABLE pk_tz (id int4 PRIMARY KEY, ts timestamptz)"
    )?;
    run!(
      &mut session,
      "INSERT INTO pk_tz VALUES \
       (1, timestamptz '2023-12-31 16:00:00+00'), \
       (2, timestamptz '2023-12-31 16:00:00+00')",
    )?;
    run!(&mut session, "SET timezone = '+08:00'")?;
    // `date '2024-01-01'` starts at `2023-12-31 16:00 UTC` in `+08:00`.
    let point = "SELECT id FROM pk_tz WHERE id = 1 AND ts = date '2024-01-01'::timestamptz";
    assert_eq!(first_text(&run!(&mut session, point)?), "1", "{point}");
    let full = "SELECT count(*) FROM pk_tz WHERE ts = date '2024-01-01'::timestamptz";
    assert_eq!(first_text(&run!(&mut session, full)?), "2", "{full}");
    // The generic DML path evaluates the same calendar predicate.
    run!(
      &mut session,
      "UPDATE pk_tz SET ts = date '2024-01-02'::timestamptz \
       WHERE id IN (1, 2) AND ts = date '2024-01-01'::timestamptz",
    )?;
    let query = "SELECT count(*) FROM pk_tz WHERE ts = timestamptz '2024-01-01 16:00:00+00'";
    assert_eq!(first_text(&run!(&mut session, query)?), "2", "{query}");
    // The single-key fast update coerces its assignment in the session zone.
    run!(
      &mut session,
      "UPDATE pk_tz SET ts = date '2024-01-03'::timestamptz WHERE id = 1",
    )?;
    let query = "SELECT (ts = timestamptz '2024-01-02 16:00:00+00')::text FROM pk_tz WHERE id = 1";
    assert_eq!(first_text(&run!(&mut session, query)?), "true", "{query}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn point_lookup_uses_the_session_zone_for_a_timestamptz_primary_key() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    run!(
      &mut session,
      "CREATE TABLE ts_key (ts timestamptz PRIMARY KEY, v int4)"
    )?;
    run!(
      &mut session,
      "INSERT INTO ts_key VALUES (timestamptz '2023-12-31 16:00:00+00', 10)",
    )?;
    run!(&mut session, "SET timezone = '+08:00'")?;
    // `date '2024-01-01'` starts at `2023-12-31 16:00 UTC` in `+08:00`, so the
    // point lookup must fold the cast with the session zone.
    let point = "SELECT v FROM ts_key WHERE ts = date '2024-01-01'::timestamptz";
    assert_eq!(first_text(&run!(&mut session, point)?), "10", "{point}");
    let point = "UPDATE ts_key SET v = 20 WHERE ts = date '2024-01-01'::timestamptz";
    run!(&mut session, point)?;
    let query = "SELECT v FROM ts_key WHERE ts = timestamptz '2023-12-31 16:00:00+00'";
    assert_eq!(first_text(&run!(&mut session, query)?), "20", "{query}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn duplicate_empty_grouping_sets_are_preserved() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    run!(&mut session, "CREATE TABLE gs (dept int, region int)")?;
    run!(&mut session, "INSERT INTO gs VALUES (1, 10), (2, 20)")?;
    let query = "SELECT count(*) FROM (SELECT 1 FROM gs GROUP BY GROUPING SETS ((), ())) s";
    assert_eq!(first_text(&run!(&mut session, query)?), "2", "{query}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn lateral_table_functions_are_implicit() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    for (query, want) in [
      (
        "SELECT count(*) FROM (VALUES (1), (2)) v(x), LATERAL unnest(ARRAY[v.x, v.x + 1]) u",
        "4",
      ),
      (
        "SELECT count(*) FROM (VALUES (1), (2)) v(x), unnest(ARRAY[v.x, v.x + 1]) u",
        "4",
      ),
      (
        "SELECT count(*) FROM (VALUES (1), (2)) v(x), generate_series(1, v.x) g",
        "3",
      ),
      // A composite join mixes a lateral subquery with a table function; each
      // branch keeps its own scope level.
      (
        "SELECT count(*) FROM (VALUES (1), (2)) v(x), \
         (LATERAL (SELECT v.x AS y) s CROSS JOIN unnest(ARRAY[v.x]) u)",
        "2",
      ),
      (
        "SELECT sum(s.y)::text FROM (VALUES (1), (2)) v(x), \
         (LATERAL (SELECT v.x AS y) s CROSS JOIN unnest(ARRAY[v.x]) u)",
        "3",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}
