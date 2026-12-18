//! Issue 07g1: session-zone calendar SQL, ordered-set aggregates, grouping
//! sets, aggregate windows, lateral JSONB expansion and bit conversions.

use super::{MockRuntime, TestResult, first_text, new_session, sql};

#[test]
fn interval_arithmetic_and_grouping_sets() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    for (query, want) in [
      (
        "SELECT (interval '1 day' * 3 = interval '3 days')::text",
        "true",
      ),
      (
        "SELECT (2 * interval '1 hour' = interval '2 hours')::text",
        "true",
      ),
      (
        "SELECT (interval '2 days' / 2 = interval '1 day')::text",
        "true",
      ),
      (
        "SELECT (- interval '1 day' = interval '-1 day')::text",
        "true",
      ),
      ("SELECT (date '2024-01-10' - date '2024-01-01')::text", "9"),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }

    sql(
      session
        .execute("CREATE TABLE gs (dept int, region int, amount int)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO gs VALUES (1, 10, 5), (1, 20, 7), (2, 10, 3)")
        .await,
    )?;
    let out = run!(
      &mut session,
      "SELECT count(*) FROM (SELECT dept, region, sum(amount) FROM gs \
       GROUP BY GROUPING SETS ((dept, region), (dept), ())) s",
    )?;
    assert_eq!(first_text(&out), "6");
    let out = run!(
      &mut session,
      "SELECT count(*) FROM (SELECT dept, region, sum(amount) FROM gs \
       GROUP BY ROLLUP (dept, region)) s",
    )?;
    assert_eq!(first_text(&out), "6");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn calendar_fields_and_session_zone() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    for (query, want) in [
      (
        "SELECT (date_trunc('week', timestamp '2024-01-03 12:34:56') \
         = timestamp '2024-01-01 00:00:00')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('days', timestamp '2024-01-03 12:34:56') \
         = timestamp '2024-01-03 00:00:00')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('hours', timestamp '2024-01-03 12:34:56') \
         = timestamp '2024-01-03 12:00:00')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('decade', timestamp '2024-01-03') \
         = timestamp '2020-01-01 00:00:00')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('century', timestamp '2000-01-03') \
         = timestamp '1901-01-01 00:00:00')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('millennium', timestamp '2000-01-03') \
         = timestamp '1001-01-01 00:00:00')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('hour', interval '1 day 02:34:56') \
         = interval '1 day 02:00:00')::text",
        "true",
      ),
      (
        "SELECT (extract(dow FROM date '2024-01-07') = 0)::text",
        "true",
      ),
      (
        "SELECT (extract(isoyear FROM date '2021-01-01') = 2020)::text",
        "true",
      ),
      (
        "SELECT (extract(decade FROM timestamp '2024-01-01') = 202)::text",
        "true",
      ),
      (
        "SELECT (extract(century FROM timestamp '2024-01-01') = 21)::text",
        "true",
      ),
      (
        "SELECT (extract(millennium FROM timestamp '2024-01-01') = 3)::text",
        "true",
      ),
      (
        "SELECT (extract(epoch FROM timestamp '1970-01-01 00:00:01.5') = 1.5)::text",
        "true",
      ),
      (
        "SELECT (extract(julian FROM date '2000-01-01') = 2451545)::text",
        "true",
      ),
      (
        "SELECT (extract(timezone FROM timetz '12:00:00+05:30') = 19800)::text",
        "true",
      ),
      (
        "SELECT (extract(timezone_hour FROM timetz '12:00:00+05:30') = 5)::text",
        "true",
      ),
      (
        "SELECT (extract(timezone_minute FROM timetz '12:00:00+05:30') = 30)::text",
        "true",
      ),
      (
        "SELECT (extract(hour FROM time '13:45:30') = 13)::text",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }

    run!(&mut session, "SET timezone = 'Asia/Shanghai'")?;
    assert_eq!(
      first_text(&run!(
        &mut session,
        "SELECT timestamptz '2024-01-01 00:00:00+00'",
      )?),
      "2024-01-01 08:00:00+08"
    );
    assert_eq!(
      first_text(&run!(
        &mut session,
        "SELECT date_trunc('day', timestamptz '2024-01-01 20:30:00+00')",
      )?),
      "2024-01-02 00:00:00+08"
    );
    assert_eq!(
      first_text(&run!(
        &mut session,
        "SELECT (extract(timezone FROM timestamptz '2024-01-01 00:00:00+00') = 28800)::text",
      )?),
      "true"
    );
    assert_eq!(
      first_text(&run!(
        &mut session,
        "SELECT timestamptz '2024-01-01 00:00:00+00' AT TIME ZONE INTERVAL '+08:00'",
      )?),
      "2024-01-01 08:00:00"
    );
    assert_eq!(
      first_text(&run!(
        &mut session,
        "SELECT (date_trunc('day', timestamptz '2024-01-01 20:30:00+00', 'Asia/Shanghai') \
         = timestamptz '2024-01-02 00:00:00+08')::text",
      )?),
      "true"
    );
    run!(&mut session, "SET timezone = '+05:30'")?;
    assert_eq!(
      first_text(&run!(
        &mut session,
        "SELECT timestamptz '2024-01-01 00:00:00+00'",
      )?),
      "2024-01-01 05:30:00+05:30"
    );
    run!(&mut session, "SET timezone = 'UTC'")?;
    assert_eq!(
      first_text(&run!(
        &mut session,
        "SELECT timestamptz '2024-01-01 00:00:00+00'",
      )?),
      "2024-01-01 00:00:00+00"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn ordered_set_aggregates_and_windows() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("CREATE TABLE pct (g int, v int)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO pct VALUES (1, 1), (1, 2), (1, 3), (1, 4), (1, 5), \
           (2, 6), (2, 7), (2, 8), (2, 9), (2, 10)",
        )
        .await,
    )?;
    for (query, want) in [
      (
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM pct",
        "5.5",
      ),
      (
        "SELECT percentile_cont(0.75) WITHIN GROUP (ORDER BY v) FROM pct",
        "7.75",
      ),
      (
        "SELECT (abs(percentile_cont(0.95) WITHIN GROUP (ORDER BY v) - 9.55) < 0.000001)::text FROM pct",
        "true",
      ),
      (
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY v) FROM pct",
        "5",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    let out = run!(
      &mut session,
      "SELECT g, percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM pct \
       GROUP BY g ORDER BY g",
    )?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(first_text(&out), "1");
    assert_eq!(
      out.row_li[0]
        .get(1)
        .and_then(Option::as_ref)
        .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
      "3.0"
    );

    let out = run!(
      &mut session,
      "SELECT (sum(count(*)) OVER ())::bigint FROM pct GROUP BY g",
    )?;
    assert_eq!(out.row_li.len(), 2);
    for row in &out.row_li {
      assert_eq!(
        row.first()
          .and_then(Option::as_ref)
          .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
        "10"
      );
    }

    let out = run!(
      &mut session,
      "SELECT g FROM pct GROUP BY g HAVING bool_or(v > 8) ORDER BY g",
    )?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(first_text(&out), "2");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn lateral_jsonb_and_bit64_conversion() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(session.execute("CREATE TABLE lj (id int, j jsonb)").await)?;
    sql(
      session
        .execute("INSERT INTO lj VALUES (1, '[\"a\",\"b\"]'::jsonb), (2, '[]'::jsonb)")
        .await,
    )?;
    let out = run!(
      &mut session,
      "SELECT x FROM lj CROSS JOIN LATERAL jsonb_array_elements_text(lj.j) AS x ORDER BY x",
    )?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(first_text(&out), "a");
    assert_eq!(
      out.row_li[1]
        .first()
        .and_then(Option::as_ref)
        .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
      "b"
    );

    for (query, want) in [
      (
        "SELECT (('x' || 'ffffffffffffffff')::bit(64)::bigint)::text",
        "-1",
      ),
      (
        "SELECT (('x' || '0000000000000001')::bit(64)::bigint)::text",
        "1",
      ),
      (
        "SELECT (('x' || '7fffffffffffffff')::bit(64)::bigint)::text",
        "9223372036854775807",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    // Advisory xact locks keep working alongside the new bit cast.
    let out = run!(&mut session, "SELECT pg_advisory_xact_lock(42)")?;
    assert_eq!(out.row_li.len(), 1);
    Ok::<(), String>(())
  })?;
  Ok(())
}
