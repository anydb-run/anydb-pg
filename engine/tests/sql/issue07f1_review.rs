//! Regression coverage for the issue 07f1 review findings.

use anydb_pg_engine::QueryOutcome;
use hio::MockRuntime;
use session::{new_session, sql};

use crate::session;

type TestResult = Result<(), String>;

fn cell_text(cell: Option<&Vec<u8>>) -> String {
  cell.map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn first_text(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .map_or_else(String::new, |cell| cell_text(cell.as_ref()))
}

fn parse_u64(text: &str) -> u64 {
  text.parse::<u64>().unwrap_or(0)
}

#[test]
fn on_conflict_update_checks_a_second_partial_unique_index() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("CREATE TABLE pu_update (id int PRIMARY KEY, tag text, flag boolean)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX pu_update_tag_u ON pu_update (tag) WHERE flag")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO pu_update VALUES (1, 'a', true), (2, 'b', true)")
        .await,
    )?;

    // The arbiter conflict is on `id`, but the rewritten row moves onto the
    // partial unique index owned by row 2 and must be rejected.
    let err = session
      .execute(
        "INSERT INTO pu_update VALUES (1, 'b', true) \
         ON CONFLICT (id) DO UPDATE SET tag = excluded.tag",
      )
      .await
      .expect_err("the updated row collides with a partial unique index");
    assert_eq!(err.sqlstate, "23505");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_arbiter_checks_a_second_partial_unique_index() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("CREATE TABLE pu_arb (id int PRIMARY KEY, tag text, flag boolean)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX pu_arb_tag_u ON pu_arb (tag) WHERE flag")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO pu_arb VALUES (1, 'a', true)")
        .await,
    )?;

    // The arbiter never hits, but the fresh row duplicates `tag` in another
    // partial unique index, so the insert must still fail.
    let err = session
      .execute("INSERT INTO pu_arb VALUES (2, 'a', true) ON CONFLICT (id) DO NOTHING")
      .await
      .expect_err("the fresh row collides with a partial unique index");
    assert_eq!(err.sqlstate, "23505");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn persisted_xmin_matches_point_get_and_partition_scan() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("CREATE TABLE xmin_t (id int PRIMARY KEY, v int)")
        .await,
    )?;
    sql(session.execute("INSERT INTO xmin_t VALUES (1, 10)").await)?;

    let point = parse_u64(&first_text(&sql(
      session
        .execute("SELECT xmin FROM xmin_t WHERE id = 1")
        .await,
    )?));
    let scan = parse_u64(&first_text(&sql(
      session.execute("SELECT xmin FROM xmin_t").await,
    )?));
    assert!(point > 0, "expected a persisted xmin");
    assert_eq!(point, scan, "point get and scan must agree on xmin");

    sql(
      session
        .execute("CREATE TABLE xmin_p (id int, region int) PARTITION BY RANGE (region)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE xmin_p_a PARTITION OF xmin_p FOR VALUES FROM (0) TO (100)")
        .await,
    )?;
    sql(session.execute("INSERT INTO xmin_p VALUES (1, 10)").await)?;

    let parent = parse_u64(&first_text(&sql(
      session.execute("SELECT xmin FROM xmin_p").await,
    )?));
    let child = parse_u64(&first_text(&sql(
      session.execute("SELECT xmin FROM xmin_p_a").await,
    )?));
    assert!(parent > 0, "expected a persisted partition xmin");
    assert_eq!(
      parent, child,
      "the partition scan must read the persisted xmin"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn cast_type_mod_survives_expression_rewrites() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;

    // Post-aggregate rewrite: the cast argument becomes a group slot.
    sql(
      session
        .execute("CREATE TABLE rewrite_agg (k int, v int)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO rewrite_agg VALUES (5, 1)")
        .await,
    )?;
    assert_eq!(
      first_text(&sql(
        session
          .execute("SELECT (k::bit(8))::text FROM rewrite_agg GROUP BY k")
          .await,
      )?),
      "00000101"
    );

    // Projection-pruning rewrite: the cast argument column is remapped.
    sql(
      session
        .execute("CREATE TABLE rewrite_prune (a int, b int)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO rewrite_prune VALUES (1, 5)")
        .await,
    )?;
    assert_eq!(
      first_text(&sql(
        session
          .execute("SELECT (b::bit(8))::text FROM (SELECT a, b FROM rewrite_prune) s")
          .await,
      )?),
      "00000101"
    );

    // PL host evaluation: the cast is rebuilt while executing the body.
    sql(
      session
        .execute(
          "CREATE FUNCTION cast_probe() RETURNS text AS $$ \
           DECLARE result text; \
           BEGIN \
             SELECT (k::bit(8))::text INTO result FROM rewrite_agg; \
             RETURN result; \
           END $$ LANGUAGE plpgsql",
        )
        .await,
    )?;
    assert_eq!(
      first_text(&sql(session.execute("SELECT cast_probe()").await)?),
      "00000101"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn cross_partition_update_still_checks_partial_unique() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute(
          "CREATE TABLE xp_t (id int, region int, tag text, flag boolean) \
           PARTITION BY RANGE (region)",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE xp_a PARTITION OF xp_t FOR VALUES FROM (0) TO (100)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE xp_b PARTITION OF xp_t FOR VALUES FROM (100) TO (200)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX xp_tag_u ON xp_t (tag) WHERE flag")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO xp_t VALUES (1, 10, 'a', true), (2, 110, 'b', true)")
        .await,
    )?;

    // Moving the row to the other partition must still detect the partial
    // unique conflict against the destination row.
    let err = session
      .execute("UPDATE xp_t SET region = 110, tag = 'b' WHERE id = 1")
      .await
      .expect_err("the moved row collides with a partial unique index");
    assert_eq!(err.sqlstate, "23505");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn bit_cast_truncates_while_storage_assignment_rejects() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;

    assert_eq!(
      first_text(&sql(
        session.execute("SELECT ('10101'::bit(4))::text").await
      )?),
      "1010"
    );
    assert_eq!(
      first_text(&sql(session.execute("SELECT ('101'::bit(4))::text").await)?),
      "1010"
    );
    assert_eq!(
      first_text(&sql(
        session.execute("SELECT ('10101'::varbit(4))::text").await
      )?),
      "1010"
    );
    assert_eq!(
      first_text(&sql(
        session.execute("SELECT ('101'::varbit(4))::text").await
      )?),
      "101"
    );

    sql(
      session
        .execute("CREATE TABLE bit_store (b bit(4), v varbit(4))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO bit_store VALUES ('1010', '101')")
        .await,
    )?;

    // A default reaches storage as an assignment, not an explicit cast, so an
    // over-long value must be rejected at write time.
    sql(
      session
        .execute("CREATE TABLE bit_default (id int, b bit(4) DEFAULT '10101')")
        .await,
    )?;
    let bit_err = session
      .execute("INSERT INTO bit_default (id) VALUES (1)")
      .await
      .expect_err("bit(4) requires an exact length");
    assert_eq!(bit_err.sqlstate, "22026");
    sql(
      session
        .execute("CREATE TABLE varbit_default (id int, v varbit(4) DEFAULT '10101')")
        .await,
    )?;
    let varbit_err = session
      .execute("INSERT INTO varbit_default (id) VALUES (1)")
      .await
      .expect_err("varbit(4) cannot grow past its width");
    assert_eq!(varbit_err.sqlstate, "22001");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn invalid_bit_typmod_is_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;

    for ddl in [
      "CREATE TABLE bad_neg (b bit(-1))",
      "CREATE TABLE bad_vneg (b varbit(-1))",
      "CREATE TABLE bad_zero (b bit(0))",
      "CREATE TABLE bad_over (b bit(99999999999))",
      "SELECT 1::bit(-1)",
      "SELECT 1::varbit(99999999999)",
    ] {
      let err = session.execute(ddl).await.expect_err(ddl);
      assert_eq!(err.sqlstate, "22023", "{ddl}");
    }

    sql(session.execute("CREATE TABLE alter_bit (b bit(4))").await)?;
    let err = session
      .execute("ALTER TABLE alter_bit ALTER COLUMN b TYPE bit(-1)")
      .await
      .expect_err("a negative ALTER TYPE width must be rejected");
    assert_eq!(err.sqlstate, "22023");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn huge_lock_timeout_does_not_panic() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("SET lock_timeout = '18446744073709551615ms'")
        .await,
    )?;
    let out = sql(session.execute("SELECT pg_backend_pid()").await)?;
    assert_eq!(out.row_li.len(), 1);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn bit64_to_int8_uses_twos_complement() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    assert_eq!(
      first_text(&sql(session.execute("SELECT ((-1)::bit(64))::int8").await)?),
      "-1"
    );
    assert_eq!(
      first_text(&sql(session.execute("SELECT (1::bit(64))::int8").await)?),
      "1"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
