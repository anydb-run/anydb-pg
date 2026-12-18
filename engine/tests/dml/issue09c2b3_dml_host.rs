//! End-to-end regression coverage for `EmbedDmlHost` thin adaptation.
//!
//! The cases drive `UPDATE`, `DELETE`, `INSERT ... ON CONFLICT` and `MERGE`
//! through the shared executors, including correlated subqueries re-evaluated
//! against each freshly locked row.

use anydb_pg_engine::QueryOutcome;
use hio::MockRuntime;
use outcome::{instance, row_li, sql};

use crate::outcome;

type TestResult = Result<(), String>;

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

#[test]
fn update_from_and_delete_using_stream_multiple_relations() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE jt (id int PRIMARY KEY, v int); \
           CREATE TABLE ja (id int, x int); \
           CREATE TABLE jb (id int, y int); \
           INSERT INTO jt VALUES (1, 0), (2, 0); \
           INSERT INTO ja VALUES (1, 10), (2, 20); \
           INSERT INTO jb VALUES (1, 100), (2, 200)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "UPDATE jt SET v = ja.x + jb.y FROM ja, jb \
           WHERE jt.id = ja.id AND jt.id = jb.id",
        )
        .await,
    )?;
    let updated = sql(session.execute("SELECT id, v FROM jt ORDER BY id").await)?;
    assert_eq!(
      row_li(&updated),
      vec![
        vec![String::from("1"), String::from("110")],
        vec![String::from("2"), String::from("220")],
      ]
    );
    sql(
      session
        .execute("DELETE FROM jt USING ja WHERE jt.id = ja.id AND ja.x = 20")
        .await,
    )?;
    let left = sql(session.execute("SELECT id FROM jt ORDER BY id").await)?;
    assert_eq!(row_li(&left), vec![vec![String::from("1")]]);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn dml_target_scan_uses_point_range_and_secondary_index_paths() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE scan_t (id int PRIMARY KEY, k int, v int); \
           CREATE INDEX scan_t_k ON scan_t (k); \
           INSERT INTO scan_t VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0)",
        )
        .await,
    )?;
    // Secondary-index scan.
    sql(session.execute("UPDATE scan_t SET v = 5 WHERE k = 2").await)?;
    // Primary-key range scan.
    sql(
      session
        .execute("UPDATE scan_t SET v = 6 WHERE id > 2")
        .await,
    )?;
    // Primary-key point lookup.
    sql(session.execute("DELETE FROM scan_t WHERE id = 1").await)?;
    let out = sql(
      session
        .execute("SELECT id, v FROM scan_t ORDER BY id")
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("2"), String::from("5")],
        vec![String::from("3"), String::from("6")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn insert_select_streams_the_source_and_keeps_defaults() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE ins_src (id int, v int); \
           INSERT INTO ins_src VALUES (1, 10), (2, 20); \
           CREATE TABLE ins_dst (id serial PRIMARY KEY, v int)",
        )
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO ins_dst (v) SELECT v FROM ins_src ORDER BY id")
        .await,
    )?;
    let out = sql(
      session
        .execute("SELECT id, v FROM ins_dst ORDER BY id")
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("1"), String::from("10")],
        vec![String::from("2"), String::from("20")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn update_and_delete_re_evaluate_correlated_subqueries_per_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE corr_t (id int PRIMARY KEY, k int, v int); \
           CREATE TABLE corr_s (k int, x int)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO corr_t VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0); \
           INSERT INTO corr_s VALUES (1, 10), (2, 20), (3, 30)",
        )
        .await,
    )?;

    sql(
      session
        .execute(
          "UPDATE corr_t SET v = (SELECT x FROM corr_s WHERE corr_s.k = corr_t.k) \
           WHERE (SELECT x FROM corr_s WHERE corr_s.k = corr_t.k) >= 20",
        )
        .await,
    )?;
    let updated = sql(
      session
        .execute("SELECT id, v FROM corr_t ORDER BY id")
        .await,
    )?;
    assert_eq!(
      row_li(&updated),
      vec![
        vec![String::from("1"), String::from("0")],
        vec![String::from("2"), String::from("20")],
        vec![String::from("3"), String::from("30")],
      ]
    );

    sql(
      session
        .execute(
          "DELETE FROM corr_t \
           WHERE EXISTS (SELECT 1 FROM corr_s WHERE corr_s.k = corr_t.k AND corr_s.x = 20)",
        )
        .await,
    )?;
    let left = sql(session.execute("SELECT id FROM corr_t ORDER BY id").await)?;
    assert_eq!(
      row_li(&left),
      vec![vec![String::from("1")], vec![String::from("3")]]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_update_re_evaluates_a_correlated_subquery() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE occ (id int PRIMARY KEY, v int); \
           CREATE TABLE occ_s (k int, x int)",
        )
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO occ VALUES (1, 0); INSERT INTO occ_s VALUES (1, 7)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO occ VALUES (1, 5) \
           ON CONFLICT (id) DO UPDATE SET v = (SELECT x FROM occ_s WHERE occ_s.k = occ.id)",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT v FROM occ WHERE id = 1").await)?;
    assert_eq!(cell_text(&out, 0, 0), "7");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn merge_partition_target_with_correlated_condition_and_default() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE mt (id int PRIMARY KEY, v int, tag int DEFAULT 42) \
           PARTITION BY RANGE (id); \
           CREATE TABLE mt_a PARTITION OF mt FOR VALUES FROM (0) TO (10); \
           CREATE TABLE mt_b PARTITION OF mt FOR VALUES FROM (10) TO (20)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TABLE mt_s (id int, v int); \
           CREATE TABLE mt_flag (id int, allow boolean); \
           INSERT INTO mt_flag VALUES (1, true); \
           INSERT INTO mt_s VALUES (1, 10), (12, 20)",
        )
        .await,
    )?;

    sql(
      session
        .execute(
          "MERGE INTO mt USING mt_s AS s ON mt.id = s.id \
           WHEN MATCHED AND (SELECT allow FROM mt_flag WHERE mt_flag.id = mt.id) \
             THEN UPDATE SET v = s.v \
           WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
        )
        .await,
    )?;
    let out = sql(
      session
        .execute("SELECT id, v, tag FROM mt ORDER BY id")
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("1"), String::from("10"), String::from("42")],
        vec![String::from("12"), String::from("20"), String::from("42")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn returning_re_evaluates_a_correlated_subquery_on_the_new_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE ret_corr (id int PRIMARY KEY, k int, v int); \
           CREATE TABLE ret_corr_s (k int, x int)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO ret_corr VALUES (1, 1, 0); \
           INSERT INTO ret_corr_s VALUES (1, 10)",
        )
        .await,
    )?;
    let out = sql(
      session
        .execute(
          "UPDATE ret_corr SET v = 5 WHERE id = 1 \
           RETURNING id, (SELECT x FROM ret_corr_s WHERE ret_corr_s.k = ret_corr.k)",
        )
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![vec![String::from("1"), String::from("10")]]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn delete_and_merge_delete_fire_before_and_after_row_triggers() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE trg_t (id int PRIMARY KEY); \
           CREATE TABLE trg_audit (id int, phase text)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE FUNCTION trg_before() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN INSERT INTO trg_audit VALUES (OLD.id, 'before'); RETURN OLD; END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE FUNCTION trg_after() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN INSERT INTO trg_audit VALUES (OLD.id, 'after'); RETURN OLD; END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER trg_del_before BEFORE DELETE ON trg_t \
           FOR EACH ROW EXECUTE FUNCTION trg_before(); \
           CREATE TRIGGER trg_del_after AFTER DELETE ON trg_t \
           FOR EACH ROW EXECUTE FUNCTION trg_after()",
        )
        .await,
    )?;
    sql(session.execute("INSERT INTO trg_t VALUES (1), (2)").await)?;

    sql(session.execute("DELETE FROM trg_t WHERE id = 1").await)?;
    sql(
      session
        .execute(
          "MERGE INTO trg_t USING (VALUES (2)) AS s(id) ON trg_t.id = s.id \
           WHEN MATCHED THEN DELETE",
        )
        .await,
    )?;
    let audit = sql(
      session
        .execute("SELECT id, phase FROM trg_audit ORDER BY id, phase")
        .await,
    )?;
    assert_eq!(
      row_li(&audit),
      vec![
        vec![String::from("1"), String::from("after")],
        vec![String::from("1"), String::from("before")],
        vec![String::from("2"), String::from("after")],
        vec![String::from("2"), String::from("before")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_do_select_locks_the_existing_row_and_returns_it() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE psel (id int PRIMARY KEY, tag text, flag boolean)")
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE UNIQUE INDEX psel_tag_u ON psel (tag) WHERE flag; \
           INSERT INTO psel VALUES (1, 'a', true)",
        )
        .await,
    )?;
    let out = sql(
      session
        .execute(
          "INSERT INTO psel VALUES (2, 'a', true) \
           ON CONFLICT (tag) WHERE flag DO SELECT RETURNING id, tag",
        )
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![vec![String::from("1"), String::from("a")]]
    );
    let cnt = sql(session.execute("SELECT count(*) FROM psel").await)?;
    assert_eq!(cell_text(&cnt, 0, 0), "1");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_update_twice_reports_21000() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE twice (id int PRIMARY KEY, v int)")
        .await,
    )?;
    sql(session.execute("INSERT INTO twice VALUES (1, 0)").await)?;
    let err = session
      .execute(
        "INSERT INTO twice VALUES (1, 1), (1, 2) \
         ON CONFLICT (id) DO UPDATE SET v = excluded.v",
      )
      .await
      .expect_err("one statement may update a conflicting row only once");
    assert_eq!(err.sqlstate, "21000");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn returning_keeps_the_input_order_after_conflict_updates() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE ret_ord (id int PRIMARY KEY, v int)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO ret_ord VALUES (1, 0), (2, 0)")
        .await,
    )?;
    let out = sql(
      session
        .execute(
          "INSERT INTO ret_ord VALUES (2, 20), (1, 10), (3, 30) \
           ON CONFLICT (id) DO UPDATE SET v = excluded.v RETURNING id, v",
        )
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("2"), String::from("20")],
        vec![String::from("1"), String::from("10")],
        vec![String::from("3"), String::from("30")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn primary_key_less_update_does_not_collide_with_itself() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(session.execute("CREATE TABLE nopk (v int, tag text)").await)?;
    sql(
      session
        .execute(
          "CREATE UNIQUE INDEX nopk_tag_u ON nopk (tag); \
           INSERT INTO nopk VALUES (1, 'a'), (2, 'b')",
        )
        .await,
    )?;
    sql(
      session
        .execute("UPDATE nopk SET v = v + 10 WHERE tag = 'a'")
        .await,
    )?;
    let out = sql(
      session
        .execute("SELECT v, tag FROM nopk ORDER BY tag")
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("11"), String::from("a")],
        vec![String::from("2"), String::from("b")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn cross_partition_update_moves_the_row_between_children() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE xp (id int PRIMARY KEY, v int) PARTITION BY RANGE (id); \
           CREATE TABLE xp_a PARTITION OF xp FOR VALUES FROM (0) TO (10); \
           CREATE TABLE xp_b PARTITION OF xp FOR VALUES FROM (10) TO (20)",
        )
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO xp VALUES (1, 10), (12, 20)")
        .await,
    )?;
    sql(
      session
        .execute("UPDATE xp SET id = 15, v = 99 WHERE id = 1")
        .await,
    )?;
    let out = sql(session.execute("SELECT id, v FROM xp ORDER BY id").await)?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("12"), String::from("20")],
        vec![String::from("15"), String::from("99")],
      ]
    );
    let in_a = sql(session.execute("SELECT count(*) FROM xp_a").await)?;
    assert_eq!(cell_text(&in_a, 0, 0), "0");
    Ok::<(), String>(())
  })?;
  Ok(())
}
