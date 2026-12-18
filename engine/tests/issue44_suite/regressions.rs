use super::*;

#[test]
fn review_regressions_dropped_col_trigger_upsert_move_transition_and_plpgsql_returning()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;

    // 1. DROP COLUMN + BEFORE INSERT PL/pgSQL trigger rewriting NEW.
    exec_ok(
      &mut session,
      "CREATE TABLE drop_trg (id int8 PRIMARY KEY, junk text, tag text)",
    )
    .await?;
    exec_ok(&mut session, "ALTER TABLE drop_trg DROP COLUMN junk").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION set_tag_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.tag = 'fixed'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_drop_before BEFORE INSERT ON drop_trg FOR EACH ROW EXECUTE FUNCTION set_tag_trg()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO drop_trg (id, tag) VALUES (1, 'orig')").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id, tag FROM drop_trg").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"fixed".to_vec())]]
    );

    // 2. ON CONFLICT DO UPDATE moving row across range partitions & firing triggers.
    exec_ok(
      &mut session,
      "CREATE TABLE mv_part (id int8 PRIMARY KEY, val text) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE mv_part_p1 PARTITION OF mv_part FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE mv_part_p2 PARTITION OF mv_part FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE mv_audit (id int8, val text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION mv_after_upd() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO mv_audit VALUES (NEW.id, NEW.val); RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_mv_after AFTER UPDATE ON mv_part FOR EACH ROW EXECUTE FUNCTION mv_after_upd()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO mv_part VALUES (10, 'old')").await?;
    exec_ok(
      &mut session,
      "INSERT INTO mv_part VALUES (10, 'new') ON CONFLICT (id) DO UPDATE SET id = 110, val = EXCLUDED.val",
    )
    .await?;
    assert!(run_rows(&mut session, "SELECT id FROM mv_part_p1").await?.is_empty());
    assert_eq!(
      run_rows(&mut session, "SELECT id, val FROM mv_part_p2").await?,
      vec![vec![Some(b"110".to_vec()), Some(b"new".to_vec())]]
    );
    assert_eq!(
      run_rows(&mut session, "SELECT id, val FROM mv_audit").await?,
      vec![vec![Some(b"110".to_vec()), Some(b"new".to_vec())]]
    );

    // 3. AFTER INSERT FOR EACH ROW referencing NEW TABLE sees the full statement batch.
    exec_ok(&mut session, "CREATE TABLE tr_items (id int8 PRIMARY KEY)").await?;
    exec_ok(
      &mut session,
      "CREATE TABLE tr_counts (id int8 PRIMARY KEY, cnt int8)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION tr_row_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE n int8; \
       BEGIN \
         SELECT count(*) INTO n FROM new_rows; \
         INSERT INTO tr_counts VALUES (NEW.id, n); \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_tr_row AFTER INSERT ON tr_items REFERENCING NEW TABLE AS new_rows FOR EACH ROW EXECUTE FUNCTION tr_row_fn()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO tr_items VALUES (1), (2), (3)").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id, cnt FROM tr_counts ORDER BY id").await?,
      vec![
        vec![Some(b"1".to_vec()), Some(b"3".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"3".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"3".to_vec())],
      ]
    );

    // 4. CREATE INDEX on populated partitioned table + DROP TABLE child detaches cleanly.
    exec_ok(
      &mut session,
      "CREATE TABLE idx_part (id int8, k int8) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE idx_part_p1 PARTITION OF idx_part FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE idx_part_p2 PARTITION OF idx_part FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO idx_part VALUES (1, 101), (11, 102)").await?;
    exec_ok(&mut session, "CREATE INDEX idx_part_k ON idx_part (k)").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id FROM idx_part WHERE k = 102").await?,
      vec![vec![Some(b"11".to_vec())]]
    );
    exec_ok(&mut session, "DROP TABLE idx_part_p2").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id FROM idx_part ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec())]]
    );

    // 5. PL/pgSQL INSERT/UPDATE/DELETE RETURNING + defaults + non-first UNIQUE column.
    exec_ok(
      &mut session,
      "CREATE TABLE pl_ret (id int8 PRIMARY KEY, tag text DEFAULT 'dflt', code int8 UNIQUE)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION pl_ret_demo() RETURNS int8 LANGUAGE plpgsql AS $$ \
       DECLARE r1 int8; r2 text; r3 int8; \
       BEGIN \
         INSERT INTO pl_ret (id, code) VALUES (1, 77) RETURNING id INTO r1; \
         UPDATE pl_ret SET tag = 'upd' WHERE id = r1 RETURNING tag INTO r2; \
         DELETE FROM pl_ret WHERE id = r1 RETURNING code INTO r3; \
         RETURN r1 + r3; \
       END $$",
    )
    .await?;
    assert_eq!(
      run_rows(&mut session, "SELECT pl_ret_demo()").await?,
      vec![vec![Some(b"78".to_vec())]]
    );

    // 6. Correlated subquery inside DISTINCT / ORDER BY / LIMIT.
    exec_ok(&mut session, "CREATE TABLE corr_a (id int8 PRIMARY KEY, grp int8)").await?;
    exec_ok(&mut session, "CREATE TABLE corr_b (id int8 PRIMARY KEY, grp int8, v int8)").await?;
    exec_ok(&mut session, "INSERT INTO corr_a VALUES (1, 10), (2, 10), (3, 20)").await?;
    exec_ok(&mut session, "INSERT INTO corr_b VALUES (1, 10, 5), (2, 20, 9)").await?;
    assert_eq!(
      run_rows(
        &mut session,
        "SELECT DISTINCT (SELECT max(b.v) FROM corr_b b WHERE b.grp = a.grp) AS mv \
         FROM corr_a a ORDER BY mv DESC LIMIT 2",
      )
      .await?,
      vec![vec![Some(b"9".to_vec())], vec![Some(b"5".to_vec())]]
    );

    // 7. ON CONFLICT arbiter checks custom opclass & COLLATE on plain columns against unique indexes.
    exec_ok(
      &mut session,
      "CREATE TABLE arb_tbl (id int8 PRIMARY KEY, tag text, code text UNIQUE)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE UNIQUE INDEX arb_tbl_code_default_idx ON arb_tbl (code)",
    )
    .await?;
    let err_opclass = exec_err(
      &mut session,
      "INSERT INTO arb_tbl VALUES (1, 'a', 'x') ON CONFLICT (code text_pattern_ops) DO NOTHING",
    )
    .await;
    assert_eq!(diag_code(err_opclass), "42P10");
    let err_collate = exec_err(
      &mut session,
      "INSERT INTO arb_tbl VALUES (1, 'a', 'x') ON CONFLICT (code COLLATE \"C\") DO NOTHING",
    )
    .await;
    assert_eq!(diag_code(err_collate), "42P10");
    exec_ok(
      &mut session,
      "CREATE UNIQUE INDEX arb_tbl_tag_c_ops ON arb_tbl (tag COLLATE \"C\" text_pattern_ops)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO arb_tbl VALUES (1, 'k', 'c1') ON CONFLICT (tag COLLATE \"C\" text_pattern_ops) DO NOTHING",
    )
    .await?;

    // 8. PL/pgSQL GROUP BY + HAVING inside a function.
    exec_ok(
      &mut session,
      "CREATE TABLE pl_grp (id int8 PRIMARY KEY, grp int8, v int8)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO pl_grp VALUES (1, 10, 2), (2, 10, 3), (3, 20, 9)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION pl_grp_sum() RETURNS int8 LANGUAGE plpgsql AS $$ \
       DECLARE total int8; picked int8; g int8; \
       BEGIN \
         SELECT sum(v) INTO total FROM pl_grp GROUP BY grp HAVING count(*) > 1; \
         SELECT grp, sum(v) INTO g, picked FROM pl_grp GROUP BY grp HAVING grp = 20; \
         RETURN total + g + picked; \
       END $$",
    )
    .await?;
    assert_eq!(
      run_rows(&mut session, "SELECT pl_grp_sum()").await?,
      vec![vec![Some(b"34".to_vec())]]
    );

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
