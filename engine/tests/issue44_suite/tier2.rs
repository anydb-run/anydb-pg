use super::*;

#[test]
fn tier2_plpgsql_savepoints_row_triggers_partitions_and_gin_fts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;

    // PL/pgSQL EXCEPTION savepoints + real SQL.
    exec_ok(&mut session, "CREATE TABLE pl_log (v int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION sp_demo() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO pl_log VALUES (10); \
         BEGIN \
           INSERT INTO pl_log VALUES (20); \
           RAISE EXCEPTION 'boom'; \
         EXCEPTION WHEN OTHERS THEN \
           INSERT INTO pl_log VALUES (30); \
         END; \
         RETURN 1; \
       END $$",
    )
    .await?;
    let _ = run_rows(&mut session, "SELECT sp_demo()").await?;
    let log_rows = run_rows(&mut session, "SELECT v FROM pl_log ORDER BY v").await?;
    assert_eq!(
      log_rows,
      vec![vec![Some(b"10".to_vec())], vec![Some(b"30".to_vec())]]
    );

    // Row trigger + generated column + WHEN + statement trigger transition tables.
    exec_ok(
      &mut session,
      "CREATE TABLE orders (id int8 PRIMARY KEY, qty int8, total int8 GENERATED ALWAYS AS (qty * 2) STORED, note text)",
    )
    .await?;
    exec_ok(&mut session, "CREATE TABLE order_audit (oid int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION ord_row_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.note = 'tagged'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION ord_stmt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO order_audit SELECT id FROM new_rows; RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_ord_before BEFORE INSERT OR UPDATE ON orders FOR EACH ROW WHEN (NEW.qty > 0) EXECUTE FUNCTION ord_row_trg()",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_ord_stmt AFTER INSERT ON orders REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION ord_stmt_trg()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO orders (id, qty, note) VALUES (1, 5, 'raw')").await?;
    let ord = run_rows(&mut session, "SELECT qty, total, note FROM orders WHERE id = 1").await?;
    assert_eq!(
      ord,
      vec![vec![
        Some(b"5".to_vec()),
        Some(b"10".to_vec()),
        Some(b"tagged".to_vec()),
      ]]
    );
    assert_eq!(
      run_rows(&mut session, "SELECT oid FROM order_audit").await?,
      vec![vec![Some(b"1".to_vec())]]
    );

    // RANGE partitioning + ATTACH PARTITION with reordered/dropped cols + cross-partition row-move + DELETE.
    exec_ok(
      &mut session,
      "CREATE TABLE events (id int8, name text) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE events_p2 (drp int8, name text, id int8)",
    )
    .await?;
    exec_ok(&mut session, "ALTER TABLE events_p2 DROP COLUMN drp").await?;
    exec_ok(
      &mut session,
      "ALTER TABLE events ATTACH PARTITION events_p2 FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO events VALUES (10, 'early'), (110, 'late')").await?;
    // Move row from events_p1 (id=10) into events_p2 (id=150).
    exec_ok(&mut session, "UPDATE events SET id = 150 WHERE id = 10").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id, name FROM events_p2 ORDER BY id").await?,
      vec![
        vec![Some(b"110".to_vec()), Some(b"late".to_vec())],
        vec![Some(b"150".to_vec()), Some(b"early".to_vec())],
      ]
    );
    assert!(run_rows(&mut session, "SELECT id FROM events_p1").await?.is_empty());
    exec_ok(&mut session, "DELETE FROM events WHERE id = 150").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT id FROM events ORDER BY id").await?,
      vec![vec![Some(b"110".to_vec())]]
    );

    // FTS + GIN autocommit backfill & DML sync.
    exec_ok(&mut session, "CREATE TABLE articles (id int8 PRIMARY KEY, body text)").await?;
    exec_ok(
      &mut session,
      "INSERT INTO articles VALUES (1, 'Distributed TiKV transactions'), (2, 'Cooking recipes')",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE INDEX idx_articles_gin ON articles USING gin (to_tsvector('english', body))",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO articles VALUES (3, 'TiKV coprocessor pushdown')",
    )
    .await?;
    let hits = run_rows(
      &mut session,
      "SELECT id FROM articles WHERE to_tsvector('english', body) @@ to_tsquery('tikv') ORDER BY id",
    )
    .await?;
    assert_eq!(
      hits,
      vec![vec![Some(b"1".to_vec())], vec![Some(b"3".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
