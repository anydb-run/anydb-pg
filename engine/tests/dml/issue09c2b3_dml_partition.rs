//! Partition, constraint and coercion boundaries of the embedded DML host.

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
fn partitioned_partial_unique_index_rejects_cross_partition_duplicate() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE ppu (id int, tag text, flag boolean) PARTITION BY RANGE (id); \
           CREATE TABLE ppu_a PARTITION OF ppu FOR VALUES FROM (0) TO (10); \
           CREATE TABLE ppu_b PARTITION OF ppu FOR VALUES FROM (10) TO (20)",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX ppu_tag_u ON ppu (tag) WHERE flag")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO ppu VALUES (1, 'a', true)")
        .await,
    )?;
    let err = session
      .execute("INSERT INTO ppu VALUES (2, 'a', true)")
      .await
      .expect_err("the leaf partition enforces its partial unique index");
    assert_eq!(err.sqlstate, "23505");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn partitioned_primary_key_null_reports_23502() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE pnull (id int PRIMARY KEY, v int) PARTITION BY RANGE (id); \
           CREATE TABLE pnull_a PARTITION OF pnull FOR VALUES FROM (0) TO (10)",
        )
        .await,
    )?;
    let err = session
      .execute("INSERT INTO pnull VALUES (NULL, 1)")
      .await
      .expect_err("a partition key column is NOT NULL");
    assert_eq!(err.sqlstate, "23502");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn serial_identity_and_text_coercion_cover_update_and_conflict() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE ser_t (id serial PRIMARY KEY, v int)")
        .await,
    )?;
    sql(session.execute("INSERT INTO ser_t (v) VALUES (1)").await)?;
    let generated = sql(session.execute("SELECT id FROM ser_t").await)?;
    assert_eq!(cell_text(&generated, 0, 0), "1");

    sql(
      session
        .execute("UPDATE ser_t SET v = '9' WHERE id = 1")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO ser_t (id, v) VALUES (1, 2) \
           ON CONFLICT (id) DO UPDATE SET v = '8'",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT id, v FROM ser_t ORDER BY id").await)?;
    assert_eq!(
      row_li(&out),
      vec![vec![String::from("1"), String::from("8")]]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn foreign_key_to_partitioned_parent_validates_every_leaf() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE fk_p (id int PRIMARY KEY) PARTITION BY RANGE (id); \
           CREATE TABLE fk_p_a PARTITION OF fk_p FOR VALUES FROM (0) TO (10); \
           CREATE TABLE fk_c (id int PRIMARY KEY, p_id int REFERENCES fk_p (id))",
        )
        .await,
    )?;
    sql(session.execute("INSERT INTO fk_p VALUES (1)").await)?;
    sql(session.execute("INSERT INTO fk_c VALUES (1, 1)").await)?;

    let missing = session
      .execute("INSERT INTO fk_c VALUES (2, 2)")
      .await
      .expect_err("the referenced leaf has no parent row");
    assert_eq!(missing.sqlstate, "23503");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn target_pagination_keeps_a_longer_handle_after_a_ff_byte() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE page_pk (k text PRIMARY KEY, v int)")
        .await,
    )?;
    // The 1024th key is exactly eight bytes, so its comparable handle carries
    // the `0xFF` group marker; `zzzzzzzzZ` extends that key's text prefix and
    // must still be reached by the next page.
    let mut insert = String::from("INSERT INTO page_pk VALUES ");
    for i in 0..1_023 {
      insert.push_str(&format!("('a{i:07}', 0), "));
    }
    insert.push_str("('zzzzzzzz', 0), ('zzzzzzzzZ', 0)");
    sql(session.execute(&insert).await)?;
    // The `MERGE` target is materialized page by page, so a cursor that drops
    // the longer sibling leaves its row untouched.
    sql(
      session
        .execute(
          "MERGE INTO page_pk t USING (SELECT k FROM page_pk) s \
           ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = 1",
        )
        .await,
    )?;
    let out = sql(
      session
        .execute("SELECT count(*) FROM page_pk WHERE v = 1")
        .await,
    )?;
    assert_eq!(cell_text(&out, 0, 0), "1025");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn target_pagination_handles_ff_int_handles_across_pages() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE page_int (id bigint PRIMARY KEY, v int)")
        .await,
    )?;
    // The 1024th key (1023) ends its handle in `0xFF`, and the final row is
    // `i64::MAX`, whose handle is eight `0xFF` bytes.
    let mut insert = String::from("INSERT INTO page_int VALUES ");
    for i in 0..1_024 {
      insert.push_str(&format!("({i}, 0), "));
    }
    insert.push_str("(9223372036854775807, 0)");
    sql(session.execute(&insert).await)?;
    sql(
      session
        .execute(
          "MERGE INTO page_int t USING (SELECT id FROM page_int) s \
           ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 1",
        )
        .await,
    )?;
    let out = sql(
      session
        .execute("SELECT count(*) FROM page_int WHERE v = 1")
        .await,
    )?;
    assert_eq!(cell_text(&out, 0, 0), "1025");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn attach_partition_remaps_column_order_and_dropped_columns() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE ap_parent (id int, a int, b int) PARTITION BY RANGE (id); \
           CREATE TABLE ap_child (b int, id int, a int, gone int); \
           ALTER TABLE ap_child DROP COLUMN gone; \
           INSERT INTO ap_child (id, a, b) VALUES (1, 10, 100), (11, 20, 200); \
           ALTER TABLE ap_parent ATTACH PARTITION ap_child FOR VALUES FROM (0) TO 20",
        )
        .await,
    )?;
    // The update crosses into the attached leaf whose physical column order and
    // dropped column differ from the parent descriptor.
    sql(session.execute("UPDATE ap_parent SET b = a + 1").await)?;
    let out = sql(
      session
        .execute("SELECT id, a, b FROM ap_parent ORDER BY id")
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("1"), String::from("10"), String::from("11")],
        vec![String::from("11"), String::from("20"), String::from("21")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn mixed_correlated_and_uncorrelated_subqueries_share_one_slot_space() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE mix_t (id int PRIMARY KEY, k int, v int); \
           CREATE TABLE mix_s (k int, x int)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO mix_t VALUES (1, 1, 0), (2, 2, 0); \
           INSERT INTO mix_s VALUES (1, 10), (2, 20)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "UPDATE mix_t \
           SET v = (SELECT max(x) FROM mix_s) \
           WHERE (SELECT x FROM mix_s WHERE mix_s.k = mix_t.k) = 20",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT id, v FROM mix_t ORDER BY id").await)?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("1"), String::from("0")],
        vec![String::from("2"), String::from("20")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
