//! Issue 49 integration tests: composite PK range/reverse scans, equivalence propagation,
//! `PkLookupJoinExec`, secondary B-Tree index scans with overlay writes, and PK `GROUP BY`.

use std::error;

use anydb_pg_engine::QueryOutcome;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

#[test]
fn composite_pk_range_multi_prefix_and_reverse_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE new_order (no_w_id int4, no_d_id int4, no_o_id int4, note text, PRIMARY KEY (no_w_id, no_d_id, no_o_id))",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO new_order VALUES (1, 1, 10, 'a'), (1, 1, 20, 'b'), (1, 1, 30, 'c'), (1, 2, 15, 'd'), (2, 1, 5, 'e')",
        )
        .await,
    )?;

    let range = sql(
      session
        .execute(
          "SELECT no_o_id FROM new_order WHERE no_w_id = 1 AND no_d_id = 1 AND no_o_id >= 15 AND no_o_id <= 30 ORDER BY no_o_id ASC",
        )
        .await,
    )?;
    assert_eq!(range.row_li.len(), 2);
    assert_eq!(cell(&range, 0, 0), "20");
    assert_eq!(cell(&range, 1, 0), "30");

    let rev = sql(
      session
        .execute(
          "SELECT no_o_id, note FROM new_order WHERE no_w_id = 1 AND no_d_id = 1 ORDER BY no_o_id DESC LIMIT 1",
        )
        .await,
    )?;
    assert_eq!(rev.row_li.len(), 1);
    assert_eq!(cell(&rev, 0, 0), "30");
    assert_eq!(cell(&rev, 0, 1), "c");

    let multi = sql(
      session
        .execute(
          "SELECT no_d_id, no_o_id FROM new_order WHERE no_w_id = 1 AND (no_d_id = 1 OR no_d_id = 2) AND no_o_id > 10 ORDER BY no_d_id, no_o_id",
        )
        .await,
    )?;
    assert_eq!(multi.row_li.len(), 3);
    assert_eq!(cell(&multi, 0, 0), "1");
    assert_eq!(cell(&multi, 0, 1), "20");
    assert_eq!(cell(&multi, 2, 0), "2");
    assert_eq!(cell(&multi, 2, 1), "15");

    Ok(())
  })
}

#[test]
fn equivalence_class_propagation_and_pk_lookup_join() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE stock (s_w_id int4, s_i_id int4, s_qty int4, PRIMARY KEY (s_w_id, s_i_id))",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TABLE order_line (ol_o_id int4, ol_w_id int4, ol_i_id int4, ol_qty int4, PRIMARY KEY (ol_o_id))",
        )
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO stock VALUES (1, 100, 50), (1, 200, 75), (2, 100, 99)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO order_line VALUES (1, 1, 200, 3), (2, 1, 999, 1)")
        .await,
    )?;

    let joined = sql(
      session
        .execute(
          "SELECT ol_o_id, s_w_id, s_qty FROM order_line JOIN stock ON s_w_id = ol_w_id AND s_i_id = ol_i_id WHERE ol_w_id = 1 ORDER BY ol_o_id",
        )
        .await,
    )?;
    assert_eq!(joined.row_li.len(), 1);
    assert_eq!(cell(&joined, 0, 0), "1");
    assert_eq!(cell(&joined, 0, 1), "1");
    assert_eq!(cell(&joined, 0, 2), "75");

    let plan = sql(
      session
        .execute(
          "EXPLAIN SELECT ol_o_id, s_qty FROM order_line JOIN stock ON s_w_id = 1 AND s_i_id = ol_i_id WHERE ol_o_id = 1",
        )
        .await,
    )?;
    let plan_txt: Vec<String> = (0..plan.row_li.len()).map(|i| cell(&plan, i, 0)).collect();
    assert!(!plan_txt.is_empty());

    Ok(())
  })
}

#[test]
fn secondary_btree_index_range_reverse_and_rw_overlay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE orders (o_id int4 PRIMARY KEY, o_w_id int4 NOT NULL, o_d_id int4 NOT NULL, o_c_id int4 NOT NULL, o_carrier_id int4)",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX orders_wdc ON orders (o_w_id, o_d_id, o_c_id, o_id)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO orders VALUES (10, 1, 1, 5, 2), (20, 1, 1, 5, 3), (30, 1, 1, 6, 1)")
        .await,
    )?;

    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("INSERT INTO orders VALUES (25, 1, 1, 5, 9)")
        .await,
    )?;
    sql(
      session
        .execute("DELETE FROM orders WHERE o_id = 20")
        .await,
    )?;

    let latest = sql(
      session
        .execute(
          "SELECT o_id, o_carrier_id FROM orders WHERE o_w_id = 1 AND o_d_id = 1 AND o_c_id = 5 ORDER BY o_id DESC LIMIT 1",
        )
        .await,
    )?;
    assert_eq!(latest.row_li.len(), 1);
    assert_eq!(cell(&latest, 0, 0), "25");
    assert_eq!(cell(&latest, 0, 1), "9");
    sql(session.execute("COMMIT").await)?;

    sql(
      session
        .execute(
          "UPDATE orders SET o_carrier_id = 8 WHERE o_w_id = 1 AND o_d_id = 1 AND o_c_id = 5",
        )
        .await,
    )?;
    let updated = sql(
      session
        .execute(
          "SELECT o_id, o_carrier_id FROM orders WHERE o_w_id = 1 AND o_d_id = 1 AND o_c_id = 5 ORDER BY o_id",
        )
        .await,
    )?;
    assert_eq!(updated.row_li.len(), 2);
    assert_eq!(cell(&updated, 0, 1), "8");
    assert_eq!(cell(&updated, 1, 1), "8");

    sql(
      session
        .execute("DELETE FROM orders WHERE o_w_id = 1 AND o_d_id = 1 AND o_c_id = 6")
        .await,
    )?;
    let remain = sql(session.execute("SELECT count(*) FROM orders").await)?;
    assert_eq!(cell(&remain, 0, 0), "2");

    Ok(())
  })
}

#[test]
fn group_by_full_pk_functional_dependency() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE customer (c_w_id int4, c_d_id int4, c_id int4, c_last text, c_balance int4, PRIMARY KEY (c_w_id, c_d_id, c_id))",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO customer VALUES (1, 1, 7, 'SMITH', 100), (1, 1, 8, 'JONES', 200)",
        )
        .await,
    )?;

    let res = sql(
      session
        .execute(
          "SELECT c_id, c_last, c_balance FROM customer WHERE c_w_id = 1 AND c_d_id = 1 GROUP BY c_w_id, c_d_id, c_id ORDER BY c_id",
        )
        .await,
    )?;
    assert_eq!(res.row_li.len(), 2);
    assert_eq!(cell(&res, 0, 1), "SMITH");
    assert_eq!(cell(&res, 1, 2), "200");
    Ok(())
  })
}

#[test]
fn composite_pk_prefix_join_keeps_multirow_left_join_and_residual() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE prefix_orders (o_orderkey int8 PRIMARY KEY, o_date int4)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TABLE prefix_lineitem (l_orderkey int8, l_linenumber int4, l_quantity int8, PRIMARY KEY (l_orderkey, l_linenumber))",
        )
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO prefix_orders VALUES (1, 10), (2, 20), (3, 30)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO prefix_lineitem VALUES (1, 1, 10), (1, 2, 20), (1, 3, 30), (2, 1, 40), (2, 2, 50)",
        )
        .await,
    )?;

    let inner = sql(
      session
        .execute(
          "SELECT o.o_orderkey, l.l_linenumber, l.l_quantity FROM prefix_orders o JOIN prefix_lineitem l ON l.l_orderkey = o.o_orderkey WHERE l.l_quantity >= 20 AND o.o_orderkey = 1 ORDER BY l.l_linenumber",
        )
        .await,
    )?;
    assert_eq!(inner.row_li.len(), 2);
    assert_eq!(cell(&inner, 0, 0), "1");
    assert_eq!(cell(&inner, 0, 1), "2");
    assert_eq!(cell(&inner, 0, 2), "20");
    assert_eq!(cell(&inner, 1, 1), "3");

    let left = sql(
      session
        .execute(
          "SELECT o.o_orderkey, l.l_linenumber FROM (SELECT o_orderkey FROM prefix_orders ORDER BY o_orderkey LIMIT 3) o LEFT JOIN prefix_lineitem l ON l.l_orderkey = o.o_orderkey AND l.l_linenumber > 1 ORDER BY o.o_orderkey, l.l_linenumber",
        )
        .await,
    )?;
    assert_eq!(left.row_li.len(), 4);
    assert_eq!(cell(&left, 0, 0), "1");
    assert_eq!(cell(&left, 0, 1), "2");
    assert_eq!(cell(&left, 1, 0), "1");
    assert_eq!(cell(&left, 1, 1), "3");
    assert_eq!(cell(&left, 2, 0), "2");
    assert_eq!(cell(&left, 2, 1), "2");
    assert_eq!(cell(&left, 3, 0), "3");
    assert_eq!(cell(&left, 3, 1), "NULL");
    Ok(())
  })
}
