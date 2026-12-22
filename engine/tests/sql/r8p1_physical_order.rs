//! Physical scan ordering must bind to the chosen access path, keeping sort
//! elimination and early limits consistent with the emitted row order.

use core::cmp::Ordering;

use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::exec_all as exec;
use row::row_li;

use crate::{pl_sql, review, row};

type TestResult = Result<(), String>;
type PermRow = (i64, Option<i64>);
type PermSet = [PermRow; 4];

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("r8p1", "r8p1_db").await
}

async fn explain(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, String> {
  let rows = row_li(session, sql).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next().flatten())
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

fn ids(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
  rows
    .into_iter()
    .filter_map(|row| row.into_iter().next().flatten())
    .collect()
}

async fn run(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, String> {
  Ok(ids(row_li(session, sql).await?))
}

#[test]
fn r8p1_filter_index_does_not_change_order_and_limit() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE r (id bigint PRIMARY KEY, k bigint NOT NULL)",
      "INSERT INTO r VALUES (1,20),(2,10)",
    ] {
      exec(&mut s, sql).await?;
    }
    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM r WHERE k>=0 ORDER BY id LIMIT 1",
    )
    .await?;
    assert!(
      !plan.contains("Sort"),
      "primary-key order should elide sort: {plan}"
    );
    assert_eq!(
      run(&mut s, "SELECT id FROM r WHERE k>=0 ORDER BY id LIMIT 1").await?,
      ["1"]
    );

    exec(&mut s, "CREATE INDEX r_k ON r(k)").await?;
    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM r WHERE k>=0 ORDER BY id LIMIT 1",
    )
    .await?;
    assert!(
      plan.contains("Sort"),
      "filter index reorders rows without sort: {plan}"
    );
    assert_eq!(
      run(&mut s, "SELECT id FROM r WHERE k>=0 ORDER BY id LIMIT 1").await?,
      ["1"]
    );
    assert_eq!(
      run(&mut s, "SELECT id FROM r WHERE k>=0 ORDER BY id").await?,
      ["1", "2"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM r WHERE id>=1 ORDER BY k LIMIT 1",
    )
    .await?;
    assert!(
      plan.contains("Sort") || plan.contains("Index Scan on r using r_k"),
      "primary-key scan is not ordered by k and did not pick index r_k: {plan}"
    );
    assert_eq!(
      run(&mut s, "SELECT id FROM r WHERE id>=1 ORDER BY k LIMIT 1").await?,
      ["2"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM r WHERE k>=0 ORDER BY k LIMIT 1",
    )
    .await?;
    assert!(!plan.contains("Sort"), "indexed order matches sort: {plan}");
    assert_eq!(
      run(&mut s, "SELECT id FROM r WHERE k>=0 ORDER BY k LIMIT 1").await?,
      ["2"]
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM r WHERE k>=0 ORDER BY k DESC LIMIT 1"
      )
      .await?,
      ["1"]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn r8p1_directions_nulls_duplicates_and_offset() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE t (id bigint PRIMARY KEY, k bigint)",
      "INSERT INTO t VALUES (1,10),(2,10),(3,20),(4,NULL),(5,NULL)",
      "CREATE INDEX t_k ON t(k)",
    ] {
      exec(&mut s, sql).await?;
    }
    // PostgreSQL default ASC is NULLS LAST, opposite to the forward index order.
    let plan = explain(&mut s, "EXPLAIN SELECT id FROM t ORDER BY k, id LIMIT 3").await?;
    assert!(
      plan.contains("Sort"),
      "null placement mismatch must sort: {plan}"
    );
    assert_eq!(
      run(&mut s, "SELECT id FROM t ORDER BY k, id LIMIT 3").await?,
      ["1", "2", "3"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM t ORDER BY k ASC NULLS FIRST, id LIMIT 3",
    )
    .await?;
    assert!(
      !plan.contains("Sort"),
      "forward index order matches: {plan}"
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM t ORDER BY k ASC NULLS FIRST, id LIMIT 3"
      )
      .await?,
      ["4", "5", "1"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM t ORDER BY k DESC NULLS LAST, id DESC LIMIT 3",
    )
    .await?;
    assert!(
      !plan.contains("Sort"),
      "reverse index order matches: {plan}"
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM t ORDER BY k DESC NULLS LAST, id DESC LIMIT 3"
      )
      .await?,
      ["3", "2", "1"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM t ORDER BY k ASC NULLS FIRST, id LIMIT 3 OFFSET 1",
    )
    .await?;
    assert!(!plan.contains("Sort"), "offset keeps ordered path: {plan}");
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM t ORDER BY k ASC NULLS FIRST, id LIMIT 3 OFFSET 1"
      )
      .await?,
      ["5", "1", "2"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM t ORDER BY k ASC NULLS LAST, id LIMIT 4",
    )
    .await?;
    assert!(
      plan.contains("Sort"),
      "null placement mismatch must sort: {plan}"
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM t ORDER BY k ASC NULLS LAST, id LIMIT 4"
      )
      .await?,
      ["1", "2", "3", "4"]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn r8p1_multirange_and_partition_order() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    for sql in [
      "CREATE TABLE m (id bigint PRIMARY KEY, k bigint NOT NULL)",
      "INSERT INTO m VALUES (1,30),(2,10),(3,20),(4,15)",
      "CREATE INDEX m_k ON m(k)",
    ] {
      exec(&mut s, sql).await?;
    }
    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM m WHERE id IN (4,1,3) ORDER BY id LIMIT 2",
    )
    .await?;
    assert!(
      !plan.contains("Sort"),
      "sorted point ranges keep order: {plan}"
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM m WHERE id IN (4,1,3) ORDER BY id LIMIT 2"
      )
      .await?,
      ["1", "3"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM m WHERE id IN (4,1,3) ORDER BY id DESC LIMIT 2",
    )
    .await?;
    assert!(
      !plan.contains("Sort"),
      "reversed point ranges keep order: {plan}"
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM m WHERE id IN (4,1,3) ORDER BY id DESC LIMIT 2"
      )
      .await?,
      ["4", "3"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM m WHERE k IN (30,10) ORDER BY k LIMIT 2",
    )
    .await?;
    assert!(
      !plan.contains("Sort"),
      "indexed multi-range keeps order: {plan}"
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM m WHERE k IN (30,10) ORDER BY k LIMIT 2"
      )
      .await?,
      ["2", "1"]
    );

    let plan = explain(
      &mut s,
      "EXPLAIN SELECT id FROM m WHERE k IN (30,10) ORDER BY k DESC LIMIT 2",
    )
    .await?;
    assert!(
      !plan.contains("Sort"),
      "reversed indexed range keeps order: {plan}"
    );
    assert_eq!(
      run(
        &mut s,
        "SELECT id FROM m WHERE k IN (30,10) ORDER BY k DESC LIMIT 2"
      )
      .await?,
      ["1", "2"]
    );

    for sql in [
      "CREATE TABLE pt (id bigint PRIMARY KEY, k bigint) PARTITION BY RANGE (id)",
      "CREATE TABLE pt_a PARTITION OF pt FOR VALUES FROM (0) TO (10)",
      "CREATE TABLE pt_b PARTITION OF pt FOR VALUES FROM (10) TO (20)",
      "INSERT INTO pt VALUES (12, 2), (1, 4), (15, 1), (3, 3)",
    ] {
      exec(&mut s, sql).await?;
    }
    let plan = explain(&mut s, "EXPLAIN SELECT id FROM pt ORDER BY id LIMIT 3").await?;
    assert!(plan.contains("Sort"), "partition union must sort: {plan}");
    assert_eq!(
      run(&mut s, "SELECT id FROM pt ORDER BY id LIMIT 3").await?,
      ["1", "3", "12"]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn r8p1_small_table_permutations_match_independent_sort() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    let permutations: [PermSet; 6] = [
      [(1, Some(20)), (2, Some(10)), (3, None), (4, Some(10))],
      [(1, Some(20)), (2, Some(10)), (4, Some(10)), (3, None)],
      [(2, Some(10)), (1, Some(20)), (3, None), (4, Some(10))],
      [(3, None), (4, Some(10)), (1, Some(20)), (2, Some(10))],
      [(4, Some(10)), (3, None), (2, Some(10)), (1, Some(20))],
      [(3, None), (2, Some(10)), (4, Some(10)), (1, Some(20))],
    ];
    let sort_expected = |key: fn(&PermRow) -> Option<i64>,
                         desc: bool,
                         nulls_first: bool,
                         id_desc: bool,
                         skip: usize,
                         take: usize|
     -> Vec<String> {
      let mut rows: Vec<PermRow> = permutations[0].to_vec();
      rows.sort_by(|a, b| {
        let ka = key(a);
        let kb = key(b);
        let ord = match (ka, kb) {
          (None, None) => Ordering::Equal,
          (None, Some(_)) => {
            if nulls_first {
              Ordering::Less
            } else {
              Ordering::Greater
            }
          }
          (Some(_), None) => {
            if nulls_first {
              Ordering::Greater
            } else {
              Ordering::Less
            }
          }
          (Some(a), Some(b)) => {
            if desc {
              b.cmp(&a)
            } else {
              a.cmp(&b)
            }
          }
        };
        let id_ord = if id_desc {
          b.0.cmp(&a.0)
        } else {
          a.0.cmp(&b.0)
        };
        ord.then(id_ord)
      });
      rows
        .into_iter()
        .skip(skip)
        .take(take)
        .map(|(id, _)| id.to_string())
        .collect()
    };
    let queries: Vec<(&str, Vec<String>)> = vec![
      (
        "SELECT id FROM small ORDER BY k ASC NULLS FIRST, id LIMIT 3",
        sort_expected(|r| r.1, false, true, false, 0, 3),
      ),
      (
        "SELECT id FROM small ORDER BY k DESC NULLS LAST, id DESC LIMIT 3",
        sort_expected(|r| r.1, true, false, true, 0, 3),
      ),
      (
        "SELECT id FROM small ORDER BY k ASC NULLS LAST, id LIMIT 3 OFFSET 1",
        sort_expected(|r| r.1, false, false, false, 1, 3),
      ),
      (
        "SELECT id FROM small ORDER BY k DESC NULLS FIRST, id DESC LIMIT 2 OFFSET 1",
        sort_expected(|r| r.1, true, true, true, 1, 2),
      ),
      (
        "SELECT id FROM small ORDER BY id DESC LIMIT 3",
        sort_expected(|r| Some(r.0), true, false, true, 0, 3),
      ),
    ];
    for (table_index, rows) in permutations.into_iter().enumerate() {
      let table = format!("small_{table_index}");
      exec(
        &mut s,
        &format!("CREATE TABLE {table} (id bigint PRIMARY KEY, k bigint)"),
      )
      .await?;
      exec(&mut s, &format!("CREATE INDEX {table}_k ON {table}(k)")).await?;
      let values = rows
        .iter()
        .map(|(id, k)| match k {
          Some(k) => format!("({id},{k})"),
          None => format!("({id},NULL)"),
        })
        .collect::<Vec<_>>()
        .join(",");
      exec(&mut s, &format!("INSERT INTO {table} VALUES {values}")).await?;
      for (sql, expected) in &queries {
        let sql = sql.replacen("small", &table, 1);
        exec(&mut s, &format!("EXPLAIN {sql}")).await?;
        assert_eq!(run(&mut s, &sql).await?, *expected, "query: {sql}");
      }
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}
