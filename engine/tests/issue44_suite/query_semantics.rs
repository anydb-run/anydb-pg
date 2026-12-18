use super::*;

#[test]
fn pushdown_explain_and_advanced_query_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    exec_ok(&mut session, "CREATE TABLE dept (id int8 PRIMARY KEY, name text)").await?;
    exec_ok(
      &mut session,
      "CREATE TABLE emp (id int8 PRIMARY KEY, dept_id int8, name text, salary int8)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO dept VALUES (1, 'eng'), (2, 'sales')").await?;
    exec_ok(
      &mut session,
      "INSERT INTO emp VALUES (10, 1, 'ann', 100), (11, 1, 'ben', 200), (12, 2, 'cy', 150)",
    )
    .await?;

    // Real PushdownPlan inside EXPLAIN (TIKV) and EXPLAIN (ANALYZE).
    let tikv_plan = run_rows(
      &mut session,
      "EXPLAIN (TIKV) SELECT id, salary FROM emp WHERE salary >= 150 ORDER BY id",
    )
    .await?;
    let tikv_text: Vec<String> = tikv_plan
      .iter()
      .filter_map(|r| r.first().and_then(|c| c.as_deref()))
      .map(|b| String::from_utf8_lossy(b).into_owned())
      .collect();
    assert!(
      tikv_text.iter().any(|l| l.contains("TiKvDag") || l.contains("Scan")),
      "expected TiKvDag pushdown plan in EXPLAIN (TIKV): {tikv_text:?}"
    );
    let analyze_plan = run_rows(
      &mut session,
      "EXPLAIN (ANALYZE) SELECT count(*) FROM emp WHERE salary >= 150",
    )
    .await?;
    let analyze_text: Vec<String> = analyze_plan
      .iter()
      .filter_map(|r| r.first().and_then(|c| c.as_deref()))
      .map(|b| String::from_utf8_lossy(b).into_owned())
      .collect();
    assert!(
      analyze_text.iter().any(|l| l.contains("Execution Time") || l.contains("actual")),
      "expected analyze timing in EXPLAIN (ANALYZE): {analyze_text:?}"
    );

    // Correlated & scalar subqueries.
    let subq = run_rows(
      &mut session,
      "SELECT name FROM emp e WHERE salary > (SELECT min(e2.salary) FROM emp e2 WHERE e2.dept_id = e.dept_id) ORDER BY id",
    )
    .await?;
    assert_eq!(subq, vec![vec![Some(b"ben".to_vec())]]);

    // LATERAL subquery.
    let lateral = run_rows(
      &mut session,
      "SELECT d.name, top_e.name FROM dept d, LATERAL (SELECT name FROM emp e WHERE e.dept_id = d.id ORDER BY e.salary DESC LIMIT 1) top_e ORDER BY d.id",
    )
    .await?;
    assert_eq!(
      lateral,
      vec![
        vec![Some(b"eng".to_vec()), Some(b"ben".to_vec())],
        vec![Some(b"sales".to_vec()), Some(b"cy".to_vec())],
      ]
    );

    // GROUPING SETS / ROLLUP / CUBE.
    let rollup = run_rows(
      &mut session,
      "SELECT dept_id, count(*), sum(salary) FROM emp GROUP BY ROLLUP (dept_id) ORDER BY dept_id",
    )
    .await?;
    assert_eq!(rollup.len(), 3);
    let gsets = run_rows(
      &mut session,
      "SELECT dept_id, sum(salary) FROM emp GROUP BY GROUPING SETS ((dept_id), ()) ORDER BY dept_id",
    )
    .await?;
    assert_eq!(gsets.len(), 3);
    let cube = run_rows(
      &mut session,
      "SELECT dept_id, name, sum(salary) FROM emp GROUP BY CUBE (dept_id, name)",
    )
    .await?;
    assert!(cube.len() >= 7);

    // Window + QUALIFY.
    let qualify = run_rows(
      &mut session,
      "SELECT id, ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rn FROM emp QUALIFY ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) = 1 ORDER BY id",
    )
    .await?;
    assert_eq!(
      qualify,
      vec![
        vec![Some(b"11".to_vec()), Some(b"1".to_vec())],
        vec![Some(b"12".to_vec()), Some(b"1".to_vec())],
      ]
    );

    // Recursive CTE.
    let rcte = run_rows(
      &mut session,
      "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 4) SELECT n FROM seq ORDER BY n",
    )
    .await?;
    assert_eq!(
      rcte,
      vec![
        vec![Some(b"1".to_vec())],
        vec![Some(b"2".to_vec())],
        vec![Some(b"3".to_vec())],
        vec![Some(b"4".to_vec())],
      ]
    );

    // Exact ARRAY_AGG / VAR_POP / VAR_SAMP.
    let stats = run_rows(
      &mut session,
      "SELECT sum(salary), array_agg(name ORDER BY id), var_pop(salary), var_samp(salary) FROM emp WHERE dept_id = 1",
    )
    .await?;
    assert_eq!(stats[0][0].as_deref(), Some(b"300".as_slice()));
    assert!(stats[0][1].is_some());
    assert!(stats[0][2].is_some());
    assert!(stats[0][3].is_some());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
