use hio::Runtime;

use super::*;

async fn rows(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let out = run_sql(session, sql, TimeoutBudget::empty()).await?;
  let Some(ExecOutput::RowSet(batch)) = out.first() else {
    return Err(format!("expected RowSet for {sql}").into());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
          })
          .collect()
      })
      .collect(),
  )
}

fn text_col(row_li: &[Vec<Option<String>>]) -> Vec<Option<String>> {
  row_li
    .iter()
    .map(|row| row.first().cloned().flatten())
    .collect()
}

fn sorted_text_col(row_li: &[Vec<Option<String>>]) -> Vec<Option<String>> {
  let mut out = text_col(row_li);
  out.sort();
  out
}

async fn session_with(
  cfg: AnyDbConfig,
) -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&cfg)?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session))
}

fn expect_err_text(error: Box<dyn error::Error>) -> String {
  error.to_string()
}

#[test]
fn fetch_with_ties_keeps_peers_and_validates_clauses() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    run_sql(&mut session, "CREATE TABLE ties_t (x int4)", budget).await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_t VALUES (1), (1), (1), (2)",
      budget,
    )
    .await?;

    let out = rows(
      &mut session,
      "SELECT x FROM ties_t ORDER BY x FETCH FIRST 2 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      out,
      vec![
        vec![Some("1".to_owned())],
        vec![Some("1".to_owned())],
        vec![Some("1".to_owned())],
      ]
    );

    let out = rows(
      &mut session,
      "SELECT x FROM ties_t ORDER BY x DESC FETCH FIRST 1 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(out, vec![vec![Some("2".to_owned())]]);

    let out = rows(
      &mut session,
      "SELECT x FROM ties_t ORDER BY x FETCH FIRST ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      out,
      vec![
        vec![Some("1".to_owned())],
        vec![Some("1".to_owned())],
        vec![Some("1".to_owned())],
      ]
    );

    let err = run_sql(
      &mut session,
      "SELECT x FROM ties_t FETCH FIRST 2 ROWS WITH TIES",
      budget,
    )
    .await
    .expect_err("WITH TIES requires ORDER BY");
    let text = expect_err_text(err);
    assert!(text.contains("WITH TIES cannot be specified without ORDER BY clause"));
    assert!(text.contains("42601"));

    let err = run_sql(
      &mut session,
      "SELECT x FROM ties_t LIMIT 1 FETCH FIRST 2 ROWS WITH TIES",
      budget,
    )
    .await
    .expect_err("LIMIT and FETCH conflict");
    assert!(expect_err_text(err).contains("multiple LIMIT clauses not allowed"));

    let err = run_sql(&mut session, "SELECT x FROM ties_t LIMIT 1 LIMIT 2", budget)
      .await
      .expect_err("duplicate LIMIT");
    assert!(expect_err_text(err).contains("multiple LIMIT clauses not allowed"));

    let err = run_sql(
      &mut session,
      "SELECT x FROM ties_t OFFSET 1 OFFSET 2",
      budget,
    )
    .await
    .expect_err("duplicate OFFSET");
    assert!(expect_err_text(err).contains("multiple OFFSET clauses not allowed"));

    let err = run_sql(
      &mut session,
      "SELECT x FROM ties_t FETCH FIRST 1 ROWS ONLY FETCH FIRST 2 ROWS ONLY",
      budget,
    )
    .await
    .expect_err("duplicate FETCH");
    assert!(expect_err_text(err).contains("multiple LIMIT clauses not allowed"));

    let err = run_sql(
      &mut session,
      "SELECT x FROM ties_t ORDER BY x FETCH FIRST NULL ROWS WITH TIES",
      budget,
    )
    .await
    .expect_err("NULL WITH TIES count");
    let text = expect_err_text(err);
    assert!(text.contains("row count cannot be null in FETCH FIRST ... WITH TIES clause"));
    assert!(text.contains("2201W"));

    let err = run_sql(
      &mut session,
      "SELECT x FROM ties_t ORDER BY x FETCH FIRST 1 ROWS WITH TIES FOR UPDATE",
      budget,
    )
    .await
    .expect_err("FOR UPDATE with ties");
    let text = expect_err_text(err);
    assert!(text.contains("FOR UPDATE and WITH TIES options cannot be used together"));
    assert!(text.contains("42601"));

    let err = run_sql(
      &mut session,
      "SELECT x FROM ties_t ORDER BY x FETCH FIRST 1 ROWS WITH TIES FOR SHARE SKIP LOCKED",
      budget,
    )
    .await
    .expect_err("FOR SHARE SKIP LOCKED with ties");
    assert!(
      expect_err_text(err).contains("SKIP LOCKED and WITH TIES options cannot be used together")
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fetch_with_ties_covers_offset_order_nulls_and_multi_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    run_sql(&mut session, "CREATE TABLE ties_many (x int4)", budget).await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_many VALUES (1), (1), (2), (2), (2), (3)",
      budget,
    )
    .await?;

    let out = rows(
      &mut session,
      "SELECT x FROM ties_many ORDER BY x OFFSET 2 ROWS FETCH FIRST 2 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      out,
      vec![
        vec![Some("2".to_owned())],
        vec![Some("2".to_owned())],
        vec![Some("2".to_owned())],
      ]
    );

    let out = rows(
      &mut session,
      "SELECT x FROM ties_many ORDER BY x DESC FETCH FIRST 2 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      out,
      vec![
        vec![Some("3".to_owned())],
        vec![Some("2".to_owned())],
        vec![Some("2".to_owned())],
        vec![Some("2".to_owned())],
      ]
    );

    run_sql(&mut session, "CREATE TABLE ties_null (x int4)", budget).await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_null VALUES (NULL), (NULL), (1), (2)",
      budget,
    )
    .await?;
    let out = rows(
      &mut session,
      "SELECT x FROM ties_null ORDER BY x ASC NULLS FIRST FETCH FIRST 1 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(out, vec![vec![None], vec![None],]);
    let out = rows(
      &mut session,
      "SELECT x FROM ties_null ORDER BY x FETCH FIRST 3 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      out,
      vec![
        vec![Some("1".to_owned())],
        vec![Some("2".to_owned())],
        vec![None],
        vec![None],
      ]
    );

    run_sql(
      &mut session,
      "CREATE TABLE ties_multi (a int4, b int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_multi VALUES (1, 1), (1, 2), (1, 2), (2, 1)",
      budget,
    )
    .await?;
    let out = rows(
      &mut session,
      "SELECT a, b FROM ties_multi ORDER BY a, b FETCH FIRST 2 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      out,
      vec![
        vec![Some("1".to_owned()), Some("1".to_owned())],
        vec![Some("1".to_owned()), Some("2".to_owned())],
        vec![Some("1".to_owned()), Some("2".to_owned())],
      ]
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fetch_with_ties_survives_projection_pruning_and_query_shapes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    run_sql(&mut session, "CREATE TABLE ties_hidden (x int4, k int4)", budget).await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_hidden VALUES (10, 1), (11, 1), (12, 2)",
      budget,
    )
    .await?;
    let out = rows(
      &mut session,
      "SELECT x FROM ties_hidden ORDER BY k FETCH FIRST 1 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(sorted_text_col(&out), vec![
      Some("10".to_owned()),
      Some("11".to_owned()),
    ]);

    run_sql(&mut session, "CREATE TABLE ties_distinct (x int4, y int4)", budget).await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_distinct VALUES (1, 1), (1, 1), (1, 2), (2, 1)",
      budget,
    )
    .await?;
    let out = rows(
      &mut session,
      "SELECT DISTINCT x, y FROM ties_distinct ORDER BY x FETCH FIRST 1 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(out.len(), 2);
    assert_eq!(out[0], vec![Some("1".to_owned()), Some("1".to_owned())]);
    assert_eq!(out[1], vec![Some("1".to_owned()), Some("2".to_owned())]);

    run_sql(&mut session, "CREATE TABLE ties_win (x int4)", budget).await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_win VALUES (1), (1), (1), (2)",
      budget,
    )
    .await?;
    let out = rows(
      &mut session,
      "SELECT x, row_number() OVER (ORDER BY x) FROM ties_win ORDER BY x FETCH FIRST 2 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(out.len(), 3);
    assert!(out.iter().all(|row| row[0].as_deref() == Some("1")));

    let out = rows(
      &mut session,
      "SELECT x FROM (SELECT x FROM ties_win ORDER BY x FETCH FIRST 2 ROWS WITH TIES) s",
    )
    .await?;
    assert_eq!(out.len(), 3);
    assert!(out.iter().all(|row| row[0].as_deref() == Some("1")));

    let explained = run_sql(
      &mut session,
      "EXPLAIN SELECT x FROM ties_win ORDER BY x FETCH FIRST 2 ROWS WITH TIES",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(batch)) = explained.first() else {
      return Err("expected RowSet for EXPLAIN".into());
    };
    let plan = batch
      .row_li
      .iter()
      .map(|row| {
        row
          .first()
          .and_then(|cell| cell.as_ref())
          .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
          .unwrap_or_default()
      })
      .collect::<Vec<_>>()
      .join("\n");
    assert!(plan.contains("Limit"), "EXPLAIN must expose the limit: {plan}");
    assert!(plan.contains("Sort"), "EXPLAIN must expose the sort: {plan}");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fetch_with_ties_works_on_point_index_and_parameterized_paths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    run_sql(
      &mut session,
      "CREATE TABLE ties_pt (id int4 PRIMARY KEY, x int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ties_pt VALUES (1, 1), (2, 1), (3, 2)",
      budget,
    )
    .await?;

    let out = rows(
      &mut session,
      "SELECT id FROM ties_pt ORDER BY x FETCH FIRST 1 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      sorted_text_col(&out),
      vec![Some("1".to_owned()), Some("2".to_owned()),]
    );

    run_sql(
      &mut session,
      "CREATE INDEX ties_pt_x_idx ON ties_pt (x)",
      budget,
    )
    .await?;
    let out = rows(
      &mut session,
      "SELECT id FROM ties_pt ORDER BY x FETCH FIRST 1 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(
      sorted_text_col(&out),
      vec![Some("1".to_owned()), Some("2".to_owned()),]
    );

    let out = rows(
      &mut session,
      "SELECT x FROM ties_pt WHERE id = 1 ORDER BY id FETCH FIRST 1 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(out, vec![vec![Some("1".to_owned())]]);

    sql(
      session
        .parse(
          "ties_param",
          "SELECT x FROM ties_pt ORDER BY x FETCH FIRST $1 ROWS WITH TIES",
          &[OidMap::oid(SqlType::Int8)],
          budget,
          &token,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_ties",
          stmt: "ties_param",
          param_format_li: &[FormatCode::Text],
          param_val_li: &[Some(b"1".as_slice())],
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let ExecOutput::RowSet(batch) = sql(session.execute_portal("p_ties", 0, budget, &token).await)?
    else {
      return Err("expected RowSet for parameterized ties".into());
    };
    assert_eq!(batch.row_li.len(), 2);
    assert!(
      batch
        .row_li
        .iter()
        .all(|row| row[0] == Some(b"1".as_slice()))
    );

    sql(
      session
        .bind(BindReq {
          portal: "p_ties_null",
          stmt: "ties_param",
          param_format_li: &[FormatCode::Text],
          param_val_li: &[None],
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let err = sql(
      session
        .execute_portal("p_ties_null", 0, budget, &token)
        .await,
    )
    .expect_err("NULL parameter with ties");
    let text = expect_err_text(err);
    assert!(text.contains("row count cannot be null in FETCH FIRST ... WITH TIES clause"));
    assert!(text.contains("2201W"));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fetch_with_ties_spills_under_tiny_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      work_mem: 1024,
      ..AnyDbConfig::default()
    };
    let (_engine, mut session) = session_with(cfg).await?;
    let budget = TimeoutBudget::empty();
    run_sql(
      &mut session,
      "CREATE TABLE ties_spill (x int4, payload text)",
      budget,
    )
    .await?;
    let payload = "p".repeat(128);
    for batch in 0..12 {
      let mut insert = String::from("INSERT INTO ties_spill VALUES ");
      for row in 0..100 {
        if row > 0 {
          insert.push(',');
        }
        insert.push_str(&format!("({}, '{payload}')", (batch * 100 + row) % 5));
      }
      run_sql(&mut session, &insert, budget).await?;
    }
    let out = rows(
      &mut session,
      "SELECT x, payload FROM ties_spill ORDER BY x FETCH FIRST 10 ROWS WITH TIES",
    )
    .await?;
    assert_eq!(out.len(), 240);
    assert!(out.iter().all(|row| row[0].as_deref() == Some("0")));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
