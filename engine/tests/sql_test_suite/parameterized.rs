use super::*;

#[test]
fn extended_param_inference_and_dml_text_literal_coercion_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    run_sql(
      &mut session,
      "CREATE TABLE tpcc_ts (k VARCHAR(32) PRIMARY KEY, ts TIMESTAMP, note TEXT)",
      budget,
    )
    .await?;

    sql(
      session
        .parse("ins_stmt", "INSERT INTO tpcc_ts (k, ts) VALUES ($1, $2)", &[], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    let desc = sql(session.describe_stmt("ins_stmt").await)?;
    let (ins_oid_li, ins_col_li) = (desc.param_oid_li, desc.field_li);
    assert_eq!(
      ins_oid_li,
      vec![OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Timestamp)]
    );
    assert!(ins_col_li.is_empty());

    sql(
      session
        .parse("sel_stmt", "SELECT k, ts FROM tpcc_ts WHERE k = $1 LIMIT $2", &[], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    let desc = sql(session.describe_stmt("sel_stmt").await)?;
    let (sel_oid_li, sel_col_li) = (desc.param_oid_li, desc.field_li);
    assert_eq!(
      sel_oid_li,
      vec![OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Int8)]
    );
    assert_eq!(sel_col_li.len(), 2);

    run_sql(
      &mut session,
      "INSERT INTO tpcc_ts (k, ts, note) VALUES ('a', '2026-01-02 03:04:05', 'x'), ('b', NULL, '2026-01-03 04:05:06')",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "UPDATE tpcc_ts SET ts = '2026-01-04 05:06:07' WHERE k = 'b'",
      budget,
    )
    .await?;

    let check = run_sql(
      &mut session,
      "SELECT k, ts::text FROM tpcc_ts ORDER BY k",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(batch)) = check.first() else {
      return Err("expected RowSet".into());
    };
    assert_eq!(batch.row_li.len(), 2);

    // Typed non-literal text columns in `INSERT ... SELECT` must still respect assignment rules.
    let typed_select = run_sql(
      &mut session,
      "INSERT INTO tpcc_ts (k, ts) SELECT k, note FROM tpcc_ts WHERE k = 'a'",
      budget,
    )
    .await;
    assert!(typed_select.is_err());

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parameterized_pk_point_get_range_limit_and_batch_values_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();

    run_sql(
      &mut session,
      "CREATE TABLE kv_users (k VARCHAR(64) PRIMARY KEY, v VARCHAR(64))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO kv_users (k, v) VALUES \
       ('user0001', 'a'), ('user0002', 'b'), ('user0003', 'c'), ('user0004', 'd'), ('user0005', 'e')",
      budget,
    )
    .await?;

    sql(
      session
        .parse("pk_sel", "SELECT k, v FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_sel", stmt: "pk_sel", param_format_li: &[FormatCode::Text], param_val_li: &[Some(b"user0003".as_slice())], result_format_li: &[FormatCode::Text, FormatCode::Text] })
        .await,
    )?;
    let sel_out = sql(session.execute_portal("p_sel", 0, budget, &token).await)?;
    let ExecOutput::RowSet(batch) = sel_out else {
      return Err("expected RowSet from point select".into());
    };
    assert_eq!(batch.row_li.len(), 1);
    assert_eq!(batch.row_li[0][0], Some(b"user0003".as_slice()));
    assert_eq!(batch.row_li[0][1], Some(b"c".as_slice()));

    sql(
      session
        .parse("pk_sys_sel", "SELECT tableoid, xmin, k, v FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_sys_sel", stmt: "pk_sys_sel", param_format_li: &[FormatCode::Text], param_val_li: &[Some(b"user0003".as_slice())], result_format_li: &[FormatCode::Text, FormatCode::Text, FormatCode::Text, FormatCode::Text] })
        .await,
    )?;
    let sys_out = sql(session.execute_portal("p_sys_sel", 0, budget, &token).await)?;
    let ExecOutput::RowSet(sys_batch) = sys_out else {
      return Err("expected RowSet from system-col point select".into());
    };
    assert_eq!(sys_batch.row_li.len(), 1);
    let tableoid = sys_batch.row_li[0][0]
      .and_then(|raw| from_utf8(raw).ok())
      .and_then(|s| s.parse::<u32>().ok())
      .unwrap_or(0);
    let xmin = sys_batch.row_li[0][1]
      .and_then(|raw| from_utf8(raw).ok())
      .and_then(|s| s.parse::<u64>().ok())
      .unwrap_or(0);
    assert!(tableoid > 0, "expected positive tableoid");
    assert!(xmin > 0, "expected positive xmin");
    assert_eq!(sys_batch.row_li[0][2], Some(b"user0003".as_slice()));

    sql(
      session
        .parse("pk_upd", "UPDATE kv_users SET v = $1 WHERE k = $2", &[OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_upd", stmt: "pk_upd", param_format_li: &[FormatCode::Text, FormatCode::Text], param_val_li: &[Some(b"c2".as_slice()), Some(b"user0003".as_slice())], result_format_li: &[] })
        .await,
    )?;
    let upd_out = sql(session.execute_portal("p_upd", 0, budget, &token).await)?;
    let ExecOutput::Command { cmd_tag } = upd_out else {
      return Err("expected Command from update".into());
    };
    assert_eq!(cmd_tag, "UPDATE 1");

    sql(
      session
        .parse("pk_rng", "SELECT k, v FROM kv_users WHERE k >= $1 LIMIT $2", &[OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Int8)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_rng", stmt: "pk_rng", param_format_li: &[FormatCode::Text, FormatCode::Text], param_val_li: &[Some(b"user0003".as_slice()), Some(b"2".as_slice())], result_format_li: &[FormatCode::Text, FormatCode::Text] })
        .await,
    )?;
    let rng_out = sql(session.execute_portal("p_rng", 0, budget, &token).await)?;
    let ExecOutput::RowSet(rng_batch) = rng_out else {
      return Err("expected RowSet from range limit".into());
    };
    assert_eq!(rng_batch.row_li.len(), 2);
    assert_eq!(
      rng_batch.row_li[0][0],
      Some(b"user0003".as_slice())
    );
    assert_eq!(rng_batch.row_li[0][1], Some(b"c2".as_slice()));

    sql(
      session
        .parse("pk_del", "DELETE FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_del", stmt: "pk_del", param_format_li: &[FormatCode::Text], param_val_li: &[Some(b"user0004".as_slice())], result_format_li: &[] })
        .await,
    )?;
    let del_out = sql(session.execute_portal("p_del", 0, budget, &token).await)?;
    let ExecOutput::Command { cmd_tag } = del_out else {
      return Err("expected Command from delete".into());
    };
    assert_eq!(cmd_tag, "DELETE 1");

    // Composite PK point lookup, update and delete.
    run_sql(
      &mut session,
      "CREATE TABLE comp_pt (a int4, b varchar(16), v text, PRIMARY KEY (a, b))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO comp_pt VALUES (1, 'k1', 'one'), (1, 'k2', 'two')",
      budget,
    )
    .await?;
    let cp_sel = run_sql(
      &mut session,
      "SELECT v FROM comp_pt WHERE a = 1 AND b = 'k2'",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(cp_batch)) = cp_sel.first() else {
      return Err("expected RowSet from composite point select".into());
    };
    assert_eq!(cp_batch.row_li[0][0], Some(b"two".as_slice()));
    run_sql(
      &mut session,
      "UPDATE comp_pt SET v = 'two_new' WHERE a = 1 AND b = 'k2'",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "DELETE FROM comp_pt WHERE a = 1 AND b = 'k1'",
      budget,
    )
    .await?;
    let cp_after = run_sql(&mut session, "SELECT a, b, v FROM comp_pt", budget).await?;
    let Some(ExecOutput::RowSet(cp_after_batch)) = cp_after.first() else {
      return Err("expected RowSet after composite DML".into());
    };
    assert_eq!(cp_after_batch.row_li.len(), 1);
    assert_eq!(
      cp_after_batch.row_li[0][2],
      Some(b"two_new".as_slice())
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
