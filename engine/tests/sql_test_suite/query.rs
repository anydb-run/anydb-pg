use super::*;

#[test]
fn date_cast_extract_group_by_and_comma_join_work_end_to_end() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();

    run_sql(
      &mut session,
      "CREATE TABLE events (id int4 PRIMARY KEY, region int4, url text, d date, ts timestamp, val int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO events VALUES
         (1, 10, 'https://a', '2013-07-15', '2013-07-15 12:34:56', 5),
         (2, 20, 'https://b', '2013-07-02', '2013-07-02 01:02:03', 7),
         (3, 10, 'https://a', '2013-06-20', '2013-06-20 08:34:00', 9)",
      budget,
    )
    .await?;

    // BUG-1 & BUG-4: Date round-trip + cast + untyped text literal comparison,
    // while keeping strict text column vs date column rejection.
    let date_res = run_sql(
      &mut session,
      "SELECT id, d::text, ts::text FROM events WHERE d >= '2013-07-01' AND ts < '2013-07-15 12:35:00' ORDER BY id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(date_batch)) = date_res.first() else {
      return Err("expected RowSet for date/ts filter".into());
    };
    assert_eq!(date_batch.row_li.len(), 2);
    assert_eq!(date_batch.row_li[0][1], Some(b"2013-07-15".as_slice()));
    assert_eq!(
      date_batch.row_li[0][2],
      Some(b"2013-07-15T12:34:56Z".as_slice())
    );
    assert_eq!(date_batch.row_li[1][1], Some(b"2013-07-02".as_slice()));
    let mismatch_err = run_sql(
      &mut session,
      "SELECT id FROM events WHERE url = d",
      budget,
    )
    .await;
    assert!(mismatch_err.is_err());

    // BUG-3: EXTRACT(field FROM source) on timestamp and date.
    let ext_res = run_sql(
      &mut session,
      "SELECT EXTRACT(minute FROM ts), EXTRACT(year FROM d) FROM events WHERE id = 1",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(ext_batch)) = ext_res.first() else {
      return Err("expected RowSet for extract".into());
    };
    assert_eq!(ext_batch.row_li[0][0], Some(b"34".as_slice()));
    assert_eq!(ext_batch.row_li[0][1], Some(b"2013".as_slice()));

    // BUG-2: GROUP BY on non-leading columns, reversed order, expression key,
    // arithmetic over group key, and HAVING on non-0 group slot.
    let grp_res = run_sql(
      &mut session,
      "SELECT url, region - 1, SUM(val), COUNT(*) FROM events GROUP BY region, url HAVING region >= 10 ORDER BY region",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(grp_batch)) = grp_res.first() else {
      return Err("expected RowSet for non-leading GROUP BY".into());
    };
    assert_eq!(grp_batch.row_li.len(), 2);
    assert_eq!(grp_batch.row_li[0][0], Some(b"https://a".as_slice()));
    assert_eq!(grp_batch.row_li[0][1], Some(b"9".as_slice()));
    assert_eq!(grp_batch.row_li[0][2], Some(b"14".as_slice()));
    assert_eq!(grp_batch.row_li[0][3], Some(b"2".as_slice()));
    assert_eq!(grp_batch.row_li[1][0], Some(b"https://b".as_slice()));

    let ext_grp = run_sql(
      &mut session,
      "SELECT EXTRACT(minute FROM ts) AS m, COUNT(*) FROM events GROUP BY m ORDER BY m",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(ext_grp_batch)) = ext_grp.first() else {
      return Err("expected RowSet for expression GROUP BY".into());
    };
    assert_eq!(ext_grp_batch.row_li.len(), 2);
    assert_eq!(ext_grp_batch.row_li[0][0], Some(b"2".as_slice()));
    assert_eq!(ext_grp_batch.row_li[1][0], Some(b"34".as_slice()));
    assert_eq!(ext_grp_batch.row_li[1][1], Some(b"2".as_slice()));

    // OPT-4: Sparse scan decoding preserves exact aggregate output when 0/1 columns referenced.
    let cnt_res = run_sql(&mut session, "SELECT COUNT(*) FROM events", budget).await?;
    let Some(ExecOutput::RowSet(cnt_batch)) = cnt_res.first() else {
      return Err("expected RowSet for count(*)".into());
    };
    assert_eq!(cnt_batch.row_li[0][0], Some(b"3".as_slice()));

    // BUG-5: 2-way and 3-way comma-join with pushed-down WHERE filters and equi-join keys.
    run_sql(
      &mut session,
      "CREATE TABLE regions (rid int4 PRIMARY KEY, name text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO regions VALUES (10, 'east'), (20, 'west')",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE tags (tid int4 PRIMARY KEY, label text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO tags VALUES (1, 't1'), (2, 't2')",
      budget,
    )
    .await?;
    let join_res = run_sql(
      &mut session,
      "SELECT events.id, regions.name, tags.label FROM events, regions, tags WHERE events.region = regions.rid AND events.id = tags.tid AND regions.name = 'west'",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(join_batch)) = join_res.first() else {
      return Err("expected RowSet for 3-way comma-join".into());
    };
    assert_eq!(join_batch.row_li.len(), 1);
    assert_eq!(join_batch.row_li[0][0], Some(b"2".as_slice()));
    assert_eq!(join_batch.row_li[0][1], Some(b"west".as_slice()));
    assert_eq!(join_batch.row_li[0][2], Some(b"t2".as_slice()));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tuple_in_multi_point_get_and_decorrelation_work_end_to_end() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();

    run_sql(
      &mut session,
      "CREATE TABLE stock_kv (s_w_id int4, s_i_id int4, s_qty int4, PRIMARY KEY (s_w_id, s_i_id))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO stock_kv VALUES (1, 10, 50), (1, 20, 60), (2, 10, 70), (2, 30, 80)",
      budget,
    )
    .await?;

    // Tuple IN (routes to multi-key composite PK PointGet) + tuple NOT IN + NULL 3VL semantics.
    let in_res = run_sql(
      &mut session,
      "SELECT s_w_id, s_i_id, s_qty FROM stock_kv WHERE (s_w_id, s_i_id) IN ((1, 10), (2, 30)) ORDER BY s_w_id, s_i_id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(in_batch)) = in_res.first() else {
      return Err("expected RowSet for tuple IN".into());
    };
    assert_eq!(in_batch.row_li.len(), 2);
    assert_eq!(in_batch.row_li[0][2], Some(b"50".as_slice()));
    assert_eq!(in_batch.row_li[1][2], Some(b"80".as_slice()));

    let or_res = run_sql(
      &mut session,
      "SELECT s_i_id, s_qty FROM stock_kv WHERE s_w_id = 1 AND (s_i_id = 10 OR s_i_id = 20) ORDER BY s_i_id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(or_batch)) = or_res.first() else {
      return Err("expected RowSet for composite OR PointGet".into());
    };
    assert_eq!(or_batch.row_li.len(), 2);
    assert_eq!(or_batch.row_li[1][1], Some(b"60".as_slice()));

    let null_in = run_sql(
      &mut session,
      "SELECT (1, NULL) IN ((1, 2), (3, 4)), (1, NULL) IN ((2, 3), (4, 5)), (1, 2) NOT IN ((1, NULL)), (5, 6) NOT IN ((1, NULL))",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(null_batch)) = null_in.first() else {
      return Err("expected RowSet for 3VL tuple IN".into());
    };
    assert_eq!(null_batch.row_li[0][0], None);
    assert_eq!(null_batch.row_li[0][1], Some(b"f".as_slice()));
    assert_eq!(null_batch.row_li[0][2], None);
    assert_eq!(null_batch.row_li[0][3], Some(b"t".as_slice()));

    // Tuple = and <> including 3VL NULLs.
    let cmp_res = run_sql(
      &mut session,
      "SELECT (1, 2) = (1, 2), (1, NULL) = (2, 3), (1, NULL) = (1, 3), (1, NULL) <> (2, 3), (1, NULL) <> (1, 3)",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(cmp_batch)) = cmp_res.first() else {
      return Err("expected RowSet for tuple = / <>".into());
    };
    assert_eq!(cmp_batch.row_li[0][0], Some(b"t".as_slice()));
    assert_eq!(cmp_batch.row_li[0][1], Some(b"f".as_slice()));
    assert_eq!(cmp_batch.row_li[0][2], None);
    assert_eq!(cmp_batch.row_li[0][3], Some(b"t".as_slice()));
    assert_eq!(cmp_batch.row_li[0][4], None);

    // Correlated scalar SUM / COUNT / AVG / MAX + empty group + inner comma-join (TPC-C 3.3.2.10/12).
    run_sql(
      &mut session,
      "CREATE TABLE cust (c_w_id int4, c_d_id int4, c_id int4, PRIMARY KEY (c_w_id, c_d_id, c_id))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO cust VALUES (1, 1, 100), (1, 1, 200), (1, 2, 300)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE ord (o_w_id int4, o_d_id int4, o_id int4, o_c_id int4, PRIMARY KEY (o_w_id, o_d_id, o_id))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ord VALUES (1, 1, 10, 100), (1, 1, 11, 100)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE ord_line (ol_w_id int4, ol_d_id int4, ol_o_id int4, ol_num int4, ol_amount int4, ol_delivered bool, PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_num))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ord_line VALUES (1, 1, 10, 1, 25, true), (1, 1, 10, 2, 15, true), (1, 1, 11, 1, 99, false)",
      budget,
    )
    .await?;

    let corr_agg = run_sql(
      &mut session,
      "SELECT c.c_id, \
       (SELECT SUM(ol_amount) FROM ord, ord_line WHERE ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id AND ol_delivered = true AND o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id), \
       (SELECT COUNT(*) FROM ord WHERE o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id), \
       (SELECT MAX(o_id) FROM ord WHERE o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id), \
       (SELECT AVG(ol_amount) FROM ord, ord_line WHERE ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id AND ol_delivered = true AND o_w_id = 1 AND o_d_id = c.c_d_id AND o_c_id = c.c_id) \
       FROM cust c WHERE c.c_w_id = 1 ORDER BY c.c_id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(corr_batch)) = corr_agg.first() else {
      return Err("expected RowSet for correlated scalar aggregates".into());
    };
    assert_eq!(corr_batch.row_li.len(), 3);
    assert_eq!(corr_batch.row_li[0][1], Some(b"40".as_slice()));
    assert_eq!(corr_batch.row_li[0][2], Some(b"2".as_slice()));
    assert_eq!(corr_batch.row_li[0][3], Some(b"11".as_slice()));
    assert_eq!(
      corr_batch.row_li[0][4],
      Some(b"20.0000000000000000".as_slice())
    );
    assert_eq!(corr_batch.row_li[1][1], None);
    assert_eq!(corr_batch.row_li[1][2], Some(b"0".as_slice()));
    assert_eq!(corr_batch.row_li[1][3], None);
    assert_eq!(corr_batch.row_li[1][4], None);

    // Correlated EXISTS / NOT EXISTS including NULL correlation keys.
    run_sql(
      &mut session,
      "CREATE TABLE ex_outer (id int4 PRIMARY KEY, k int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ex_outer VALUES (1, 10), (2, 20), (3, NULL)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE ex_inner (id int4 PRIMARY KEY, k int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ex_inner VALUES (1, 10), (2, NULL)",
      budget,
    )
    .await?;
    let ex_res = run_sql(
      &mut session,
      "SELECT id FROM ex_outer o WHERE EXISTS (SELECT 1 FROM ex_inner i WHERE i.k = o.k) ORDER BY id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(ex_batch)) = ex_res.first() else {
      return Err("expected RowSet for correlated EXISTS".into());
    };
    assert_eq!(ex_batch.row_li.len(), 1);
    assert_eq!(ex_batch.row_li[0][0], Some(b"1".as_slice()));

    let not_ex_res = run_sql(
      &mut session,
      "SELECT id FROM ex_outer o WHERE NOT EXISTS (SELECT 1 FROM ex_inner i WHERE i.k = o.k) ORDER BY id",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(not_ex_batch)) = not_ex_res.first() else {
      return Err("expected RowSet for correlated NOT EXISTS".into());
    };
    assert_eq!(not_ex_batch.row_li.len(), 2);
    assert_eq!(not_ex_batch.row_li[0][0], Some(b"2".as_slice()));
    assert_eq!(not_ex_batch.row_li[1][0], Some(b"3".as_slice()));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gin_pushdown_handles_negative_sparse_text_pk_and_stored_tsvector() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();

    // Negative + sparse integer PK with GIN pushdown.
    run_sql(
      &mut session,
      "CREATE TABLE gin_int (id int4 PRIMARY KEY, body text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX idx_gin_int ON gin_int USING GIN (body)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO gin_int VALUES (-100, 'quick brown fox'), (100000, 'lazy dog jumps')",
      budget,
    )
    .await?;
    let neg_res = run_sql(
      &mut session,
      "SELECT id FROM gin_int WHERE to_tsvector('english', body) @@ to_tsquery('english', 'fox')",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(neg_batch)) = neg_res.first() else {
      return Err("expected RowSet for negative/sparse PK GIN search".into());
    };
    assert_eq!(neg_batch.row_li.len(), 1);
    assert_eq!(neg_batch.row_li[0][0], Some(b"-100".as_slice()));

    // Text PK with stored tsvector column GIN pushdown.
    run_sql(
      &mut session,
      "CREATE TABLE gin_txt (slug varchar PRIMARY KEY, doc_vec tsvector)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX idx_gin_txt ON gin_txt USING GIN (doc_vec)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO gin_txt VALUES ('post-a', to_tsvector('english', 'distributed tikv storage')), ('post-b', to_tsvector('english', 'standalone engine'))",
      budget,
    )
    .await?;
    let txt_res = run_sql(
      &mut session,
      "SELECT slug FROM gin_txt WHERE doc_vec @@ to_tsquery('english', 'tikv & storage')",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(txt_batch)) = txt_res.first() else {
      return Err("expected RowSet for stored tsvector GIN search".into());
    };
    assert_eq!(txt_batch.row_li.len(), 1);
    assert_eq!(txt_batch.row_li[0][0], Some(b"post-a".as_slice()));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn strict_key_bounds_reject_invalid_literals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();

    run_sql(
      &mut session,
      "CREATE TABLE bound_i4 (id int4 PRIMARY KEY, v text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO bound_i4 VALUES (1, 'a'), (2, 'b')",
      budget,
    )
    .await?;

    // A numeric literal beyond INT4 compares as a wider integer and matches no
    // stored row; it must not become an ill-typed key bound.
    let overflow = run_sql(
      &mut session,
      "SELECT count(*) FROM bound_i4 WHERE id = 9999999999999",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(overflow_batch)) = overflow.first() else {
      return Err("expected RowSet for the wider INT4 comparison".into());
    };
    assert_eq!(overflow_batch.row_li[0][0], Some(b"0".as_slice()));

    // One invalid IN member must surface the cast error instead of being
    // silently dropped from the key range.
    let in_err = run_sql(
      &mut session,
      "SELECT count(*) FROM bound_i4 WHERE id IN (1, 'not_a_number')",
      budget,
    )
    .await
    .expect_err("an invalid IN member must be rejected");
    assert!(
      in_err.to_string().contains("22P02"),
      "unexpected error: {in_err}"
    );

    // The leading component of a composite primary key is valid, so only the
    // strict encoding of the trailing component can catch the bad literal.
    run_sql(
      &mut session,
      "CREATE TABLE bound_comp (a int4, b int4, v text, PRIMARY KEY (a, b))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO bound_comp VALUES (1, 2, 'x'), (1, 3, 'y')",
      budget,
    )
    .await?;
    let comp_err = run_sql(
      &mut session,
      "SELECT count(*) FROM bound_comp WHERE a = 1 AND b = 'not_a_number'",
      budget,
    )
    .await
    .expect_err("an invalid composite key component must be rejected");
    assert!(
      comp_err.to_string().contains("22P02"),
      "unexpected error: {comp_err}"
    );

    // A secondary index key column follows the same strict conversion.
    run_sql(
      &mut session,
      "CREATE TABLE bound_idx (id int4 PRIMARY KEY, code int4)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX bound_idx_code ON bound_idx (code)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO bound_idx VALUES (1, 10), (2, 20)",
      budget,
    )
    .await?;
    let idx_err = run_sql(
      &mut session,
      "SELECT count(*) FROM bound_idx WHERE code = 'not_a_number'",
      budget,
    )
    .await
    .expect_err("an invalid secondary-index literal must be rejected");
    assert!(
      idx_err.to_string().contains("22P02"),
      "unexpected error: {idx_err}"
    );

    // `id > i64::MAX` overflows the exclusive bound: no bound is emitted, so
    // the scan stays correct instead of narrowing to an empty invented range.
    run_sql(
      &mut session,
      "CREATE TABLE bound_i8 (id int8 PRIMARY KEY, v text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO bound_i8 VALUES (1, 'a'), (2, 'b')",
      budget,
    )
    .await?;
    let gt = run_sql(
      &mut session,
      "SELECT count(*) FROM bound_i8 WHERE id > 9223372036854775807",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(gt_batch)) = gt.first() else {
      return Err("expected RowSet for the overflowed lower bound".into());
    };
    assert_eq!(gt_batch.row_li[0][0], Some(b"0".as_slice()));
    let le = run_sql(
      &mut session,
      "SELECT count(*) FROM bound_i8 WHERE id <= 9223372036854775807",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(le_batch)) = le.first() else {
      return Err("expected RowSet for the overflowed upper bound".into());
    };
    assert_eq!(le_batch.row_li[0][0], Some(b"2".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unencodable_primary_key_constant_keeps_filter_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    run_sql(
      &mut session,
      "CREATE TABLE pk_probe (id int8 PRIMARY KEY, v text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO pk_probe VALUES (1, 'a'), (2, 'b')",
      budget,
    )
    .await?;

    // A valid numeric constant beyond the stored range must yield 0 rows
    // instead of a fabricated handle bound.
    let out = run_sql(
      &mut session,
      "SELECT count(*) FROM pk_probe WHERE id = 9223372036854775808",
      budget,
    )
    .await?;
    match out.first() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"0".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }

    // One unencodable IN value must abandon the range pushdown without hiding
    // the encodable member.
    let out = run_sql(
      &mut session,
      "SELECT count(*) FROM pk_probe WHERE id IN (1, 9223372036854775808)",
      budget,
    )
    .await?;
    match out.first() {
      Some(ExecOutput::RowSet(batch)) => assert_eq!(batch.row_li[0][0], Some(b"1".as_slice())),
      other => panic!("expected a row set, got {other:?}"),
    }

    // An invalid text form is a real cast error, never an empty result.
    let err = run_sql(
      &mut session,
      "SELECT count(*) FROM pk_probe WHERE id = 'not_a_number'",
      budget,
    )
    .await
    .expect_err("an invalid integer literal must be rejected");
    assert!(err.to_string().contains("22P02"), "unexpected error: {err}");
    Ok(())
  })
}
