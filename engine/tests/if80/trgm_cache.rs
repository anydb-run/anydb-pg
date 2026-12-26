#[cfg(feature = "pg_trgm")]
use std::{error, rc::Rc};

#[cfg(feature = "pg_trgm")]
use anydb_base::TimeoutCeiling;
#[cfg(feature = "pg_trgm")]
use anydb_pg_engine::{AnyDbBuilder, AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
#[cfg(feature = "pg_trgm")]
use hio::MockRuntime;

#[cfg(feature = "pg_trgm")]
use super::{TestResult, assert_cell_is_null, cell_text, sql, support::BuildMock as _, try_exec};

#[cfg(feature = "pg_trgm")]
#[test]
fn if80_pg_trgm_cached_threshold_10k_zero_guc_overhead() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org_a, db_a, role_a) = engine
      .seed(
        "if80_trgm_a",
        "if80_trgm_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed(
        "if80_trgm_b",
        "if80_trgm_db",
        "bob",
        TimeoutCeiling::default(),
      )
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    sql(try_exec(&mut sess_a, "CREATE EXTENSION pg_trgm").await)?;
    sql(try_exec(&mut sess_b, "CREATE EXTENSION pg_trgm").await)?;

    sql(
      try_exec(
        &mut sess_a,
        "CREATE TABLE t10k_trgm (id int8 PRIMARY KEY, doc text)",
      )
      .await,
    )?;
    for batch_start in (1_i64..=10_000).step_by(500) {
      let mut insert_sql = String::from("INSERT INTO t10k_trgm VALUES ");
      for offset in 0..500_i64 {
        if offset > 0 {
          insert_sql.push(',');
        }
        let id = batch_start + offset;
        let doc = if id % 2 == 0 {
          "two words"
        } else {
          "Alaikallupodda Alankulam"
        };
        insert_sql.push_str(&format!("({id}, '{doc}')"));
      }
      sql(try_exec(&mut sess_a, &insert_sql).await)?;
    }

    let scan_sql = "SELECT sum(CASE WHEN 'word' % doc THEN 1 ELSE 0 END), \
      sum(CASE WHEN 'word' <% doc THEN 1 ELSE 0 END), \
      sum(CASE WHEN 'Alaikallupoddakulam' <<% doc THEN 1 ELSE 0 END) FROM t10k_trgm";
    let one_out = sql(try_exec(&mut sess_a, &format!("{scan_sql} WHERE id = 2")).await)?;
    assert_eq!(cell_text(&one_out, 0, 0), "1");
    assert_eq!(cell_text(&one_out, 0, 1), "1");
    assert_eq!(cell_text(&one_out, 0, 2), "0");

    let full_out = sql(try_exec(&mut sess_a, scan_sql).await)?;
    assert_eq!(cell_text(&full_out, 0, 0), "5000");
    assert_eq!(cell_text(&full_out, 0, 1), "5000");
    assert_eq!(cell_text(&full_out, 0, 2), "5000");

    let comm_out = sql(
      try_exec(
        &mut sess_a,
        "SELECT 'two words' %> 'word', 'Alaikallupodda Alankulam' %>> 'Alaikallupoddakulam'",
      )
      .await,
    )?;
    assert_eq!(cell_text(&comm_out, 0, 0), "t");
    assert_eq!(cell_text(&comm_out, 0, 1), "t");

    // Session isolation across interleaved executions + `set_limit` / `SET` / `RESET`.
    sql(try_exec(&mut sess_a, "SELECT set_limit(0.95)").await)?;
    sql(try_exec(&mut sess_b, "SELECT set_limit(0.2)").await)?;
    let a_hi = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*) FROM t10k_trgm WHERE 'word' % doc",
      )
      .await,
    )?;
    assert_eq!(cell_text(&a_hi, 0, 0), "0");
    let b_ok = sql(try_exec(&mut sess_b, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&b_ok, 0, 0), "0.2");
    assert_eq!(cell_text(&b_ok, 0, 1), "t");
    let a_still = sql(try_exec(&mut sess_a, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&a_still, 0, 0), "0.95");
    assert_eq!(cell_text(&a_still, 0, 1), "f");

    sql(
      try_exec(
        &mut sess_a,
        "SET pg_trgm.word_similarity_threshold = '0.95'",
      )
      .await,
    )?;
    sql(
      try_exec(
        &mut sess_a,
        "SET pg_trgm.strict_word_similarity_threshold = '0.95'",
      )
      .await,
    )?;
    let word_zero = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*) FROM t10k_trgm WHERE 'word' <% doc",
      )
      .await,
    )?;
    let strict_zero = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*) FROM t10k_trgm WHERE 'Alaikallupoddakulam' <<% doc",
      )
      .await,
    )?;
    assert_eq!(cell_text(&word_zero, 0, 0), "0");
    assert_eq!(cell_text(&strict_zero, 0, 0), "0");

    let mid_stmt = sql(
      try_exec(
        &mut sess_a,
        "SELECT show_limit(), set_limit(0.2), show_limit(), 'word' % 'two words'",
      )
      .await,
    )?;
    assert_eq!(cell_text(&mid_stmt, 0, 0), "0.95");
    assert_eq!(cell_text(&mid_stmt, 0, 1), "0.2");
    assert_eq!(cell_text(&mid_stmt, 0, 2), "0.2");
    assert_eq!(cell_text(&mid_stmt, 0, 3), "t");

    sql(try_exec(&mut sess_a, "RESET ALL").await)?;
    let reset_out = sql(try_exec(&mut sess_a, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&reset_out, 0, 0), "0.3");
    assert_eq!(cell_text(&reset_out, 0, 1), "t");

    // Invalid thresholds error with SQLSTATE 22023 while NULL input still yields NULL.
    for invalid in ["NaN", "-0.1", "1.5", "not-a-number"] {
      sql(
        try_exec(
          &mut sess_a,
          &format!("SET pg_trgm.similarity_threshold = '{invalid}'"),
        )
        .await,
      )?;
      let err_op = try_exec(&mut sess_a, "SELECT 'word' % 'two words'")
        .await
        .err()
        .ok_or("invalid similarity_threshold must fail")?;
      assert_eq!(err_op.sqlstate, "22023");
      let err_show = try_exec(&mut sess_a, "SELECT show_limit()")
        .await
        .err()
        .ok_or("invalid similarity_threshold in show_limit must fail")?;
      assert_eq!(err_show.sqlstate, "22023");
      let null_ok = sql(try_exec(&mut sess_a, "SELECT NULL::text % 'two words'").await)?;
      assert_cell_is_null(&null_ok, 0, 0);
    }

    sql(try_exec(&mut sess_a, "SET pg_trgm.word_similarity_threshold = 'bad'").await)?;
    let err_word = try_exec(&mut sess_a, "SELECT 'word' <% 'two words'")
      .await
      .err()
      .ok_or("invalid word_similarity_threshold must fail")?;
    assert_eq!(err_word.sqlstate, "22023");

    sql(
      try_exec(
        &mut sess_a,
        "SET pg_trgm.strict_word_similarity_threshold = '2.0'",
      )
      .await,
    )?;
    let err_strict = try_exec(&mut sess_a, "SELECT 'foo bar' <<% 'hello foo bar world'")
      .await
      .err()
      .ok_or("invalid strict_word_similarity_threshold must fail")?;
    assert_eq!(err_strict.sqlstate, "22023");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[cfg(feature = "pg_trgm")]
#[test]
fn if188_pg_trgm_multi_row_dynamic_guc_and_validation_boundaries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("if188_bnd_org", "if188_bnd_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(engine, try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity);
    sql(try_exec(&mut sess, "CREATE EXTENSION pg_trgm").await)?;

    sql(try_exec(&mut sess, "CREATE TABLE t_bnd (id int8 PRIMARY KEY, doc text)").await)?;
    sql(
      try_exec(
        &mut sess,
        "INSERT INTO t_bnd VALUES (1, 'two words'), (2, 'two words'), (3, 'two words')",
      )
      .await,
    )?;

    // 1. Mid-query multi-row GUC change via set_config & set_limit must invalidate per-row cache immediately.
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.2'").await)?;
    let mid_cfg = sql(
      try_exec(
        &mut sess,
        "SELECT id, 'word' % doc, set_config('pg_trgm.similarity_threshold', CASE WHEN id = 1 THEN '0.95' ELSE '0.2' END, false) FROM t_bnd ORDER BY id",
      )
      .await,
    )?;
    assert_eq!(cell_text(&mid_cfg, 0, 1), "t");
    assert_eq!(cell_text(&mid_cfg, 1, 1), "f");
    assert_eq!(cell_text(&mid_cfg, 2, 1), "t");

    let mid_lim = sql(
      try_exec(
        &mut sess,
        "SELECT id, set_limit(CASE WHEN id = 2 THEN 0.95 ELSE 0.2 END), 'word' % doc FROM t_bnd ORDER BY id",
      )
      .await,
    )?;
    assert_eq!(cell_text(&mid_lim, 0, 2), "t");
    assert_eq!(cell_text(&mid_lim, 1, 2), "f");
    assert_eq!(cell_text(&mid_lim, 2, 2), "t");

    // 2. SET LOCAL + ROLLBACK and single-GUC RESET must invalidate cached threshold cleanly.
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.3'").await)?;
    sql(try_exec(&mut sess, "BEGIN").await)?;
    sql(try_exec(&mut sess, "SET LOCAL pg_trgm.similarity_threshold = '0.95'").await)?;
    let in_tx = sql(try_exec(&mut sess, "SELECT 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&in_tx, 0, 0), "f");
    sql(try_exec(&mut sess, "ROLLBACK").await)?;
    let after_rb = sql(try_exec(&mut sess, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&after_rb, 0, 0), "0.3");
    assert_eq!(cell_text(&after_rb, 0, 1), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.95'").await)?;
    sql(try_exec(&mut sess, "RESET pg_trgm.similarity_threshold").await)?;
    let reset_sim = sql(try_exec(&mut sess, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&reset_sim, 0, 0), "0.3");
    assert_eq!(cell_text(&reset_sim, 0, 1), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.word_similarity_threshold = '0.95'").await)?;
    sql(try_exec(&mut sess, "RESET pg_trgm.word_similarity_threshold").await)?;
    let reset_word = sql(try_exec(&mut sess, "SELECT 'word' <% 'two words'").await)?;
    assert_eq!(cell_text(&reset_word, 0, 0), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.strict_word_similarity_threshold = '0.95'").await)?;
    sql(try_exec(&mut sess, "RESET pg_trgm.strict_word_similarity_threshold").await)?;
    let reset_strict = sql(
      try_exec(
        &mut sess,
        "SELECT 'Alaikallupoddakulam' <<% 'Alaikallupodda Alankulam'",
      )
      .await,
    )?;
    assert_eq!(cell_text(&reset_strict, 0, 0), "t");

    // 3. Valid boundary thresholds ('0.0', '1.0', ' 0.3 ') and set_limit(-0.0).
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.0'").await)?;
    let zero_out = sql(try_exec(&mut sess, "SELECT 'abc' % 'xyz'").await)?;
    assert_eq!(cell_text(&zero_out, 0, 0), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '1.0'").await)?;
    let one_miss = sql(try_exec(&mut sess, "SELECT 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&one_miss, 0, 0), "f");
    let one_hit = sql(try_exec(&mut sess, "SELECT 'word' % 'word'").await)?;
    assert_eq!(cell_text(&one_hit, 0, 0), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = ' 0.3 '").await)?;
    let trim_out = sql(try_exec(&mut sess, "SELECT show_limit()").await)?;
    assert_eq!(cell_text(&trim_out, 0, 0), "0.3");

    let neg_zero_lim = sql(try_exec(&mut sess, "SELECT set_limit((-0.0)::float4), show_limit()").await)?;
    assert_eq!(cell_text(&neg_zero_lim, 0, 0), "0.0");
    assert_eq!(cell_text(&neg_zero_lim, 0, 1), "0.0");

    // 4. Invalid boundary thresholds via SET and set_limit must fail with SQLSTATE 22023.
    for bad in ["inf", "-inf", "Infinity", "-0.0001", "1.0001", "NaN"] {
      sql(
        try_exec(
          &mut sess,
          &format!("SET pg_trgm.similarity_threshold = '{bad}'"),
        )
        .await,
      )?;
      let err = try_exec(&mut sess, "SELECT 'word' % 'two words'")
        .await
        .err()
        .ok_or_else(|| format!("expected 22023 for {bad}"))?;
      assert_eq!(err.sqlstate, "22023");
    }
    for bad_lim in ["'NaN'::float4", "'Infinity'::float4", "'-Infinity'::float4", "-0.001::float4", "1.001::float4"] {
      let err = try_exec(&mut sess, &format!("SELECT set_limit({bad_lim})"))
        .await
        .err()
        .ok_or_else(|| format!("expected 22023 for set_limit({bad_lim})"))?;
      assert_eq!(err.sqlstate, "22023");
    }

    // 5. Mixed NULL + non-NULL rows under invalid threshold: all-NULL succeeds, mixed fails cleanly.
    sql(try_exec(&mut sess, "CREATE TABLE t_null (id int8 PRIMARY KEY, doc text)").await)?;
    sql(try_exec(&mut sess, "INSERT INTO t_null VALUES (1, NULL), (2, 'two words')").await)?;
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = 'bad'").await)?;
    let all_null = sql(try_exec(&mut sess, "SELECT 'word' % doc FROM t_null WHERE id = 1").await)?;
    assert_cell_is_null(&all_null, 0, 0);
    let mixed_err = try_exec(&mut sess, "SELECT 'word' % doc FROM t_null ORDER BY id")
      .await
      .err()
      .ok_or("mixed NULL + non-NULL with invalid threshold must fail")?;
    assert_eq!(mixed_err.sqlstate, "22023");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
