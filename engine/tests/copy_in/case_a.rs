use super::*;

#[test]
fn copy_in_text_and_binary_stream() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    exec_ok(&mut session, "create table cp (id int, txt text)").await?;
    let out = session
      .execute_simple("copy cp from stdin", budget, &abort.token())
      .await
      .map_err(diag)?;
    assert!(matches!(
      out.as_slice(),
      [ExecOutput::CopyIn {
        binary: false,
        col_format_li
      }] if col_format_li.len() == 2
    ));
    send_copy_in(&mut session, b"1\thello\\tworld\n2\t\\N\n").await?;
    assert_eq!(finish_copy_in(&mut session).await?, 2);
    exec_ok(&mut session, "create table cpb (id int, txt text)").await?;
    let out = session
      .execute_simple(
        "copy cpb from stdin (format binary)",
        budget,
        &abort.token(),
      )
      .await
      .map_err(diag)?;
    assert!(matches!(
      out.as_slice(),
      [ExecOutput::CopyIn { binary: true, .. }]
    ));
    let mut stream = copy_header();
    push_binary_row(&mut stream, 7, Some("bin"));
    push_binary_row(&mut stream, 8, None);
    stream.extend_from_slice(&(-1_i16).to_be_bytes());
    let split = stream.len() / 2;
    send_copy_in(&mut session, &stream[..split]).await?;
    send_copy_in(&mut session, &stream[split..]).await?;
    assert_eq!(finish_copy_in(&mut session).await?, 2);
    assert_eq!(
      query_cell_li(&mut session, "select id, txt from cpb order by id").await?,
      vec![
        vec![Some("7".into()), Some("bin".into())],
        vec![Some("8".into()), None],
      ]
    );
    assert_eq!(
      query_cell_li(&mut session, "select txt from cp order by id").await?,
      vec![vec![Some("hello\tworld".into())], vec![None],]
    );
    Ok(())
  })
}

#[test]
fn copy_in_rejects_malformed_row() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    let budget = TimeoutBudget::empty();
    exec_ok(&mut session, "create table bad_copy (id int, txt text)").await?;
    exec_ok(&mut session, "copy bad_copy from stdin").await?;
    send_copy_in(&mut session, b"1\n").await?;
    let err = session
      .copy_in_finish(budget, &AbortSource::new().token())
      .await
      .expect_err("a short row must fail");
    assert_eq!(err.sqlstate, "22P04");
    Ok(())
  })
}

#[test]
fn client_parameter_oid_is_cast_to_plan_type() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    session
      .parse(
        "s",
        "select $1::int4 as v",
        &[Oid::new(21)],
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    let param = 2_i16.to_be_bytes();
    session
      .bind(BindReq {
        portal: "p",
        stmt: "s",
        param_format_li: &[FormatCode::Binary],
        param_val_li: &[Some(param.as_slice())],
        result_format_li: &[],
      })
      .await
      .map_err(diag)?;
    let out = session
      .execute_portal("p", 0, budget, &abort.token())
      .await
      .map_err(diag)?;
    let ExecOutput::RowSet(batch) = out else {
      return Err("row set expected".into());
    };
    assert_eq!(batch.col_li[0].type_oid.get(), 23);
    assert_eq!(batch.row_li[0][0], Some(b"2".as_slice()));
    Ok(())
  })
}

#[test]
fn pg_sleep_and_pg_notify_wire_path() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    let abort = AbortSource::new();
    exec_ok(&mut session, "listen probe_channel").await?;
    exec_ok(&mut session, "select pg_notify('probe_channel', 'payload')").await?;
    assert_eq!(
      session.take_notification_li(),
      vec![(String::from("probe_channel"), String::from("payload"))]
    );
    let out = session
      .execute_simple("select pg_sleep(0)", TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    let [ExecOutput::RowSet(batch)] = out.as_slice() else {
      return Err("row set expected".into());
    };
    assert_eq!(batch.col_li[0].type_oid.get(), 2278);
    Ok(())
  })
}

#[test]
fn copy_in_keeps_one_cpu_budget_across_data_frame() -> TestResult {
  use std::num::NonZeroU32;
  run_test(|| async {
    let (engine, mut session) = new_engine_session_with(&AnyDbConfig::default()).await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    exec_ok(&mut session, "create table cp_cpu (id int, txt text)").await?;
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(10).unwrap());
    let out = session
      .execute_simple("copy cp_cpu from stdin", budget, &abort.token())
      .await
      .map_err(diag)?;
    assert!(matches!(out.as_slice(), [ExecOutput::CopyIn { .. }]));
    let mut payload = Vec::new();
    for i in 0..200 {
      payload.extend_from_slice(format!("{i}\tpayload-{i:04}\n").as_bytes());
    }
    let mut limit = None;
    for _ in 0..50_000 {
      match session
        .copy_in_data(
          &payload,
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
      {
        Ok(()) => {}
        Err(err) => {
          limit = Some(err);
          break;
        }
      }
    }
    let err = limit.ok_or("expected COPY FROM CPU limit")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert!(session.take_usage(1).sql_cpu_us >= 1_000);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(10_000).unwrap());
    assert_cell(&mut session, "select count(*) from cp_cpu", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_out_keeps_one_cpu_budget_across_chunk_fetch() -> TestResult {
  use std::num::NonZeroU32;
  run_test(|| async {
    let (engine, mut session) = new_engine_session_with(&AnyDbConfig::default()).await?;
    let source = AbortSource::new();
    let abort = source.token();
    // Stream enough rows to cross the budget even on a fast worker. A
    // generator avoids charging table creation and seeding to this session.
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(40).unwrap());
    let out = session
      .execute_simple(
        "copy (select i, repeat('x', 120) from generate_series(1, 50000) t(i)) to stdout",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .map_err(diag)?;
    assert!(matches!(out.as_slice(), [ExecOutput::CopyOut(_)]));
    let mut chunk_cnt = 0usize;
    let mut limit = None;
    for _ in 0..100_000 {
      match session.next_copy_out(TimeoutBudget::empty(), &abort).await {
        Ok(CopyOutStep::Chunk(_)) => chunk_cnt += 1,
        Ok(CopyOutStep::Done(_)) => break,
        Err(err) => {
          limit = Some(err);
          break;
        }
      }
    }
    assert!(
      chunk_cnt > 1,
      "COPY OUT must stream multiple chunk: chunk={chunk_cnt}, limit={limit:?}"
    );
    let err = limit.ok_or("expected COPY TO CPU limit")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert!(session.take_usage(1).sql_cpu_us >= 40_000);
    Ok(())
  })
}

#[test]
fn copy_from_header_skip_first_record_across_chunk() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    exec_ok(&mut session, "create table cp_hdr (id int, val text)").await?;
    assert_eq!(
      run_copy_in(
        &mut session,
        "copy cp_hdr from stdin with (format csv, header true)",
        b"id,val\n1,a\n2,b\n",
      )
      .await?,
      2
    );
    assert_eq!(
      query_cell_li(&mut session, "select id, val from cp_hdr order by id").await?,
      vec![
        vec![Some("1".into()), Some("a".into())],
        vec![Some("2".into()), Some("b".into())],
      ]
    );
    exec_ok(
      &mut session,
      "copy cp_hdr from stdin with (format csv, header true)",
    )
    .await?;
    send_copy_in(&mut session, b"id,val\n").await?;
    send_copy_in(&mut session, b"3,c\n").await?;
    assert_eq!(finish_copy_in(&mut session).await?, 1);
    assert_eq!(
      run_copy_in(
        &mut session,
        "copy cp_hdr from stdin with (header true)",
        b"id\tval\n4\td\n",
      )
      .await?,
      1
    );
    Ok(())
  })
}

#[test]
fn copy_to_header_emit_table_and_query_column_name() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "create table cp_hdr_to (id int, label text); insert into cp_hdr_to values (1, 'a')",
    )
    .await?;
    let (frame_li, tag) = copy_out_text(
      &mut session,
      "copy cp_hdr_to to stdout with (format csv, header true)",
    )
    .await?;
    assert_eq!(frame_li.concat(), "id,label\n1,a\n");
    assert_eq!(tag, "COPY 1");
    let (frame_li, tag) =
      copy_out_text(&mut session, "copy cp_hdr_to to stdout with (header true)").await?;
    assert_eq!(frame_li.concat(), "id\tlabel\n1\ta\n");
    assert_eq!(tag, "COPY 1");
    let (frame_li, tag) = copy_out_text(
      &mut session,
      "copy (select id as k, label as v from cp_hdr_to order by id) \
       to stdout with (format csv, header true)",
    )
    .await?;
    assert_eq!(frame_li.concat(), "k,v\n1,a\n");
    assert_eq!(tag, "COPY 1");
    Ok(())
  })
}

#[test]
fn copy_to_custom_delimiter_and_empty_header() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "create table cp_to_pipe (id int, label text); insert into cp_to_pipe values (1, 'a')",
    )
    .await?;
    let (frame_li, tag) = copy_out_text(
      &mut session,
      "copy cp_to_pipe to stdout with (delimiter '|')",
    )
    .await?;
    assert_eq!(frame_li.concat(), "1|a\n");
    assert_eq!(tag, "COPY 1");
    exec_ok(&mut session, "create table cp_empty (id int, label text)").await?;
    let (frame_li, tag) = copy_out_text(
      &mut session,
      "copy cp_empty to stdout with (format csv, header true)",
    )
    .await?;
    assert_eq!(frame_li.concat(), "id,label\n");
    assert_eq!(tag, "COPY 0");
    Ok(())
  })
}

#[test]
fn copy_null_quote_escape_and_force_option_apply() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    for (table, in_sql, payload, out_sql, out_text) in [
      (
        "cp_null",
        "copy cp_null from stdin with (null 'NULL')",
        "1\tNULL\n2\tN\n",
        "copy cp_null to stdout with (format csv, null 'NULL')",
        "1,NULL\n2,N\n",
      ),
      (
        "cp_quote",
        "copy cp_quote from stdin with (format csv, quote '#', escape '!')",
        "1,#a!#b#\n2,plain\n",
        "copy cp_quote to stdout with (format csv, quote '#', escape '!')",
        "1,#a!#b#\n2,plain\n",
      ),
    ] {
      exec_ok(
        &mut session,
        &format!("create table {table} (id int, val text)"),
      )
      .await?;
      assert_eq!(
        run_copy_in(&mut session, in_sql, payload.as_bytes()).await?,
        2
      );
      let (frame_li, _) = copy_out_text(&mut session, out_sql).await?;
      assert_eq!(frame_li.concat(), out_text);
    }
    assert_eq!(
      query_cell_li(&mut session, "select val from cp_null order by id").await?,
      vec![vec![None], vec![Some("N".into())]]
    );
    for (table, opt, expected) in [
      (
        "cp_fn_default",
        "format csv, null 'NULL'",
        vec![vec![Some("NULL".into())], vec![None]],
      ),
      (
        "cp_fn_force_null",
        "format csv, null 'NULL', force_null (val)",
        vec![vec![None], vec![None]],
      ),
      (
        "cp_fn_force_not_null",
        "format csv, null 'NULL', force_not_null (val)",
        vec![vec![Some("NULL".into())], vec![Some("NULL".into())]],
      ),
    ] {
      exec_ok(
        &mut session,
        &format!("create table {table} (id int, val text)"),
      )
      .await?;
      assert_eq!(
        run_copy_in(
          &mut session,
          &format!("copy {table} from stdin with ({opt})"),
          b"1,\"NULL\"\n2,NULL\n",
        )
        .await?,
        2
      );
      assert_eq!(
        query_cell_li(
          &mut session,
          &format!("select val from {table} order by id")
        )
        .await?,
        expected
      );
    }
    Ok(())
  })
}

#[test]
fn copy_legacy_binary_prefix_and_conflicting_option() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    exec_ok(&mut session, "create table cp_bin (id int, val text)").await?;
    let out = session
      .execute_simple(
        "copy binary cp_bin from stdin",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    assert!(matches!(
      out.as_slice(),
      [ExecOutput::CopyIn { binary: true, .. }]
    ));
    assert_eq!(finish_copy_in(&mut session).await?, 0);
    for (sql, code) in [
      (
        "copy cp_bin from stdin (format binary, format csv)",
        "42601",
      ),
      ("copy cp_bin from stdin (null 'a', null 'b')", "42601"),
      ("copy binary cp_bin from stdin (format csv)", "42601"),
      (
        "copy cp_bin from stdin (delimiter '|', delimiter ',')",
        "42601",
      ),
      (
        "copy cp_bin from stdin (header true, header false)",
        "42601",
      ),
      (
        "copy cp_bin from stdin (format csv, force_null (id), force_null (val))",
        "42601",
      ),
    ] {
      let message = exec_err(&mut session, sql, code).await?;
      assert!(
        message.contains("conflicting or redundant options"),
        "{sql}: {message}"
      );
    }
    Ok(())
  })
}

#[test]
fn copy_rejects_null_delimiter_and_unsafe_text_delimiter() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    exec_ok(&mut session, "create table cp_delim (id int, val text)").await?;
    for sql in [
      "copy cp_delim from stdin (format csv, null ',')",
      "copy cp_delim to stdout (format csv, null ',')",
      "copy cp_delim from stdin (delimiter '|', null 'a|b')",
      "copy cp_delim to stdout (delimiter '|', null 'a|b')",
    ] {
      let message = exec_err(&mut session, sql, "22023").await?;
      assert!(
        message.contains("COPY delimiter character must not appear in the NULL specification"),
        "{sql}: {message}"
      );
    }
    for ch in "n.rt01234567\\".chars() {
      let sql = format!("copy cp_delim from stdin (delimiter '{ch}')");
      let message = exec_err(&mut session, &sql, "22023").await?;
      assert!(
        message.contains("COPY delimiter cannot be"),
        "{sql}: {message}"
      );
    }
    Ok(())
  })
}

#[test]
fn copy_rejects_unsupported_and_invalid_option() -> TestResult {
  run_test(|| async {
    let mut session = new_session().await?;
    exec_ok(&mut session, "create table cp_bad_opt (id int, val text)").await?;
    for (sql, code, needle) in [
      (
        "copy cp_bad_opt from stdin (format csv, encoding 'UTF8')",
        "42601",
        "option \"encoding\" not recognized",
      ),
      (
        "copy cp_bad_opt from stdin (format text, quote '\"')",
        "0A000",
        "COPY QUOTE requires CSV mode",
      ),
      (
        "copy cp_bad_opt from stdin (format binary, header true)",
        "22023",
        "BINARY format",
      ),
      (
        "copy cp_bad_opt to stdout (format csv, force_quote (id))",
        "0A000",
        "COPY FORCE_QUOTE",
      ),
      (
        "copy cp_bad_opt from stdin (format text, force_null (id))",
        "0A000",
        "COPY FORCE_NULL requires CSV mode",
      ),
      (
        "copy cp_bad_opt from stdin (format text, force_not_null (id))",
        "0A000",
        "COPY FORCE_NOT_NULL requires CSV mode",
      ),
      (
        "copy cp_bad_opt from stdin (format bogus)",
        "22023",
        "COPY format \"bogus\" not recognized",
      ),
      (
        "copy cp_bad_opt from stdin (format csv, force_null (missing))",
        "22023",
        "COPY FORCE_NULL column is not in the COPY column list",
      ),
    ] {
      let message = exec_err(&mut session, sql, code).await?;
      assert!(message.contains(needle), "{sql}: {message}");
    }
    let out = session
      .execute_simple(
        "copy cp_bad_opt from stdin binary",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    assert!(matches!(
      out.as_slice(),
      [ExecOutput::CopyIn { binary: true, .. }]
    ));
    assert_eq!(finish_copy_in(&mut session).await?, 0);
    Ok(())
  })
}
