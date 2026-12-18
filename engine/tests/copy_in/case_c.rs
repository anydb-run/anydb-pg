use super::*;

#[test]
fn copy_in_non_pipeline_staging_is_bounded_and_rolls_back() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4_096).await?;
    exec_ok(
      &mut s,
      "create table cp_stage (id int primary key, pad text)",
    )
    .await?;
    let pad = "p".repeat(80);
    let payload: String = (0..200).map(|id| format!("{id}\t{pad}\n")).collect();
    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "savepoint stage_sp").await?;
    exec_ok(&mut s, "copy cp_stage from stdin").await?;
    let err = match send_copy_in(&mut s, payload.as_bytes()).await {
      Err(err) => err,
      Ok(()) => finish_copy_in(&mut s)
        .await
        .expect_err("savepoint staging must exceed work_mem"),
    };
    let message = format!("{err}");
    assert!(message.contains("54000"), "{message}");
    assert!(message.contains("staging"), "{message}");
    exec_ok(&mut s, "rollback to savepoint stage_sp").await?;
    assert_cell(&mut s, "select count(*) from cp_stage", "0").await?;
    exec_ok(&mut s, "commit").await?;

    exec_ok(&mut s, "insert into cp_stage values (9999, 'keep')").await?;
    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "select id from cp_stage where id = 9999 for update").await?;
    exec_ok(&mut s, "copy cp_stage from stdin").await?;
    let err = match send_copy_in(&mut s, payload.as_bytes()).await {
      Err(err) => err,
      Ok(()) => finish_copy_in(&mut s)
        .await
        .expect_err("locked staging must exceed work_mem"),
    };
    let message = format!("{err}");
    assert!(message.contains("54000"), "{message}");
    assert!(message.contains("staging"), "{message}");
    exec_ok(&mut s, "rollback").await?;
    assert_cell(&mut s, "select count(*) from cp_stage", "1").await?;
    Ok(())
  })
}

#[test]
fn copy_in_later_token_and_timeout_update_reach_the_worker() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4_096).await?;
    exec_ok(
      &mut s,
      "create table cp_cancel (id int primary key, pad text)",
    )
    .await?;
    let budget = TimeoutBudget::empty();
    let active = AbortSource::new();
    let first_payload: String = (0..800)
      .map(|id| format!("{id}\tpayload-{id:04}\n"))
      .collect();

    exec_ok(&mut s, "copy cp_cancel from stdin").await?;
    send_copy_in(&mut s, first_payload.as_bytes()).await?;
    let aborted = AbortSource::new();
    aborted.abort();
    let token = aborted.token();
    let err = match s.copy_in_data(b"2\ttwo\n", budget, &token).await {
      Err(err) => err,
      Ok(()) => s
        .copy_in_finish(budget, &token)
        .await
        .expect_err("a later aborted token must cancel the worker"),
    };
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_cancel", "0").await?;

    exec_ok(&mut s, "copy cp_cancel from stdin").await?;
    send_copy_in(&mut s, first_payload.as_bytes()).await?;
    let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
    let active_token = active.token();
    let err = match s.copy_in_data(b"2\ttwo\n", expired, &active_token).await {
      Err(err) => err,
      Ok(()) => s
        .copy_in_finish(expired, &active_token)
        .await
        .expect_err("a later expired timeout must fail the worker"),
    };
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_cancel", "0").await?;

    exec_ok(&mut s, "copy cp_cancel from stdin").await?;
    let finish_token = active_token.clone();
    send_copy_in(&mut s, first_payload.as_bytes()).await?;
    let err = s
      .copy_in_finish(expired, &finish_token)
      .await
      .expect_err("an expired finish budget must fail");
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_cancel", "0").await?;
    Ok(())
  })
}

#[test]
fn explicit_commit_without_final_gin_change_advances_watermark() -> TestResult {
  run_test(|| async {
    let cfg = AnyDbConfig {
      work_mem: 4_096,
      ..AnyDbConfig::default()
    };
    let (engine, mut s) = new_engine_session_with(&cfg).await?;
    exec_ok(
      &mut s,
      "create table cp_gin_wm (id int primary key, tag text)",
    )
    .await?;
    exec_ok(
      &mut s,
      "create index cp_gin_wm_idx on cp_gin_wm using gin (to_tsvector('simple', tag))",
    )
    .await?;
    exec_ok(&mut s, "insert into cp_gin_wm values (9000, 'baseline')").await?;
    let pre = engine
      .backend
      .tso()
      .await
      .map_err(|err| -> TestError { err.to_string().into() })?;
    assert!(engine.tier2.gin_snapshot_ready(pre));

    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "insert into cp_gin_wm values (1, 'explicit_gin')").await?;
    exec_ok(&mut s, "copy cp_gin_wm from stdin").await?;
    let payload: String = (500..505).map(|id| format!("{id}\t\\N\n")).collect();
    send_copy_in(&mut s, payload.as_bytes()).await?;
    assert_eq!(finish_copy_in(&mut s).await?, 5);
    exec_ok(&mut s, "commit").await?;
    assert!(!engine.tier2.gin_snapshot_ready(pre));
    assert!(engine.tier2.gin_snapshot_ready(u64::MAX));
    assert_cell(
      &mut s,
      "select count(*) from cp_gin_wm \
       where to_tsvector('simple', tag) @@ to_tsquery('simple', 'explicit_gin')",
      "1",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn copy_in_large_record_across_chunk_scan_once_and_decode() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4 * 1024 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_long (id int primary key, val text); \
       create table cp_long_csv (id int primary key, val text)",
    )
    .await?;
    let field_len = 2 * 1024 * 1024;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();

    let mut payload = Vec::with_capacity(field_len + 8);
    payload.extend_from_slice(b"1\t");
    payload.resize(payload.len() + field_len, b'x');
    exec_ok(&mut s, "copy cp_long from stdin").await?;
    for chunk in payload.chunks(64 * 1024) {
      s.copy_in_data(chunk, budget, &token).await.map_err(diag)?;
    }
    let (scan, copy) = s.copy_in_decode_cost();
    assert!(
      scan <= payload.len() + 64 * 1024,
      "text scan bytes {scan} exceed payload {}",
      payload.len()
    );
    assert!(copy <= 64 * 1024, "text compaction copied {copy} bytes");
    send_copy_in(&mut s, b"\n").await?;
    assert_eq!(finish_copy_in(&mut s).await?, 1);
    assert_cell(
      &mut s,
      "select length(val) from cp_long where id = 1",
      &field_len.to_string(),
    )
    .await?;

    let prefix = b"1,\"";
    let mut csv = Vec::with_capacity(field_len + 64);
    csv.extend_from_slice(prefix);
    let head_x = (64 * 1024 - 1) - prefix.len();
    csv.resize(csv.len() + head_x, b'x');
    csv.extend_from_slice(b"\"\"");
    let rest = field_len.saturating_sub(head_x);
    csv.resize(csv.len() + rest, b'y');
    csv.push(b'"');
    exec_ok(&mut s, "copy cp_long_csv from stdin with (format csv)").await?;
    for chunk in csv.chunks(64 * 1024) {
      s.copy_in_data(chunk, budget, &token).await.map_err(diag)?;
    }
    let (scan, copy) = s.copy_in_decode_cost();
    assert!(
      scan <= csv.len() + 64 * 1024,
      "csv scan bytes {scan} exceed payload {}",
      csv.len()
    );
    assert!(copy <= 64 * 1024, "csv compaction copied {copy} bytes");
    send_copy_in(&mut s, b"\n").await?;
    assert_eq!(finish_copy_in(&mut s).await?, 1);
    assert_cell(
      &mut s,
      "select length(val) from cp_long_csv where id = 1",
      &(field_len + 1).to_string(),
    )
    .await?;
    Ok(())
  })
}

use core::num::NonZeroU32;

use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use hio::time::sleep;

#[test]
fn copy_in_large_single_row_respects_work_mem_target() -> TestResult {
  run_test(|| async {
    let mut s = new_session().await?;
    exec_ok(
      &mut s,
      "create table cp_big_row (id int primary key, val text)",
    )
    .await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    let row_len = 20 * 1024 * 1024;
    let chunk = vec![b'x'; 64 * 1024];
    for (id, newline) in [(1, true), (2, false)] {
      exec_ok(&mut s, "copy cp_big_row from stdin").await?;
      let head = format!("{id}\t");
      s.copy_in_data(head.as_bytes(), budget, &token)
        .await
        .map_err(diag)?;
      let mut remain = row_len;
      while remain > 0 {
        let take = remain.min(chunk.len());
        s.copy_in_data(&chunk[..take], budget, &token)
          .await
          .map_err(diag)?;
        remain -= take;
      }
      if newline {
        s.copy_in_data(b"\n", budget, &token).await.map_err(diag)?;
      }
      assert_eq!(s.copy_in_finish(budget, &token).await.map_err(diag)?, 1);
      assert_cell(
        &mut s,
        &format!("select length(val) from cp_big_row where id = {id}"),
        &row_len.to_string(),
      )
      .await?;
    }

    let mut small = new_work_mem_session(64 * 1024).await?;
    exec_ok(
      &mut small,
      "create table cp_over_row (id int primary key, val text)",
    )
    .await?;
    for id in 1..=2 {
      exec_ok(&mut small, "copy cp_over_row from stdin").await?;
      let head = format!("{id}\t");
      let mut err = small
        .copy_in_data(head.as_bytes(), budget, &token)
        .await
        .err();
      let mut remain = 128 * 1024;
      while err.is_none() && remain > 0 {
        let take = remain.min(chunk.len());
        err = small
          .copy_in_data(&chunk[..take], budget, &token)
          .await
          .err();
        remain -= take;
      }
      if err.is_none() {
        err = small.copy_in_data(b"\n", budget, &token).await.err();
      }
      if err.is_none() {
        err = small.copy_in_finish(budget, &token).await.err();
      }
      let err = err.ok_or("a row above work_mem must fail")?;
      assert_eq!(err.sqlstate, "54000", "{err:?}");
      assert!(err.message.contains("record exceeds work_mem"), "{err:?}");
    }
    assert_cell(&mut small, "select count(*) from cp_over_row", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_in_binary_extended_header_span_frame() -> TestResult {
  run_test(|| async {
    let mut s = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    exec_ok(&mut s, "create table cp_ext_bin (id int, txt text)").await?;
    let out = s
      .execute_simple("copy cp_ext_bin from stdin (format binary)", budget, &token)
      .await
      .map_err(diag)?;
    assert!(matches!(
      out.as_slice(),
      [ExecOutput::CopyIn { binary: true, .. }]
    ));
    let ext = [0_u8; 32];
    let mut stream = Vec::new();
    stream.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    stream.extend_from_slice(&0_u32.to_be_bytes());
    stream.extend_from_slice(&(ext.len() as u32).to_be_bytes());
    stream.extend_from_slice(&ext);
    push_binary_row(&mut stream, 11, Some("extended"));
    stream.extend_from_slice(&(-1_i16).to_be_bytes());
    for range in [0..12, 12..22, 22..40, 40..stream.len()] {
      s.copy_in_data(&stream[range], budget, &token)
        .await
        .map_err(diag)?;
    }
    assert_eq!(s.copy_in_finish(budget, &token).await.map_err(diag)?, 1);
    assert_eq!(
      query_cell_li(&mut s, "select id, txt from cp_ext_bin").await?,
      vec![vec![Some("11".into()), Some("extended".into())]]
    );
    Ok(())
  })
}

#[test]
fn copy_in_extended_gin_pipeline_advances_watermark() -> TestResult {
  run_test(|| async {
    let (engine, mut s) = new_engine_session_with(&AnyDbConfig::default()).await?;
    exec_ok(
      &mut s,
      "create table cp_ext_gin (id int primary key, tag text)",
    )
    .await?;
    exec_ok(
      &mut s,
      "create index cp_ext_gin_idx on cp_ext_gin \
       using gin (to_tsvector('simple', tag))",
    )
    .await?;
    exec_ok(&mut s, "insert into cp_ext_gin values (9000, 'baseline')").await?;
    let pre = engine
      .backend
      .tso()
      .await
      .map_err(|err| -> TestError { err.to_string().into() })?;
    assert!(engine.tier2.gin_snapshot_ready(pre));
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    s.begin_simple_batch(budget, &token).await.map_err(diag)?;
    s.parse(
      "cp_ext_stmt",
      "copy cp_ext_gin from stdin",
      &[],
      budget,
      &token,
    )
    .await
    .map_err(diag)?;
    s.bind(BindReq {
      portal: "cp_ext_portal",
      stmt: "cp_ext_stmt",
      param_format_li: &[],
      param_val_li: &[],
      result_format_li: &[],
    })
    .await
    .map_err(diag)?;
    let out = s
      .execute_portal("cp_ext_portal", 0, budget, &token)
      .await
      .map_err(diag)?;
    assert!(matches!(out, ExecOutput::CopyIn { .. }));
    let payload: String = (1..=30)
      .map(|id| format!("{id}\talpha{id} omega\n"))
      .collect();
    s.copy_in_data(payload.as_bytes(), budget, &token)
      .await
      .map_err(diag)?;
    assert_eq!(s.copy_in_finish(budget, &token).await.map_err(diag)?, 30);
    s.sync(true).await.map_err(diag)?;
    assert!(!engine.tier2.gin_snapshot_ready(pre));
    assert!(engine.tier2.gin_snapshot_ready(u64::MAX));
    assert_cell(
      &mut s,
      "select count(*) from cp_ext_gin \
       where to_tsvector('simple', tag) @@ to_tsquery('simple', 'alpha7')",
      "1",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn copy_in_implicit_pipeline_rolls_back_with_preceding_insert() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(64 * 1024).await?;
    exec_ok(&mut s, "create table cp_pipe (id int primary key)").await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    s.parse(
      "cp_pipe_stmt",
      "copy cp_pipe from stdin",
      &[],
      budget,
      &token,
    )
    .await
    .map_err(diag)?;
    for fail_copy in [false, true] {
      s.begin_simple_batch(budget, &token).await.map_err(diag)?;
      exec_ok(&mut s, "insert into cp_pipe values (1)").await?;
      s.bind(BindReq {
        portal: "cp_pipe_portal",
        stmt: "cp_pipe_stmt",
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await
      .map_err(diag)?;
      let out = s
        .execute_portal("cp_pipe_portal", 0, budget, &token)
        .await
        .map_err(diag)?;
      assert!(matches!(out, ExecOutput::CopyIn { .. }));
      if fail_copy {
        let copy_err = match s.copy_in_data(b"2\n1\n", budget, &token).await {
          Err(err) => err,
          Ok(()) => s
            .copy_in_finish(budget, &token)
            .await
            .expect_err("implicit pipeline COPY duplicate must fail"),
        };
        assert_eq!(copy_err.sqlstate, "23505", "{copy_err:?}");
      } else {
        s.copy_in_data(b"2\n3\n", budget, &token)
          .await
          .map_err(diag)?;
        assert_eq!(s.copy_in_finish(budget, &token).await.map_err(diag)?, 2);
        assert_cell(&mut s, "select count(*) from cp_pipe", "3").await?;
      }
      s.sync(false).await.map_err(diag)?;
      assert_cell(&mut s, "select count(*) from cp_pipe", "0").await?;
    }

    s.begin_simple_batch(budget, &token).await.map_err(diag)?;
    exec_ok(&mut s, "insert into cp_pipe values (1)").await?;
    s.bind(BindReq {
      portal: "cp_pipe_portal",
      stmt: "cp_pipe_stmt",
      param_format_li: &[],
      param_val_li: &[],
      result_format_li: &[],
    })
    .await
    .map_err(diag)?;
    let out = s
      .execute_portal("cp_pipe_portal", 0, budget, &token)
      .await
      .map_err(diag)?;
    assert!(matches!(out, ExecOutput::CopyIn { .. }));
    s.copy_in_data(b"2\n3\n", budget, &token)
      .await
      .map_err(diag)?;
    assert_eq!(s.copy_in_finish(budget, &token).await.map_err(diag)?, 2);
    exec_err(&mut s, "insert into cp_pipe values (1)", "23505").await?;
    s.sync(false).await.map_err(diag)?;
    assert_cell(&mut s, "select count(*) from cp_pipe", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_in_worker_cpu_count_and_group_limit_interrupt() -> TestResult {
  run_test(|| async {
    let (engine, mut s) = new_engine_session_with(&AnyDbConfig::default()).await?;
    exec_ok(&mut s, "create table cp_cpu_w (id int primary key)").await?;
    exec_ok(
      &mut s,
      "create function cp_cpu_w_trg() returns trigger language plpgsql as $$ \
       declare n int := 0; begin \
         for i in 1..5000 loop n := n + 1; end loop; \
         return new; end $$",
    )
    .await?;
    exec_ok(
      &mut s,
      "create trigger cp_cpu_w_before before insert on cp_cpu_w \
       for each row execute function cp_cpu_w_trg()",
    )
    .await?;
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(60_000).unwrap());
    let payload: String = (0..80).map(|id| format!("{id}\n")).collect();
    assert_eq!(
      run_copy_in(&mut s, "copy cp_cpu_w from stdin", payload.as_bytes()).await?,
      80
    );
    let usage = s.take_usage(1).sql_cpu_us;
    assert!(
      usage >= 1_000,
      "worker trigger CPU must be billed to the statement: {usage}"
    );

    engine.cpu_policy().set_default(NonZeroU32::new(5).unwrap());
    exec_ok(&mut s, "copy cp_cpu_w from stdin").await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    let mut err = None;
    for id in 100..400 {
      let row = format!("{id}\n");
      match s.copy_in_data(row.as_bytes(), budget, &token).await {
        Ok(()) => {}
        Err(limit) => {
          err = Some(limit);
          break;
        }
      }
    }
    if err.is_none() {
      err = s.copy_in_finish(budget, &token).await.err();
    }
    let err = err.ok_or("the CPU group limit must interrupt the worker")?;
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(err.message.contains("CPU"), "{err:?}");
    assert!(s.take_usage(1).sql_cpu_us >= 1_000);
    engine
      .cpu_policy()
      .set_default(NonZeroU32::new(60_000).unwrap());
    assert_cell(&mut s, "select count(*) from cp_cpu_w", "80").await?;
    Ok(())
  })
}

#[cfg(feature = "pgvector")]
#[test]
fn copy_in_hnsw_large_stream_and_rollback() -> TestResult {
  run_test(|| async {
    let mut s = new_session().await?;
    exec_ok(&mut s, "create extension vector").await?;
    exec_ok(
      &mut s,
      "create table cp_hnsw (id int primary key, emb vector(2))",
    )
    .await?;
    exec_ok(
      &mut s,
      "create index cp_hnsw_idx on cp_hnsw using hnsw (emb vector_l2_ops)",
    )
    .await?;
    let row_cnt = 16_385_usize;
    let payload: String = (0..row_cnt)
      .map(|id| {
        if id % 1_024 == 0 {
          format!("{id}\t[{},1]\n", (id / 1_024) % 3)
        } else {
          format!("{id}\t\\N\n")
        }
      })
      .collect();
    assert_eq!(
      run_copy_in(&mut s, "copy cp_hnsw from stdin", payload.as_bytes()).await?,
      row_cnt as u64
    );
    assert_cell(&mut s, "select count(*) from cp_hnsw", &row_cnt.to_string()).await?;
    let near = query_cell_li(
      &mut s,
      "select id from cp_hnsw where emb is not null \
       order by vec_l2_distance(emb, '[0,1]'::vector) limit 5",
    )
    .await?;
    assert_eq!(near.len(), 5);

    let mut roll_payload = String::new();
    for offset in 0..16_384 {
      let id = 100_000 + offset;
      if offset < 6 {
        roll_payload.push_str(&format!("{id}\t[0,1]\n"));
      } else {
        roll_payload.push_str(&format!("{id}\t\\N\n"));
      }
    }
    roll_payload.push_str("1\t\\N\n");
    exec_ok(&mut s, "copy cp_hnsw from stdin").await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    let mut err = s
      .copy_in_data(roll_payload.as_bytes(), budget, &token)
      .await
      .err();
    if err.is_none() {
      err = s.copy_in_finish(budget, &token).await.err();
    }
    let err = err.ok_or("the duplicate tail must fail the COPY stream")?;
    assert_eq!(err.sqlstate, "23505", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_hnsw", &row_cnt.to_string()).await?;
    let rolled = query_cell_li(
      &mut s,
      "select id from cp_hnsw where emb is not null \
       order by vec_l2_distance(emb, '[0,1]'::vector) limit 5",
    )
    .await?;
    for row in rolled {
      let Some(raw) = row.first().and_then(|cell| cell.as_deref()) else {
        return Err("nearest lookup returned an empty id".into());
      };
      let id: usize = raw.parse().map_err(|err| format!("bad id {raw}: {err}"))?;
      assert!(id < row_cnt, "rolled back node leaked: {id}");
    }
    Ok(())
  })
}

#[test]
fn copy_in_cancel_releases_blocked_worker_lock_promptly() -> TestResult {
  run_test(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity.clone();
    let mut holder = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut copier = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_ok(
      &mut holder,
      "create table cp_block_anchor (k int primary key, n int); \
       insert into cp_block_anchor values (1, 0); \
       create table cp_block_src (id int primary key); \
       create function cp_block_trg() returns trigger language plpgsql as $$ \
       begin perform n from cp_block_anchor where k = 1 for update; return new; end $$; \
       create trigger cp_block_before before insert on cp_block_src \
       for each row execute function cp_block_trg()",
    )
    .await?;
    exec_ok(&mut holder, "begin").await?;
    exec_ok(
      &mut holder,
      "select n from cp_block_anchor where k = 1 for update",
    )
    .await?;
    exec_ok(&mut copier, "copy cp_block_src from stdin").await?;
    send_copy_in(&mut copier, b"1\n").await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    let started = Instant::now();
    let finish = copier.copy_in_finish(budget, &token);
    let cancel = async {
      sleep(Duration::from_millis(40)).await;
      abort.abort();
    };
    let (finished, ()) = hio::join(finish, cancel).await;
    let elapsed = started.elapsed();
    let err = finished.expect_err("cancel must interrupt the blocked COPY worker");
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert!(
      elapsed < Duration::from_secs(3),
      "cancelled COPY waited too long: {elapsed:?}"
    );
    exec_ok(&mut holder, "rollback").await?;
    assert_cell(&mut copier, "select count(*) from cp_block_src", "0").await?;
    assert_eq!(
      run_copy_in(&mut copier, "copy cp_block_src from stdin", b"1\n").await?,
      1
    );
    Ok(())
  })
}
