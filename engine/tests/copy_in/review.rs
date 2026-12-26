use anydb_trigger::{EventSet, Level, Timing, TriggerMeta};

use super::*;

/// Adds one NULL binary record of `col_cnt` columns.
fn push_binary_null_row(buf: &mut Vec<u8>, col_cnt: usize) {
  let count = i16::try_from(col_cnt).unwrap();
  buf.extend_from_slice(&count.to_be_bytes());
  for _ in 0..col_cnt {
    buf.extend_from_slice(&(-1_i32).to_be_bytes());
  }
}

/// Finishes the active COPY stream and returns its diagnostic.
async fn finish_error(
  session: &mut Session,
  why: &str,
) -> Result<Box<anydb_base::PgDiag>, TestError> {
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new();
  match session.copy_in_finish(budget, &token.token()).await {
    Err(err) => Ok(err),
    Ok(_) => Err(why.into()),
  }
}

/// Sends one COPY payload and returns the first stream diagnostic.
async fn data_or_finish_error(
  session: &mut Session,
  payload: &[u8],
  why: &str,
) -> Result<Box<anydb_base::PgDiag>, TestError> {
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new();
  match session.copy_in_data(payload, budget, &token.token()).await {
    Err(err) => Ok(err),
    Ok(()) => finish_error(session, why).await,
  }
}

#[test]
fn copy_in_explicit_txn_single_row_duplicate_pk_and_unique() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(64 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_dup (id int primary key, u text unique)",
    )
    .await?;
    exec_ok(&mut s, "insert into cp_dup values (1, 'a')").await?;

    for (id, payload, why) in [
      (2_i32, b"1\tz\n".as_slice(), "committed pk duplicate"),
      (2_i32, b"9\ta\n".as_slice(), "committed unique duplicate"),
    ] {
      exec_ok(&mut s, "begin").await?;
      let insert = format!("insert into cp_dup values ({id}, 'b')");
      exec_ok(&mut s, &insert).await?;
      exec_ok(&mut s, "copy cp_dup from stdin").await?;
      let err = data_or_finish_error(&mut s, payload, why).await?;
      assert_eq!(err.sqlstate, "23505", "{why}: {err:?}");
      exec_err(&mut s, "select 1", "25P02").await?;
      exec_ok(&mut s, "rollback").await?;
      assert_cell(&mut s, "select count(*) from cp_dup", "1").await?;
    }

    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "insert into cp_dup values (2, 'b')").await?;
    exec_ok(&mut s, "copy cp_dup from stdin").await?;
    let err =
      data_or_finish_error(&mut s, b"2\tc\n", "preceding insert duplicate must fail").await?;
    assert_eq!(err.sqlstate, "23505", "{err:?}");
    exec_ok(&mut s, "rollback").await?;
    assert_cell(&mut s, "select count(*) from cp_dup", "1").await?;
    Ok(())
  })
}

#[test]
fn copy_in_flushed_batch_reject_insert_and_next_copy() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(8 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_flush \
       (id int primary key, u text unique, pad text)",
    )
    .await?;
    let pad = "p".repeat(200);
    let first: String = (0..120)
      .map(|id| format!("{id}\t{id:04}\t{pad}\n"))
      .collect();
    assert_eq!(
      run_copy_in(&mut s, "copy cp_flush from stdin", first.as_bytes()).await?,
      120
    );
    assert_cell(&mut s, "select count(*) from cp_flush", "120").await?;
    let insert = format!("insert into cp_flush values (5, '0005', '{pad}')");
    exec_err(&mut s, &insert, "23505").await?;
    assert_cell(&mut s, "select count(*) from cp_flush", "120").await?;

    exec_ok(&mut s, "copy cp_flush from stdin").await?;
    let mut second = String::new();
    for id in 1000..1040 {
      second.push_str(&format!("{id}\tu{id}\t{pad}\n"));
    }
    second.push_str(&format!("5001\tu1000\t{pad}\n"));
    let err = data_or_finish_error(
      &mut s,
      second.as_bytes(),
      "flushed unique duplicate in second copy must fail",
    )
    .await?;
    assert_eq!(err.sqlstate, "23505", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_flush", "120").await?;
    assert_cell(
      &mut s,
      "select count(*) from cp_flush where id >= 1000",
      "0",
    )
    .await?;

    exec_ok(&mut s, "copy cp_flush from stdin").await?;
    let committed_dup = format!("777\t0005\t{pad}\n");
    let err = data_or_finish_error(
      &mut s,
      committed_dup.as_bytes(),
      "second copy committed duplicate must fail",
    )
    .await?;
    assert_eq!(err.sqlstate, "23505", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_flush", "120").await?;
    Ok(())
  })
}

#[test]
fn copy_in_explicit_txn_savepoint_keeps_and_discards_row() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(64 * 1024).await?;
    exec_ok(&mut s, "create table cp_sp (id int primary key, pad text)").await?;
    let pad = "s".repeat(80);
    let first: String = (0..20).map(|id| format!("{id}\t{pad}\n")).collect();
    let second: String = (100..140).map(|id| format!("{id}\t{pad}\n")).collect();
    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "copy cp_sp from stdin").await?;
    send_copy_in(&mut s, first.as_bytes()).await?;
    assert_eq!(finish_copy_in(&mut s).await?, 20);
    exec_ok(&mut s, "savepoint after_copy").await?;
    exec_ok(&mut s, "insert into cp_sp values (999, 'keep')").await?;
    exec_ok(&mut s, "rollback to savepoint after_copy").await?;
    assert_cell(&mut s, "select count(*) from cp_sp", "20").await?;
    exec_ok(&mut s, "savepoint before_copy").await?;
    exec_ok(&mut s, "copy cp_sp from stdin").await?;
    send_copy_in(&mut s, second.as_bytes()).await?;
    assert_eq!(finish_copy_in(&mut s).await?, 40);
    exec_ok(&mut s, "rollback to savepoint before_copy").await?;
    assert_cell(&mut s, "select count(*) from cp_sp", "20").await?;
    exec_ok(&mut s, "commit").await?;
    assert_cell(&mut s, "select count(*) from cp_sp", "20").await?;
    Ok(())
  })
}

#[test]
fn copy_in_binary_reject_row_after_eof_trailer() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(1024 * 1024).await?;
    exec_ok(&mut s, "create table cp_bin_after (id int, txt text)").await?;

    let mut same_chunk = copy_header();
    push_binary_row(&mut same_chunk, 1, Some("ok"));
    same_chunk.extend_from_slice(&(-1_i16).to_be_bytes());
    push_binary_row(&mut same_chunk, 2, Some("late"));
    exec_ok(&mut s, "copy cp_bin_after from stdin (format binary)").await?;
    let err = data_or_finish_error(&mut s, &same_chunk, "a binary row after -1 must fail").await?;
    assert_eq!(err.sqlstate, "22P04", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_bin_after", "0").await?;

    let mut trailing = copy_header();
    push_binary_row(&mut trailing, 3, Some("ok"));
    trailing.extend_from_slice(&(-1_i16).to_be_bytes());
    trailing.extend_from_slice(b"garbage");
    exec_ok(&mut s, "copy cp_bin_after from stdin (format binary)").await?;
    let err = data_or_finish_error(&mut s, &trailing, "trailing bytes after -1 must fail").await?;
    assert_eq!(err.sqlstate, "22P04", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_bin_after", "0").await?;

    let mut split = copy_header();
    push_binary_row(&mut split, 4, Some("ok"));
    split.extend_from_slice(&(-1_i16).to_be_bytes());
    exec_ok(&mut s, "copy cp_bin_after from stdin (format binary)").await?;
    send_copy_in(&mut s, &split).await?;
    send_copy_in(&mut s, &same_chunk[split.len()..]).await?;
    let err = finish_error(&mut s, "no data may follow the binary trailer").await?;
    assert_eq!(err.sqlstate, "22P04", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_bin_after", "0").await?;

    let mut valid = copy_header();
    push_binary_row(&mut valid, 5, Some("ok"));
    valid.extend_from_slice(&(-1_i16).to_be_bytes());
    exec_ok(&mut s, "copy cp_bin_after from stdin (format binary)").await?;
    send_copy_in(&mut s, &valid).await?;
    assert_eq!(finish_copy_in(&mut s).await?, 1);
    assert_cell(&mut s, "select count(*) from cp_bin_after", "1").await?;
    Ok(())
  })
}

#[test]
fn copy_in_wide_binary_row_stay_within_work_mem() -> TestResult {
  run_test(|| async {
    let work_mem = 64 * 1024;
    let mut s = new_work_mem_session(work_mem).await?;
    let col_cnt = 300_usize;
    let col_sql: Vec<String> = (0..col_cnt).map(|idx| format!("c{idx} int")).collect();
    exec_ok(
      &mut s,
      &format!("create table cp_wide ({})", col_sql.join(", ")),
    )
    .await?;
    let mut stream = copy_header();
    for _ in 0..40 {
      push_binary_null_row(&mut stream, col_cnt);
    }
    stream.extend_from_slice(&(-1_i16).to_be_bytes());
    exec_ok(&mut s, "copy cp_wide from stdin (format binary)").await?;
    send_copy_in(&mut s, &stream).await?;
    let report = s.copy_in_batch_report();
    assert!(
      report.0 > 1,
      "wide rows must split into batches: {report:?}"
    );
    assert!(
      report.1 <= work_mem + 64 * 1024,
      "wide batch bytes {} exceed budget {work_mem}",
      report.1
    );
    assert!(
      report.3 <= work_mem + 64 * 1024,
      "wide staged bytes {} exceed budget {work_mem}",
      report.3
    );
    assert_eq!(finish_copy_in(&mut s).await?, 40);

    let mut tiny = new_work_mem_session(4 * 1024).await?;
    exec_ok(
      &mut tiny,
      &format!("create table cp_wide_tiny ({})", col_sql.join(", ")),
    )
    .await?;
    let mut one = copy_header();
    push_binary_null_row(&mut one, col_cnt);
    one.extend_from_slice(&(-1_i16).to_be_bytes());
    exec_ok(&mut tiny, "copy cp_wide_tiny from stdin (format binary)").await?;
    let err =
      data_or_finish_error(&mut tiny, &one, "a decoded row above work_mem must fail").await?;
    assert_eq!(err.sqlstate, "54000", "{err:?}");
    assert_cell(&mut tiny, "select count(*) from cp_wide_tiny", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_in_trigger_lock_change_still_bound_staging() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_lock_anchor (k int primary key, n int); \
       insert into cp_lock_anchor values (1, 0); \
       create table cp_lock_src (id int primary key, pad text); \
       create function cp_lock_trg() returns trigger language plpgsql as $$ \
       begin \
         perform n from cp_lock_anchor where k = 1 for update; \
         return new; \
       end $$; \
       create trigger cp_lock_before before insert on cp_lock_src \
       for each row execute function cp_lock_trg()",
    )
    .await?;
    let pad = "l".repeat(80);
    let payload: String = (0..200).map(|id| format!("{id}\t{pad}\n")).collect();
    exec_ok(&mut s, "copy cp_lock_src from stdin").await?;
    let err = data_or_finish_error(
      &mut s,
      payload.as_bytes(),
      "a locked trigger path must bound staging",
    )
    .await?;
    assert_eq!(err.sqlstate, "54000", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_lock_src", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_in_honors_mixed_mapped_and_unmapped_trigger_meta() -> TestResult {
  run_test(|| async {
    let cfg = AnyDbConfig {
      work_mem: 64 * 1024,
      ..AnyDbConfig::default()
    };
    let (engine, mut s) = new_engine_session_with(&cfg).await?;
    exec_ok(
      &mut s,
      "create table cp_trg_mix (id int primary key); \
       create table cp_trg_log (kind text); \
       create function cp_trg_mapped() returns trigger language plpgsql as $$ \
       begin insert into cp_trg_log values ('mapped'); return null; end $$; \
       create function cp_trg_extra() returns trigger language plpgsql as $$ \
       begin insert into cp_trg_log values ('extra'); return null; end $$; \
       create trigger cp_trg_mapped_stmt after insert on cp_trg_mix \
       for each statement execute function cp_trg_mapped(); \
       create trigger cp_trg_mapped_row after insert on cp_trg_mix \
       for each row execute function cp_trg_mapped()",
    )
    .await?;
    let table_id = engine
      .tier2
      .trigger_snapshot_li()
      .into_iter()
      .find(|(_, meta)| meta.name.as_str() == "cp_trg_mapped_stmt")
      .map(|(table_id, _)| table_id)
      .ok_or("the mapped trigger must be registered")?;
    let extra = TriggerMeta::new(
      "cp_trg_extra_stmt",
      Timing::After,
      Level::Statement,
      EventSet::INSERT,
      "cp_trg_extra",
    );
    engine
      .tier2
      .register_trigger(table_id, extra)
      .map_err(|err| -> TestError { err.into() })?;
    assert_eq!(
      run_copy_in(&mut s, "copy cp_trg_mix from stdin", b"1\n2\n").await?,
      2
    );
    assert_cell(
      &mut s,
      "select count(*) from cp_trg_log where kind = 'mapped'",
      "3",
    )
    .await?;
    assert_cell(
      &mut s,
      "select count(*) from cp_trg_log where kind = 'extra'",
      "1",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn copy_in_zero_row_fire_statement_trigger_once() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(64 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_zero (id int primary key); \
       create table cp_zero_log (kind text); \
       create function cp_zero_before_fn() returns trigger language plpgsql as $$ \
       begin insert into cp_zero_log values ('before'); return null; end $$; \
       create function cp_zero_after_fn() returns trigger language plpgsql as $$ \
       begin insert into cp_zero_log values ('after'); return null; end $$; \
       create function cp_zero_row_fn() returns trigger language plpgsql as $$ \
       begin insert into cp_zero_log values ('row'); return null; end $$; \
       create trigger cp_zero_before before insert on cp_zero \
       for each statement execute function cp_zero_before_fn(); \
       create trigger cp_zero_after after insert on cp_zero \
       for each statement execute function cp_zero_after_fn(); \
       create trigger cp_zero_row after insert on cp_zero \
       for each row execute function cp_zero_row_fn()",
    )
    .await?;
    exec_ok(&mut s, "copy cp_zero from stdin").await?;
    assert_eq!(finish_copy_in(&mut s).await?, 0);
    assert_cell(
      &mut s,
      "select count(*) from cp_zero_log where kind = 'before'",
      "1",
    )
    .await?;
    assert_cell(
      &mut s,
      "select count(*) from cp_zero_log where kind = 'after'",
      "1",
    )
    .await?;
    assert_cell(
      &mut s,
      "select count(*) from cp_zero_log where kind = 'row'",
      "0",
    )
    .await?;
    assert_cell(&mut s, "select count(*) from cp_zero", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_in_explicit_txn_keeps_preceding_insert_assertion() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(64 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_assert (id int primary key, u text unique)",
    )
    .await?;
    exec_ok(&mut s, "insert into cp_assert values (1, 'a')").await?;
    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "insert into cp_assert values (1, 'a')").await?;
    exec_ok(&mut s, "copy cp_assert from stdin").await?;
    send_copy_in(&mut s, b"2\tb\n3\tc\n").await?;
    assert_eq!(finish_copy_in(&mut s).await?, 2);
    exec_err(&mut s, "commit", "23505").await?;
    assert_cell(&mut s, "select count(*) from cp_assert", "1").await?;
    Ok(())
  })
}

#[test]
fn copy_in_first_single_row_batch_probes_committed_duplicate() -> TestResult {
  run_test(|| async {
    let pad = "d".repeat(2500);
    for (dup_id, dup_u, why) in [(1_i32, "z", "pk"), (7_i32, "a", "unique")] {
      let mut s = new_work_mem_session(4 * 1024).await?;
      exec_ok(
        &mut s,
        "create table cp_first (id int primary key, u text unique, pad text)",
      )
      .await?;
      exec_ok(&mut s, "insert into cp_first values (1, 'a', '')").await?;
      exec_ok(&mut s, "copy cp_first from stdin").await?;
      let payload = format!("{dup_id}\t{dup_u}\t{pad}\n100\tok\t{pad}\n");
      let err = data_or_finish_error(&mut s, payload.as_bytes(), why).await?;
      assert_eq!(err.sqlstate, "23505", "{why}: {err:?}");
      assert_cell(&mut s, "select count(*) from cp_first", "1").await?;
    }
    Ok(())
  })
}

#[test]
fn copy_in_explicit_txn_rejects_insert_and_second_copy_duplicate() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(64 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_cross (id int primary key, u text unique)",
    )
    .await?;
    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "savepoint cross_sp").await?;
    exec_ok(&mut s, "copy cp_cross from stdin").await?;
    send_copy_in(&mut s, b"1\ta\n2\tb\n").await?;
    assert_eq!(finish_copy_in(&mut s).await?, 2);
    exec_err(&mut s, "insert into cp_cross values (1, 'c')", "23505").await?;
    exec_ok(&mut s, "rollback to savepoint cross_sp").await?;
    assert_cell(&mut s, "select count(*) from cp_cross", "0").await?;
    exec_ok(&mut s, "copy cp_cross from stdin").await?;
    send_copy_in(&mut s, b"1\ta\n2\tb\n").await?;
    assert_eq!(finish_copy_in(&mut s).await?, 2);
    exec_ok(&mut s, "copy cp_cross from stdin").await?;
    let err = data_or_finish_error(&mut s, b"1\ta\n", "copy duplicate must fail").await?;
    assert_eq!(err.sqlstate, "23505", "{err:?}");
    exec_ok(&mut s, "rollback to savepoint cross_sp").await?;
    exec_ok(&mut s, "commit").await?;
    assert_cell(&mut s, "select count(*) from cp_cross", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_in_binary_rejects_bit16_and_bit31_critical_flags() -> TestResult {
  run_test(|| async {
    let mut s = new_session().await?;
    exec_ok(&mut s, "create table cp_flags (id int, txt text)").await?;
    for critical_flag in [0x0001_0000_u32, 0x8000_0000_u32] {
      let mut stream = Vec::with_capacity(64);
      stream.extend_from_slice(pg_copy_wire::PG_COPY_SIGNATURE);
      stream.extend_from_slice(&critical_flag.to_be_bytes());
      stream.extend_from_slice(&0_u32.to_be_bytes());
      push_binary_row(&mut stream, 1, Some("bad"));
      pg_copy_wire::BinaryWriter::write_trailer(&mut stream);
      exec_ok(&mut s, "copy cp_flags from stdin (format binary)").await?;
      let err = data_or_finish_error(
        &mut s,
        &stream,
        &format!("critical binary flag {critical_flag:#x} must fail"),
      )
      .await?;
      assert_eq!(err.sqlstate, "22P04", "{err:?}");
    }
    let mut valid = Vec::with_capacity(64);
    pg_copy_wire::BinaryWriter::write_header_with(&mut valid, 0x0000_0001, &[])
      .expect("non-critical binary COPY flag should encode");
    push_binary_row(&mut valid, 7, Some("ok"));
    pg_copy_wire::BinaryWriter::write_trailer(&mut valid);
    exec_ok(&mut s, "copy cp_flags from stdin (format binary)").await?;
    send_copy_in(&mut s, &valid).await?;
    assert_eq!(finish_copy_in(&mut s).await?, 1);
    assert_cell(&mut s, "select count(*) from cp_flags", "1").await?;
    Ok(())
  })
}

#[test]
fn copy_in_binary_rejects_missing_trailer_and_empty_stream() -> TestResult {
  run_test(|| async {
    let mut s = new_session().await?;
    exec_ok(&mut s, "create table cp_bin_eof (id int, txt text)").await?;

    // 1. 0-byte empty binary stream must fail on finish with 22P04.
    exec_ok(&mut s, "copy cp_bin_eof from stdin (format binary)").await?;
    let empty_err = match s
      .copy_in_finish(TimeoutBudget::empty(), &AbortSource::new().token())
      .await
    {
      Ok(cnt) => {
        return Err(format!("0-byte binary COPY must fail, got {cnt} rows").into());
      }
      Err(err) => err,
    };
    assert_eq!(empty_err.sqlstate, "22P04");
    assert_cell(&mut s, "select count(*) from cp_bin_eof", "0").await?;

    // 2. Header-only binary stream without -1 trailer must fail with 22P04.
    exec_ok(&mut s, "copy cp_bin_eof from stdin (format binary)").await?;
    send_copy_in(&mut s, &copy_header()).await?;
    let hdr_err = match s
      .copy_in_finish(TimeoutBudget::empty(), &AbortSource::new().token())
      .await
    {
      Ok(cnt) => {
        return Err(format!("header-only binary COPY must fail, got {cnt} rows").into());
      }
      Err(err) => err,
    };
    assert_eq!(hdr_err.sqlstate, "22P04");
    assert_cell(&mut s, "select count(*) from cp_bin_eof", "0").await?;

    // 3. Header + row without -1 trailer must fail with 22P04 and roll back the batch.
    let mut truncated = copy_header();
    push_binary_row(&mut truncated, 1, Some("missing_trailer"));
    exec_ok(&mut s, "copy cp_bin_eof from stdin (format binary)").await?;
    send_copy_in(&mut s, &truncated).await?;
    let row_err = match s
      .copy_in_finish(TimeoutBudget::empty(), &AbortSource::new().token())
      .await
    {
      Ok(cnt) => {
        return Err(format!("binary COPY missing trailer must fail, got {cnt} rows").into());
      }
      Err(err) => err,
    };
    assert_eq!(row_err.sqlstate, "22P04");
    assert_cell(&mut s, "select count(*) from cp_bin_eof", "0").await?;

    // 4. Same payload with -1 trailer commits cleanly.
    pg_copy_wire::BinaryWriter::write_trailer(&mut truncated);
    exec_ok(&mut s, "copy cp_bin_eof from stdin (format binary)").await?;
    send_copy_in(&mut s, &truncated).await?;
    assert_eq!(finish_copy_in(&mut s).await?, 1);
    assert_cell(&mut s, "select count(*) from cp_bin_eof", "1").await?;
    Ok(())
  })
}

async fn copy_out_binary(session: &mut Session, sql: &str) -> Result<(Vec<u8>, String), TestError> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, budget, &token)
    .await
    .map_err(diag)?;
  let binary = match out.as_slice() {
    [ExecOutput::CopyOut(start)] => start.binary,
    _ => return Err("COPY TO output expected".into()),
  };
  drop(out);
  if !binary {
    return Err("binary COPY output expected".into());
  }
  let mut bytes = Vec::new();
  loop {
    match session.next_copy_out(budget, &token).await.map_err(diag)? {
      CopyOutStep::Chunk(chunk) => bytes.extend_from_slice(&chunk),
      CopyOutStep::Done(tag) => return Ok((bytes, tag)),
    }
  }
}

#[test]
fn copy_out_binary_write_row_with_roundtrips_rows_and_nulls() -> TestResult {
  run_test(|| async {
    let mut s = new_session().await?;
    exec_ok(&mut s, "create table cp_bin_src (id int, txt text)").await?;
    exec_ok(&mut s, "create table cp_bin_dst (id int, txt text)").await?;
    exec_ok(&mut s, "create table cp_bin_empty (id int, txt text)").await?;

    let (empty_bytes, empty_tag) =
      copy_out_binary(&mut s, "copy cp_bin_empty to stdout (format binary)").await?;
    assert_eq!(empty_tag, "COPY 0");
    assert!(empty_bytes.starts_with(pg_copy_wire::PG_COPY_SIGNATURE));
    assert!(empty_bytes.ends_with(&(-1_i16).to_be_bytes()));
    assert_eq!(
      run_copy_in(
        &mut s,
        "copy cp_bin_dst from stdin (format binary)",
        &empty_bytes
      )
      .await?,
      0
    );

    exec_ok(
      &mut s,
      "insert into cp_bin_src values (1, 'alpha'), (2, null), (3, 'gamma')",
    )
    .await?;
    let (wire_bytes, tag) =
      copy_out_binary(&mut s, "copy cp_bin_src to stdout (format binary)").await?;
    assert_eq!(tag, "COPY 3");
    assert!(wire_bytes.starts_with(pg_copy_wire::PG_COPY_SIGNATURE));
    assert!(wire_bytes.ends_with(&(-1_i16).to_be_bytes()));
    assert_eq!(
      run_copy_in(
        &mut s,
        "copy cp_bin_dst from stdin (format binary)",
        &wire_bytes
      )
      .await?,
      3
    );
    assert_eq!(
      query_cell_li(&mut s, "select id, txt from cp_bin_dst order by id").await?,
      vec![
        vec![Some("1".into()), Some("alpha".into())],
        vec![Some("2".into()), None],
        vec![Some("3".into()), Some("gamma".into())],
      ]
    );
    Ok(())
  })
}
