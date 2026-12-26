//! Streaming `COPY TO STDOUT` / `COPY FROM STDIN` regression coverage.
//!
//! The cases cover leaf-partition scans, `TEXT`/RFC 4180 `CSV` encoding and the
//! single-transaction `COPY FROM` path.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{CopyOutStep, ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use worker::{diag, on_worker};

use crate::{support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

/// Opens one session whose `work_mem` bounds the `COPY FROM STDIN` buffer.
async fn new_session_work_mem(
  work_mem: usize,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let cfg = AnyDbConfig {
    work_mem,
    ..AnyDbConfig::default()
  };
  let engine = Rc::new(support::mock_engine(&cfg)?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

async fn run(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

/// Collects every `COPY TO STDOUT` text frame.
async fn copy_out(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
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
  if binary {
    return Err("text COPY output expected".into());
  }
  drop(out);
  let mut frame_li = Vec::new();
  loop {
    match session.next_copy_out(budget, &token).await.map_err(diag)? {
      CopyOutStep::Chunk(chunk) => frame_li.push(String::from_utf8_lossy(&chunk).into_owned()),
      CopyOutStep::Done(tag) => {
        assert_eq!(tag, format!("COPY {}", frame_li.len()));
        break;
      }
    }
  }
  Ok(frame_li)
}

/// Collects every `COPY TO STDOUT` binary frame.
async fn copy_out_binary(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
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
  if !binary {
    return Err("binary COPY output expected".into());
  }
  drop(out);
  let mut stream = Vec::new();
  loop {
    match session.next_copy_out(budget, &token).await.map_err(diag)? {
      CopyOutStep::Chunk(chunk) => stream.extend_from_slice(&chunk),
      CopyOutStep::Done(tag) => {
        assert!(tag.starts_with("COPY "));
        break;
      }
    }
  }
  Ok(stream)
}

#[test]
fn binary_copy_to_emits_one_pgcopy_stream() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_bin (id int, tag text)").await?;
      run(
        &mut session,
        "INSERT INTO cp_bin VALUES (1, 'a'), (2, NULL)",
      )
      .await?;
      let stream = copy_out_binary(&mut session, "COPY cp_bin TO STDOUT (FORMAT binary)").await?;
      assert_eq!(&stream[..11], b"PGCOPY\n\xff\r\n\0");
      assert!(stream.ends_with(&(-1_i16).to_be_bytes()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn partitioned_table_copy_to_text_scans_every_leaf() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(
        &mut session,
        "CREATE TABLE cp_p (id int, tag text) PARTITION BY RANGE (id); \
         CREATE TABLE cp_p_a PARTITION OF cp_p FOR VALUES FROM (0) TO (10); \
         CREATE TABLE cp_p_b PARTITION OF cp_p FOR VALUES FROM (10) TO (20)",
      )
      .await?;
      run(&mut session, "INSERT INTO cp_p VALUES (1, 'a'), (11, 'b')").await?;
      let frame_li = copy_out(&mut session, "COPY cp_p TO STDOUT").await?;
      assert_eq!(frame_li.len(), 2);
      let body = frame_li.concat();
      assert!(body.contains("1\ta\n"));
      assert!(body.contains("11\tb\n"));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_query_to_stdout_streams_the_result() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_q (id int, tag text)").await?;
      run(&mut session, "INSERT INTO cp_q VALUES (1, 'a'), (2, 'b')").await?;
      let frame_li = copy_out(
        &mut session,
        "COPY (SELECT id, tag FROM cp_q ORDER BY id) TO STDOUT",
      )
      .await?;
      assert_eq!(frame_li.concat(), String::from("1\ta\n2\tb\n"));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_to_csv_uses_rfc_4180_quoting() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_csv (id int, tag text)").await?;
      run(
        &mut session,
        "INSERT INTO cp_csv VALUES (1, 'plain'), (2, 'a,b'), (3, 'say \"hi\"'), (4, 'x\ny')",
      )
      .await?;
      let frame_li = copy_out(&mut session, "COPY cp_csv TO STDOUT WITH (FORMAT csv)").await?;
      assert_eq!(frame_li.len(), 4);
      assert!(frame_li.iter().any(|frame| frame == "4,\"x\ny\"\n"));
      let body = frame_li.concat();
      assert!(body.contains("1,plain\n"));
      assert!(body.contains("2,\"a,b\"\n"));
      assert!(body.contains("3,\"say \"\"hi\"\"\"\n"));
      assert!(body.contains("4,\"x\ny\"\n"));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_from_stdin_rolls_back_the_whole_batch() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      run(
        &mut session,
        "CREATE TABLE cp_atomic (id int PRIMARY KEY, v text)",
      )
      .await?;

      session
        .execute_simple(
          "COPY cp_atomic FROM STDIN",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"1\ta\n2\tb\n2\tc\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      let err = session
        .copy_in_finish(budget, &AbortSource::new().token())
        .await
        .expect_err("the duplicate key aborts the whole batch");
      assert_eq!(err.sqlstate, "23505");

      let out = session
        .execute_simple(
          "SELECT count(*) FROM cp_atomic",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][0], Some(b"0".as_slice()));

      session
        .execute_simple(
          "COPY cp_atomic FROM STDIN",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"1\ta\n2\tb\n3\tc\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      assert_eq!(
        session
          .copy_in_finish(budget, &AbortSource::new().token())
          .await
          .map_err(diag)?,
        3
      );
      let out = session
        .execute_simple(
          "SELECT id, v FROM cp_atomic ORDER BY id",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[2][0], Some(b"3".as_slice()));
      assert_eq!(batch.row_li[2][1], Some(b"c".as_slice()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_rejects_multibyte_delimiter_and_unknown_format() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      run(&mut session, "CREATE TABLE cp_delim (id int)").await?;

      let err = session
        .execute_simple(
          "COPY cp_delim FROM STDIN (DELIMITER '中')",
          budget,
          &AbortSource::new().token(),
        )
        .await;
      let err = err.expect_err("a multi-byte delimiter must be rejected");
      assert_eq!(err.sqlstate, "22023");

      let err = session
        .execute_simple(
          "COPY cp_delim FROM STDIN (FORMAT bogus)",
          budget,
          &AbortSource::new().token(),
        )
        .await;
      let err = err.expect_err("an unknown format must be rejected");
      assert_eq!(err.sqlstate, "22023");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// Runs one `COPY FROM STDIN` statement over a fixed payload.
async fn copy_in(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
  payload: &[u8],
) -> Result<u64, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  session
    .execute_simple(sql, budget, &AbortSource::new().token())
    .await
    .map_err(diag)?;
  session
    .copy_in_data(payload, budget, &AbortSource::new().token())
    .await
    .map_err(diag)?;
  session
    .copy_in_finish(budget, &AbortSource::new().token())
    .await
    .map_err(diag)
}

/// Renders every cell of one query as text.
async fn select_row_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<String>>, Box<dyn error::Error>> {
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  let [ExecOutput::RowSet(batch)] = out.as_slice() else {
    return Err("row set expected".into());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell.as_ref().map_or_else(
              || String::from("NULL"),
              |raw| String::from_utf8_lossy(raw).into_owned(),
            )
          })
          .collect()
      })
      .collect(),
  )
}

#[test]
fn copy_from_stdin_honors_a_custom_text_delimiter() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_pipe (id int, tag text)").await?;
      let row_cnt = copy_in(
        &mut session,
        "COPY cp_pipe FROM STDIN (DELIMITER '|')",
        b"1|alpha\n2|beta\n",
      )
      .await?;
      assert_eq!(row_cnt, 2);
      let row_li = select_row_li(&mut session, "SELECT id, tag FROM cp_pipe ORDER BY id").await?;
      assert_eq!(
        row_li,
        vec![
          vec![String::from("1"), String::from("alpha")],
          vec![String::from("2"), String::from("beta")],
        ]
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_from_stdin_honors_a_custom_csv_delimiter() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_scsv (id int, tag text)").await?;
      let row_cnt = copy_in(
        &mut session,
        "COPY cp_scsv FROM STDIN (FORMAT csv, DELIMITER ';')",
        b"1;plain\n2;\"a;b\"\n",
      )
      .await?;
      assert_eq!(row_cnt, 2);
      let row_li = select_row_li(&mut session, "SELECT id, tag FROM cp_scsv ORDER BY id").await?;
      assert_eq!(
        row_li,
        vec![
          vec![String::from("1"), String::from("plain")],
          vec![String::from("2"), String::from("a;b")],
        ]
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_text_decodes_hex_and_octal_escapes() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_esc (v text)").await?;
      // `\x41` and `\101` both encode `A`.
      let row_cnt = copy_in(&mut session, "COPY cp_esc FROM STDIN", b"\\x41\\101\n").await?;
      assert_eq!(row_cnt, 1);
      let row_li = select_row_li(&mut session, "SELECT v FROM cp_esc").await?;
      assert_eq!(row_li, vec![vec![String::from("AA")]]);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_end_marker_stops_current_and_later_chunks() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_stop (v int)").await?;
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      let token = abort.token();
      session
        .execute_simple("COPY cp_stop FROM STDIN", budget, &token)
        .await
        .map_err(diag)?;
      for part in [b"1\n\\".as_slice(), b".\n2\n", b"3\n"] {
        session
          .copy_in_data(part, budget, &token)
          .await
          .map_err(diag)?;
      }
      assert_eq!(
        session.copy_in_finish(budget, &token).await.map_err(diag)?,
        1
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_csv_rejects_malformed_quoted_fields() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      run(&mut session, "CREATE TABLE cp_bad_csv (id int, tag text)").await?;

      session
        .execute_simple(
          "COPY cp_bad_csv FROM STDIN (FORMAT csv)",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"1,\"abc\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      let err = session
        .copy_in_finish(budget, &AbortSource::new().token())
        .await
        .expect_err("an unterminated quoted field is rejected");
      assert_eq!(err.sqlstate, "22P04");

      session
        .execute_simple(
          "COPY cp_bad_csv FROM STDIN (FORMAT csv)",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"1,\"abc\"extra\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      let err = session
        .copy_in_finish(budget, &AbortSource::new().token())
        .await
        .expect_err("data after the closing quote is rejected");
      assert_eq!(err.sqlstate, "22P04");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_in_decoder_rejects_a_stream_over_work_mem() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session_work_mem(4_096).await?;
      let budget = TimeoutBudget::empty();
      run(&mut session, "CREATE TABLE cp_big (v text)").await?;
      session
        .execute_simple(
          "COPY cp_big FROM STDIN",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let mut payload = vec![b'a'; 8_192];
      payload.push(b'\n');
      let err = session
        .copy_in_data(&payload, budget, &AbortSource::new().token())
        .await
        .expect_err("the retained buffer exceeds work_mem");
      assert_eq!(err.sqlstate, "54000");
      // The failed stream is closed and the session still runs statements.
      let row_li = select_row_li(&mut session, "SELECT count(*) FROM cp_big").await?;
      assert_eq!(row_li, vec![vec![String::from("0")]]);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn abandoned_copy_out_stream_is_reaped_by_the_next_statement() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      let token = abort.token();
      run(
        &mut session,
        "CREATE TABLE cp_aband (id int); INSERT INTO cp_aband VALUES (1), (2)",
      )
      .await?;
      let out = session
        .execute_simple(
          "COPY (SELECT id FROM cp_aband ORDER BY id) TO STDOUT",
          budget,
          &token,
        )
        .await
        .map_err(diag)?;
      assert!(matches!(out.as_slice(), [ExecOutput::CopyOut(_)]));
      // The cursor is left unread: the next statement must discard it and its
      // autocommit transaction before running.
      drop(out);
      let row_li = select_row_li(&mut session, "SELECT count(*) FROM cp_aband").await?;
      assert_eq!(row_li, vec![vec![String::from("2")]]);
      let frame_li = copy_out(
        &mut session,
        "COPY (SELECT id FROM cp_aband ORDER BY id) TO STDOUT",
      )
      .await?;
      assert_eq!(frame_li.concat(), String::from("1\n2\n"));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_to_rejects_multibyte_delimiter() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      run(&mut session, "CREATE TABLE cp_delim_to (id int)").await?;
      let err = session
        .execute_simple(
          "COPY cp_delim_to TO STDOUT (DELIMITER '中文')",
          budget,
          &AbortSource::new().token(),
        )
        .await;
      let err = err.expect_err("a multi-byte delimiter must be rejected");
      assert_eq!(err.sqlstate, "22023");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_to_renders_timestamptz_in_the_session_zone() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "SET timezone = 'Asia/Shanghai'").await?;
      let frame_li = copy_out(
        &mut session,
        "COPY (SELECT timestamptz '2024-01-01 00:00:00+00' AS ts) TO STDOUT",
      )
      .await?;
      assert_eq!(frame_li.concat(), "2024-01-01 08:00:00+08\n");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_to_renders_a_timestamptz_array_in_the_session_zone() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "SET timezone = 'Asia/Shanghai'").await?;
      run(&mut session, "CREATE TABLE cp_tz_arr (a timestamptz[])").await?;
      run(
        &mut session,
        "INSERT INTO cp_tz_arr VALUES \
         (ARRAY[timestamptz '2024-01-01 00:00:00+00', timestamptz '2024-01-01 01:00:00+00'])",
      )
      .await?;
      let frame_li = copy_out(&mut session, "COPY cp_tz_arr TO STDOUT").await?;
      assert_eq!(
        frame_li.concat(),
        "{\"2024-01-01 08:00:00+08\",\"2024-01-01 09:00:00+08\"}\n"
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
