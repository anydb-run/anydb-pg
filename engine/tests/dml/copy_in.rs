//! `COPY FROM STDIN`, `pg_sleep`/`pg_notify` and parameter-cast wire paths.

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::Cell,
  fmt::Write as _,
  future::Future,
};
use std::{
  alloc::System,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Oid, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, CopyOutStep, ExecOutput, FormatCode, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type Session = EmbedSqlSession<ScopedMemKvStore>;
type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

#[derive(Clone, Copy)]
struct AllocTrack {
  enabled: bool,
  live: usize,
  peak: usize,
}

thread_local! {
  static ALLOC_TRACK: Cell<AllocTrack> = const {
    Cell::new(AllocTrack {
      enabled: false,
      live: 0,
      peak: 0,
    })
  };
}

/// Global allocator wrapper recording peak bytes on the tracked test thread.
struct TrackAlloc;

/// Adds one live allocation to the tracked peak.
fn track_add(delta: usize) {
  ALLOC_TRACK
    .try_with(|cell| {
      let mut state = cell.get();
      if state.enabled {
        state.live = state.live.saturating_add(delta);
        state.peak = state.peak.max(state.live);
        cell.set(state);
      }
    })
    .ok();
}

/// Removes one freed allocation from the tracked live bytes.
fn track_sub(delta: usize) {
  ALLOC_TRACK
    .try_with(|cell| {
      let mut state = cell.get();
      if state.enabled {
        state.live = state.live.saturating_sub(delta);
        cell.set(state);
      }
    })
    .ok();
}

// SAFETY: Every operation forwards the caller's layout unchanged to `System`
// and only records the byte delta in thread-local state.
unsafe impl GlobalAlloc for TrackAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: The caller upholds `GlobalAlloc::alloc` for the same layout.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      track_add(layout.size());
    }
    ptr
  }
  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: The caller upholds `GlobalAlloc::alloc_zeroed` for the layout.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      track_add(layout.size());
    }
    ptr
  }
  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    track_sub(layout.size());
    // SAFETY: The caller passes a pointer from this allocator and its layout.
    unsafe { System.dealloc(ptr, layout) };
  }
  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: The caller passes a pointer and layout valid for `realloc`.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      if new_size >= layout.size() {
        track_add(new_size - layout.size());
      } else {
        track_sub(layout.size() - new_size);
      }
    }
    out
  }
}

#[global_allocator]
static GLOBAL_ALLOC: TrackAlloc = TrackAlloc;

fn track_start() {
  ALLOC_TRACK.with(|cell| {
    cell.set(AllocTrack {
      enabled: true,
      live: 0,
      peak: 0,
    });
  });
}

fn track_stop() -> usize {
  ALLOC_TRACK.with(|cell| {
    let state = cell.get();
    cell.set(AllocTrack {
      enabled: false,
      live: 0,
      peak: 0,
    });
    state.peak
  })
}

/// Measured result of one generated COPY stream.
struct MemRun {
  peak: usize,
  batch_cnt: u64,
  max_batch_byte: usize,
  max_batch_row: usize,
  max_staged: usize,
  byte_cnt: usize,
  elapsed: Duration,
}

/// Streams a generated table through COPY and records decoder and heap peaks.
struct MemoryStreamCfg {
  gin: bool,
  trigger: bool,
  work_mem: usize,
  row_cnt: usize,
  tag_len: usize,
  pad_len: usize,
  explicit: bool,
}

async fn run_memory_stream(cfg: MemoryStreamCfg) -> Result<MemRun, TestError> {
  let MemoryStreamCfg {
    gin,
    trigger,
    work_mem,
    row_cnt,
    tag_len,
    pad_len,
    explicit,
  } = cfg;
  let cfg = AnyDbConfig {
    work_mem,
    ..AnyDbConfig::default()
  };
  let mut s = new_engine_session_with(&cfg).await?.1;
  exec_ok(
    &mut s,
    "create table cp_mem (id int primary key, tag text, pad text)",
  )
  .await?;
  if gin {
    exec_ok(
      &mut s,
      "create index cp_mem_gin on cp_mem using gin (to_tsvector('simple', tag))",
    )
    .await
    .map_err(|err| -> TestError { format!("gin setup failed: {err}").into() })?;
  }
  if trigger {
    exec_ok(
      &mut s,
      "create table cp_mem_log (kind text); \
       create function cp_mem_row_trg() returns trigger language plpgsql as $$ \
       begin insert into cp_mem_log values ('row'); return null; end $$; \
       create function cp_mem_stmt_trg() returns trigger language plpgsql as $$ \
       begin insert into cp_mem_log values ('stmt'); return null; end $$; \
       create trigger cp_mem_after_row after insert on cp_mem \
       for each row execute function cp_mem_row_trg(); \
       create trigger cp_mem_after_stmt after insert on cp_mem \
       for each statement execute function cp_mem_stmt_trg()",
    )
    .await
    .map_err(|err| -> TestError { format!("trigger setup failed: {err}").into() })?;
  }
  if explicit {
    exec_ok(&mut s, "begin").await?;
  }
  exec_ok(&mut s, "copy cp_mem from stdin").await?;
  let tail = "x".repeat(tag_len.saturating_sub(10));
  let pad = "p".repeat(pad_len);
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = TimeoutBudget::empty();
  let chunk_row_cnt = 16usize;
  track_start();
  let started = Instant::now();
  let mut byte_cnt = 0_usize;
  let mut start = 0_usize;
  let mut failed = None;
  while start < row_cnt {
    let end = (start.saturating_add(chunk_row_cnt)).min(row_cnt);
    let mut chunk = String::with_capacity((end - start).saturating_mul(tag_len + pad_len + 32));
    for id in start..end {
      writeln!(chunk, "{id}\tw{id:08} {tail}\t{pad}").map_err(|err| err.to_string())?;
    }
    byte_cnt = byte_cnt.saturating_add(chunk.len());
    if let Err(err) = s.copy_in_data(chunk.as_bytes(), budget, &token).await {
      failed = Some(format!(
        "gin={gin} trigger={trigger} chunk {start}..{end}: {}",
        diag(err)
      ));
      break;
    }
    start = end;
  }
  let report = s.copy_in_batch_report();
  let mut count = 0;
  if failed.is_none() {
    match s.copy_in_finish(budget, &token).await {
      Ok(value) => count = value,
      Err(err) => failed = Some(format!("gin={gin} trigger={trigger} finish: {}", diag(err))),
    }
  }
  let elapsed = started.elapsed();
  let peak = track_stop();
  if let Some(err) = failed {
    return Err(err.into());
  }
  assert_eq!(count, row_cnt as u64);
  if explicit {
    assert_cell(&mut s, "select count(*) from cp_mem", &row_cnt.to_string()).await?;
    exec_ok(&mut s, "commit").await?;
  }
  if gin {
    assert_cell(
      &mut s,
      "select count(*) from cp_mem where to_tsvector('simple', tag) @@ to_tsquery('simple', 'w00000001')",
      "1",
    )
    .await?;
  }
  if trigger {
    assert_cell(
      &mut s,
      "select count(*) from cp_mem_log where kind = 'row'",
      &row_cnt.to_string(),
    )
    .await?;
    assert_cell(
      &mut s,
      "select count(*) from cp_mem_log where kind = 'stmt'",
      "1",
    )
    .await?;
  }
  Ok(MemRun {
    peak,
    batch_cnt: report.0,
    max_batch_byte: report.1,
    max_batch_row: report.2,
    max_staged: report.3,
    byte_cnt,
    elapsed,
  })
}

/// Runs one engine scenario directly on the calling test thread.
fn on_worker<F>(f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String>,
{
  f().map_err(|err| -> TestError { err.into() })
}

fn run_test<F, Fut>(make: F) -> TestResult
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = TestResult>,
{
  on_worker(move || {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(make()).map_err(|err| err.to_string())?;
    Ok(())
  })
}

fn diag(error: Box<anydb_base::PgDiag>) -> TestError {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn new_engine_session_with(
  cfg: &AnyDbConfig,
) -> Result<(Rc<support::MockEngine>, Session), TestError> {
  let engine = Rc::new(support::mock_engine(cfg)?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok((Rc::clone(&engine), EmbedSqlSession::new(engine, auth)))
}

async fn new_session() -> Result<Session, TestError> {
  Ok(new_engine_session_with(&AnyDbConfig::default()).await?.1)
}

async fn new_work_mem_session(work_mem: usize) -> Result<Session, TestError> {
  let cfg = AnyDbConfig {
    work_mem,
    ..AnyDbConfig::default()
  };
  Ok(new_engine_session_with(&cfg).await?.1)
}

fn copy_header() -> Vec<u8> {
  let mut buf = Vec::with_capacity(19);
  buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf
}

fn push_binary_row(buf: &mut Vec<u8>, id: i32, value: Option<&str>) {
  buf.extend_from_slice(&2_i16.to_be_bytes());
  buf.extend_from_slice(&4_i32.to_be_bytes());
  buf.extend_from_slice(&id.to_be_bytes());
  match value {
    Some(text) => {
      buf.extend_from_slice(&i32::try_from(text.len()).unwrap().to_be_bytes());
      buf.extend_from_slice(text.as_bytes());
    }
    None => buf.extend_from_slice(&(-1_i32).to_be_bytes()),
  }
}

/// Runs one statement against the mock session.
async fn exec_ok(session: &mut Session, sql: &str) -> TestResult {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

/// Runs one statement expected to fail with `code` and returns its message.
async fn exec_err(session: &mut Session, sql: &str, code: &str) -> Result<String, TestError> {
  let err = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .expect_err(sql);
  assert_eq!(err.sqlstate, code, "{sql}: {err:?}");
  Ok(err.message.to_string())
}

/// Sends one `CopyData` payload to the active `COPY FROM STDIN` stream.
async fn send_copy_in(session: &mut Session, data: &[u8]) -> TestResult {
  session
    .copy_in_data(data, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

/// Ends the active `COPY FROM STDIN` stream and returns its row count.
async fn finish_copy_in(session: &mut Session) -> Result<u64, TestError> {
  session
    .copy_in_finish(TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)
}

/// Runs one in-memory `COPY FROM STDIN` and returns the inserted row count.
async fn run_copy_in(session: &mut Session, sql: &str, payload: &[u8]) -> Result<u64, TestError> {
  exec_ok(session, sql).await?;
  send_copy_in(session, payload).await?;
  finish_copy_in(session).await
}

/// Runs one `COPY TO STDOUT` and returns its frames and completion tag.
async fn copy_out_text(
  session: &mut Session,
  sql: &str,
) -> Result<(Vec<String>, String), TestError> {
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
  if binary {
    return Err("text COPY output expected".into());
  }
  let mut frame_li = Vec::new();
  loop {
    match session.next_copy_out(budget, &token).await.map_err(diag)? {
      CopyOutStep::Chunk(chunk) => {
        frame_li.push(String::from_utf8_lossy(&chunk).into_owned());
      }
      CopyOutStep::Done(tag) => return Ok((frame_li, tag)),
    }
  }
}

/// Renders every cell of one query as optional UTF-8 text.
async fn query_cell_li(
  session: &mut Session,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, TestError> {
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
            cell
              .as_ref()
              .map(|raw| String::from_utf8_lossy(raw).into_owned())
          })
          .collect()
      })
      .collect(),
  )
}
async fn assert_cell(session: &mut Session, sql: &str, expected: &str) -> TestResult {
  assert_eq!(
    query_cell_li(session, sql).await?,
    vec![vec![Some(expected.into())]]
  );
  Ok(())
}

#[path = "../copy_in/case_a.rs"]
mod case_a;
#[path = "../copy_in/case_b.rs"]
mod case_b;
#[path = "../copy_in/case_c.rs"]
mod case_c;
#[cfg(feature = "pgvector")]
#[path = "../copy_in/hnsw_round5.rs"]
mod hnsw_round5;
#[cfg(feature = "pgvector")]
#[path = "../copy_in/probe_kv.rs"]
mod probe_kv;
#[path = "../copy_in/review.rs"]
mod review;
#[path = "../copy_in/round5.rs"]
mod round5;
