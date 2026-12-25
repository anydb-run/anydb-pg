//! `DECLARE` / `FETCH` / `MOVE` / `CLOSE` cursor statements.

use anydb_pg_parser::{AstArena, CursorDirection, Node, NodeList, Stmt, parse};
use anydb_spi_kv::KvStore;
use anydb_trigger::{SpillHandle, TransitionSpill};

use super::*;
use crate::tier2::HioSpill;

/// SQLSTATE reported when a `NO SCROLL` cursor receives a backward or random fetch.
const SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE: &str = "55000";

/// Maximum rows pulled per bounded streaming step in `MOVE ALL` or `SCROLL` fill.
const CURSOR_BATCH_ROWS: usize = 1024;

/// Header size of one sealed flat scroll segment (`row_cnt`, `span_cnt`, `buf_len`).
const SCROLL_SEG_HEADER_BYTES: usize = 12;

/// Direction and row count of one `FETCH` or `MOVE`.
#[derive(Debug, Clone, Copy)]
enum FetchDir {
  /// One row after the current position.
  Next,
  /// One row before the current position.
  Prior,
  /// First row.
  First,
  /// Last row.
  Last,
  /// Every remaining row.
  All,
  /// `FORWARD [count]`; `None` means one row.
  Forward(Option<usize>),
  /// `BACKWARD [count]`; `None` means one row.
  Backward(Option<usize>),
  /// `ABSOLUTE count`.
  Absolute(i64),
}

impl FetchDir {
  /// Returns whether this direction stays strictly forward from the current position.
  const fn is_forward(self) -> bool {
    matches!(self, Self::Next | Self::All | Self::Forward(_))
  }
}

/// Contiguous flat segment store and `HioSpill` backing for `SCROLL` cursors.
pub(super) struct CursorScrollState {
  /// Disk-backed spill device activated once buffered segments exceed `work_mem`.
  spill: HioSpill,
  /// Resident tail byte budget before sealing a segment to `spill`.
  work_mem: usize,
  /// Sealed spill segments `(start_row, row_cnt, handle)`.
  seg_li: Vec<(usize, usize, SpillHandle)>,
  /// First row index held in `tail_buf` / `tail_span_li`.
  tail_start_row: usize,
  /// Number of rows currently held in the resident tail.
  tail_row_cnt: usize,
  /// Resident contiguous non-null cell bytes.
  tail_buf: Vec<u8>,
  /// Resident cell `(offset, len)` spans (`FLAT_NULL_START` for NULL).
  tail_span_li: Vec<(u32, u32)>,
}

impl CursorScrollState {
  /// Allocates a new scroll buffer bounded by `work_mem`.
  fn new(work_mem: usize) -> Self {
    Self {
      spill: HioSpill::default(),
      work_mem: work_mem.max(1),
      seg_li: Vec::new(),
      tail_start_row: 0,
      tail_row_cnt: 0,
      tail_buf: Vec::new(),
      tail_span_li: Vec::new(),
    }
  }

  /// Current resident byte footprint of the unspilled tail.
  fn tail_bytes(&self) -> usize {
    self.tail_buf.len().saturating_add(
      self
        .tail_span_li
        .len()
        .saturating_mul(size_of::<(u32, u32)>()),
    )
  }

  /// Seals the resident tail into `HioSpill` when non-empty.
  async fn seal_tail(&mut self) -> PgResult<()> {
    if self.tail_row_cnt == 0 {
      return Ok(());
    }
    let row_cnt = u32::try_from(self.tail_row_cnt)
      .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment row count overflow"))?;
    let span_cnt = u32::try_from(self.tail_span_li.len()).map_err(|_| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "cursor segment span count overflow",
      )
    })?;
    let buf_len = u32::try_from(self.tail_buf.len())
      .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment buffer overflow"))?;
    let total_bytes = SCROLL_SEG_HEADER_BYTES
      .saturating_add(self.tail_span_li.len().saturating_mul(8))
      .saturating_add(self.tail_buf.len());
    let mut raw = Vec::with_capacity(total_bytes);
    raw.extend_from_slice(&row_cnt.to_le_bytes());
    raw.extend_from_slice(&span_cnt.to_le_bytes());
    raw.extend_from_slice(&buf_len.to_le_bytes());
    for &(pos, len) in &self.tail_span_li {
      raw.extend_from_slice(&pos.to_le_bytes());
      raw.extend_from_slice(&len.to_le_bytes());
    }
    raw.extend_from_slice(&self.tail_buf);
    let handle = self
      .spill
      .write(raw)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let start_row = self.tail_start_row;
    let sealed_rows = self.tail_row_cnt;
    self.seg_li.push((start_row, sealed_rows, handle));
    self.tail_start_row = start_row.saturating_add(sealed_rows);
    self.tail_row_cnt = 0;
    output::shrink_flat_buf(&mut self.tail_buf);
    output::shrink_flat_span_li(&mut self.tail_span_li);
    Ok(())
  }

  /// Appends one flat output batch from `output`, spilling sealed segments as needed.
  async fn append_batch<B: KvStore + Clone + 'static>(
    &mut self,
    output: &OutputPlane<B>,
    pulled_rows: usize,
  ) -> PgResult<()> {
    if pulled_rows == 0 {
      return Ok(());
    }
    let batch_bytes = output.out_flat_buf.len().saturating_add(
      output
        .out_flat_span_li
        .len()
        .saturating_mul(size_of::<(u32, u32)>()),
    );
    if self.tail_row_cnt > 0 && self.tail_bytes().saturating_add(batch_bytes) > self.work_mem {
      self.seal_tail().await?;
    }
    let base = u32::try_from(self.tail_buf.len())
      .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor buffer offset overflow"))?;
    self.tail_buf.extend_from_slice(&output.out_flat_buf);
    self.tail_span_li.reserve(output.out_flat_span_li.len());
    for &(pos, len) in &output.out_flat_span_li {
      if pos == FLAT_NULL_START {
        self.tail_span_li.push((FLAT_NULL_START, 0));
      } else {
        let rebased = base
          .checked_add(pos)
          .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor span offset overflow"))?;
        self.tail_span_li.push((rebased, len));
      }
    }
    self.tail_row_cnt = self.tail_row_cnt.saturating_add(pulled_rows);
    if self.tail_bytes() >= self.work_mem {
      self.seal_tail().await?;
    }
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Returns the resident memory budget for one scrollable cursor buffer.
  #[inline]
  fn cursor_work_mem(&self) -> usize {
    self.engine.runtime.work_mem.max(1)
  }

  /// Opens `DECLARE ... CURSOR FOR <query>` as a lazy pull stream without scanning rows.
  pub(super) async fn exec_declare(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "syntax error in DECLARE CURSOR",
      ));
    };
    let Stmt::Declare(declare) = parsed.stmt(stmt_id) else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "syntax error in DECLARE CURSOR",
      ));
    };
    if declare.with_hold == Some(true) {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "holdable cursors are not supported",
      ));
    }
    let name = cursor_name(&parsed.arena, declare.name)
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in DECLARE CURSOR"))?;
    let query_span = parsed.stmt(declare.query).span();
    let query = text
      .get(query_span.start() as usize..query_span.end() as usize)
      .map(str::trim)
      .filter(|sql| !sql.is_empty())
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in DECLARE CURSOR"))?;
    if self.txn.state != TransactionStatus::InTransaction {
      return Err(pg_error(
        SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
        "DECLARE CURSOR can only be used in transaction blocks",
      ));
    }
    if self.plan.cursor.contains_key(&name) {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_CURSOR,
        format!("cursor \"{name}\" already exists"),
      ));
    }
    let mut catalog = self.catalog_snapshot(budget).await?;
    let (entry, param_li) = match self.bind_planned(&catalog, query, &[]) {
      Ok((entry, literal_li)) => (entry, literal_li.unwrap_or_default()),
      Err(diag) if self.stale_bind_retry(&diag) => {
        catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
        let (entry, literal_li) = self.bind_planned(&catalog, query, &[])?;
        (entry, literal_li.unwrap_or_default())
      }
      Err(diag) => return Err(diag),
    };
    if entry.plan.stmt_kind() != StmtKind::Select {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "DECLARE CURSOR can only be used with SELECT or VALUES queries",
      ));
    }
    let stream = self
      .open_portal_stream(PlanRunReq {
        sql: query,
        plan: Rc::clone(&entry.plan),
        point_fast: entry.point_fast.clone(),
        point_update: entry.point_update.clone(),
        col_name_li: Some(Rc::clone(&entry.col_name_li)),
        col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
        col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
        budget,
        abort,
        max_row: None,
        param_li,
        result_fmt_li: &[],
        catalog,
      })
      .await?;
    let col_cnt = stream.col_ty_li.len();
    let scroll =
      (declare.scroll == Some(true)).then(|| CursorScrollState::new(self.cursor_work_mem()));
    let cursor = SqlCursor {
      col_name_li: Some(Rc::clone(&stream.col_name_li)),
      col_ty_li: Some(Rc::clone(&stream.col_ty_li)),
      col_tymod_li: Some(Rc::clone(&stream.col_tymod_li)),
      col_cnt,
      scroll_declared: declare.scroll,
      stream: Some(stream),
      scroll,
      row_cnt: 0,
      pos: 0,
    };
    // The query result belongs to the cursor, not to the DECLARE response.
    self.reset_output();
    self.plan.cursor.insert(name, cursor);
    self.output.out_tag = String::from("DECLARE CURSOR");
    Ok(())
  }

  /// Serves `FETCH` (or `MOVE`) lazily from one streaming or scrollable cursor.
  pub(super) async fn exec_fetch(
    &mut self,
    text: &str,
    move_only: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in FETCH"));
    };
    let Stmt::Fetch(fetch) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in FETCH"));
    };
    let name = cursor_name(&parsed.arena, fetch.name)
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in FETCH"))?;
    let dir = fetch_dir_of(fetch.direction);
    let Some(mut cursor) = self.plan.cursor.remove(&name) else {
      return Err(pg_error(
        SQLSTATE_INVALID_CURSOR_NAME,
        format!("cursor \"{name}\" does not exist"),
      ));
    };
    let res = self
      .exec_fetch_cursor(&mut cursor, dir, move_only, budget, abort)
      .await;
    self.plan.cursor.insert(name, cursor);
    res
  }

  /// Executes `FETCH` or `MOVE` against an extracted [`SqlCursor`].
  async fn exec_fetch_cursor(
    &mut self,
    cursor: &mut SqlCursor<B>,
    dir: FetchDir,
    move_only: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if !dir.is_forward() {
      if cursor.scroll_declared == Some(false)
        || (cursor.scroll.is_none() && (cursor.pos > 0 || cursor.row_cnt > 0))
      {
        return Err(pg_error(
          SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
          "cursor can only scan forward",
        ));
      }
      if cursor.scroll.is_none() {
        cursor.scroll = Some(CursorScrollState::new(self.cursor_work_mem()));
      }
    }
    if cursor.scroll.is_some() {
      return self
        .exec_fetch_scroll(cursor, dir, move_only, budget, abort)
        .await;
    }
    self
      .exec_fetch_forward(cursor, dir, move_only, budget, abort)
      .await
  }

  /// Pulls one bounded forward chunk from `cursor.stream` and returns `(pulled, suspended)`.
  async fn pull_cursor_step(
    &mut self,
    cursor: &mut SqlCursor<B>,
    max_row: u32,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<(usize, bool)> {
    let Some(mut stream) = cursor.stream.take() else {
      return Ok((0, false));
    };
    let before = stream.row_cnt;
    let suspended = self
      .pull_portal_stream(
        &mut stream,
        Self::pull_req(max_row, &[], budget, abort, true),
      )
      .await?;
    let pulled = stream.row_cnt.saturating_sub(before);
    cursor.row_cnt = cursor.row_cnt.saturating_add(pulled);
    if suspended {
      cursor.stream = Some(stream);
    } else {
      self.finish_portal_stream(stream).await?;
    }
    Ok((pulled, suspended))
  }

  /// Pulls at most the requested batch directly into session flat output.
  async fn exec_fetch_forward(
    &mut self,
    cursor: &mut SqlCursor<B>,
    dir: FetchDir,
    move_only: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let verb = if move_only { "MOVE" } else { "FETCH" };
    let limit_opt = match dir {
      FetchDir::Next | FetchDir::Forward(None) => Some(1),
      FetchDir::Forward(Some(n)) => Some(n),
      FetchDir::All => None,
      _ => {
        return Err(pg_error(
          SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
          "cursor can only scan forward",
        ));
      }
    };
    if limit_opt == Some(0) || cursor.stream.is_none() {
      if move_only {
        self.reset_output();
      } else {
        self.set_empty_cursor_output(cursor);
      }
      self.output.out_tag = format!("{verb} 0");
      return Ok(());
    }
    if move_only && limit_opt.is_none_or(|limit| limit > CURSOR_BATCH_ROWS) {
      let mut remaining = limit_opt;
      let mut moved = 0usize;
      while cursor.stream.is_some() && remaining != Some(0) {
        let step = remaining
          .map_or(CURSOR_BATCH_ROWS, |rem| rem.min(CURSOR_BATCH_ROWS))
          .max(1);
        let max_row = u32::try_from(step).unwrap_or(CURSOR_BATCH_ROWS as u32);
        let (pulled, suspended) = self
          .pull_cursor_step(cursor, max_row, budget, abort)
          .await?;
        self.reset_output();
        moved = moved.saturating_add(pulled);
        cursor.pos = cursor.pos.saturating_add(pulled);
        if let Some(rem) = remaining.as_mut() {
          *rem = rem.saturating_sub(pulled);
        }
        if !suspended {
          break;
        }
      }
      self.output.out_tag = format!("MOVE {moved}");
      return Ok(());
    }
    let max_row = limit_opt.map_or(0, |n| u32::try_from(n).unwrap_or(0));
    let (taken, _) = self
      .pull_cursor_step(cursor, max_row, budget, abort)
      .await?;
    cursor.pos = cursor.pos.saturating_add(taken);
    if move_only {
      self.reset_output();
    } else if cursor.col_cnt == 0 {
      self.set_empty_cursor_output(cursor);
    }
    self.output.out_tag = format!("{verb} {taken}");
    Ok(())
  }

  /// Ensures buffered scroll segments satisfy `dir` and emits the flat slice.
  async fn exec_fetch_scroll(
    &mut self,
    cursor: &mut SqlCursor<B>,
    dir: FetchDir,
    move_only: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let target_total = scroll_target_rows(cursor.pos, dir);
    while cursor.stream.is_some() && target_total.is_none_or(|target| cursor.row_cnt < target) {
      let step = match target_total {
        Some(target) => target.saturating_sub(cursor.row_cnt).min(CURSOR_BATCH_ROWS),
        None => CURSOR_BATCH_ROWS,
      };
      if step == 0 {
        break;
      }
      let max_row = u32::try_from(step).unwrap_or(CURSOR_BATCH_ROWS as u32);
      let (pulled, suspended) = self
        .pull_cursor_step(cursor, max_row, budget, abort)
        .await?;
      if pulled > 0
        && let Some(scroll) = cursor.scroll.as_mut()
      {
        scroll.append_batch(&self.output, pulled).await?;
      }
      self.reset_output();
      if !suspended {
        break;
      }
    }
    let (start, end) = cursor_range_of(&mut cursor.pos, cursor.row_cnt, dir);
    let taken = end - start;
    if move_only {
      self.reset_output();
    } else if taken == 0 || cursor.col_cnt == 0 {
      self.set_empty_cursor_output(cursor);
      self.output.out_flat_row_cnt = if cursor.col_cnt == 0 { taken } else { 0 };
    } else {
      self.emit_scroll_range(cursor, start, end).await?;
    }
    let verb = if move_only { "MOVE" } else { "FETCH" };
    self.output.out_tag = format!("{verb} {taken}");
    Ok(())
  }

  /// Populates empty cursor output metadata without allocating row vectors.
  fn set_empty_cursor_output(&mut self, cursor: &SqlCursor<B>) {
    self.reset_output();
    self.output.col_name_li = cursor.col_name_li.clone();
    self.output.col_ty_li = cursor.col_ty_li.clone();
    self.output.col_tymod_li = cursor.col_tymod_li.clone();
    self.output.col_fmt_li = vec![FormatCode::Text; cursor.col_cnt];
    self.output.out_flat_col_cnt = cursor.col_cnt;
    self.output.out_flat_row_cnt = 0;
  }

  /// Copies `[start, end)` flat rows from `cursor.scroll` into `self.output`.
  async fn emit_scroll_range(
    &mut self,
    cursor: &SqlCursor<B>,
    start: usize,
    end: usize,
  ) -> PgResult<()> {
    self.set_empty_cursor_output(cursor);
    let Some(scroll) = cursor.scroll.as_ref() else {
      return Ok(());
    };
    let col_cnt = cursor.col_cnt;
    for &(seg_start, seg_rows, handle) in &scroll.seg_li {
      let seg_end = seg_start.saturating_add(seg_rows);
      if seg_end <= start || seg_start >= end {
        continue;
      }
      let ov_start = start.max(seg_start);
      let ov_end = end.min(seg_end);
      let raw = scroll
        .spill
        .read(handle)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let (seg_span_li, seg_buf) = decode_scroll_segment(&raw)?;
      append_flat_row_slice(
        &mut self.output,
        seg_buf,
        &seg_span_li,
        col_cnt,
        ov_start - seg_start,
        ov_end - seg_start,
      )?;
    }
    let tail_end = scroll.tail_start_row.saturating_add(scroll.tail_row_cnt);
    if tail_end > start && scroll.tail_start_row < end {
      let ov_start = start.max(scroll.tail_start_row);
      let ov_end = end.min(tail_end);
      append_flat_row_slice(
        &mut self.output,
        &scroll.tail_buf,
        &scroll.tail_span_li,
        col_cnt,
        ov_start - scroll.tail_start_row,
        ov_end - scroll.tail_start_row,
      )?;
    }
    Ok(())
  }

  /// Closes one cursor or every cursor of the session.
  pub(super) fn exec_close(&mut self, text: &str) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in CLOSE"));
    };
    let Stmt::Close(close) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in CLOSE"));
    };
    match close.name {
      None => self.plan.cursor.clear(),
      Some(name_li) => {
        let name = cursor_name(&parsed.arena, name_li)
          .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "syntax error in CLOSE"))?;
        if self.plan.cursor.remove(&name).is_none() {
          return Err(pg_error(
            SQLSTATE_INVALID_CURSOR_NAME,
            format!("cursor \"{name}\" does not exist"),
          ));
        }
      }
    }
    self.output.out_tag = String::from("CLOSE CURSOR");
    Ok(())
  }
}

/// Reads one little-endian `u32` at `off` from a scroll segment buffer.
fn read_u32_le(raw: &[u8], off: usize) -> PgResult<u32> {
  let bytes: [u8; 4] = raw
    .get(off..off + 4)
    .and_then(|slice| slice.try_into().ok())
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "corrupt cursor scroll segment"))?;
  Ok(u32::from_le_bytes(bytes))
}

type ScrollSegView<'a> = (Vec<(u32, u32)>, &'a [u8]);

/// Decodes one spilled scroll segment into `(span_li, buf)`.
fn decode_scroll_segment(raw: &[u8]) -> PgResult<ScrollSegView<'_>> {
  if raw.len() < SCROLL_SEG_HEADER_BYTES {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor scroll segment header",
    ));
  }
  let _row_cnt = read_u32_le(raw, 0)?;
  let span_cnt = read_u32_le(raw, 4)? as usize;
  let buf_len = read_u32_le(raw, 8)? as usize;
  let span_bytes = span_cnt
    .checked_mul(8)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment size overflow"))?;
  let buf_start = SCROLL_SEG_HEADER_BYTES
    .checked_add(span_bytes)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment offset overflow"))?;
  let buf_end = buf_start
    .checked_add(buf_len)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment offset overflow"))?;
  if buf_end != raw.len() {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor scroll segment payload",
    ));
  }
  let mut span_li = Vec::with_capacity(span_cnt);
  for i in 0..span_cnt {
    let off = SCROLL_SEG_HEADER_BYTES + i * 8;
    span_li.push((read_u32_le(raw, off)?, read_u32_le(raw, off + 4)?));
  }
  Ok((span_li, &raw[buf_start..buf_end]))
}

/// Copies `[local_start, local_end)` flat rows directly into session `out_flat_buf`.
fn append_flat_row_slice<B: KvStore + Clone + 'static>(
  output: &mut OutputPlane<B>,
  src_buf: &[u8],
  src_span_li: &[(u32, u32)],
  col_cnt: usize,
  local_start: usize,
  local_end: usize,
) -> PgResult<()> {
  for row in local_start..local_end {
    let base = row * col_cnt;
    for &(pos, len) in &src_span_li[base..base + col_cnt] {
      if pos == FLAT_NULL_START {
        output.out_flat_span_li.push((FLAT_NULL_START, 0));
      } else {
        let dst_pos = u32::try_from(output.out_flat_buf.len())
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor output buffer overflow"))?;
        let s = pos as usize;
        let e = s.saturating_add(len as usize);
        if e > src_buf.len() {
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            "corrupt cursor flat span bounds",
          ));
        }
        output.out_flat_buf.extend_from_slice(&src_buf[s..e]);
        output.out_flat_span_li.push((dst_pos, len));
      }
    }
    output.out_flat_row_cnt = output.out_flat_row_cnt.saturating_add(1);
  }
  Ok(())
}

/// Returns the minimum buffered row count needed before executing `dir` (`None` = EOF).
fn scroll_target_rows(pos: usize, dir: FetchDir) -> Option<usize> {
  match dir {
    FetchDir::Next | FetchDir::Forward(None) => Some(pos.saturating_add(1)),
    FetchDir::Forward(Some(count)) => Some(pos.saturating_add(count)),
    FetchDir::First => Some(1),
    FetchDir::Prior | FetchDir::Backward(_) => Some(0),
    FetchDir::Absolute(count) => {
      if count == 0 {
        Some(0)
      } else if count > 0 {
        Some(usize::try_from(count).unwrap_or(usize::MAX))
      } else {
        None
      }
    }
    FetchDir::Last | FetchDir::All => None,
  }
}

/// Advances `pos` over `total` materialized rows and returns `[start, end)`.
fn cursor_range_of(pos: &mut usize, total: usize, dir: FetchDir) -> (usize, usize) {
  match dir {
    FetchDir::Next | FetchDir::Forward(None) => {
      let start = (*pos).min(total);
      let end = (start + 1).min(total);
      *pos = end;
      (start, end)
    }
    FetchDir::Prior | FetchDir::Backward(None) => step_back(pos, 1),
    FetchDir::First => {
      if total == 0 {
        *pos = 0;
        (0, 0)
      } else {
        *pos = 1;
        (0, 1)
      }
    }
    FetchDir::Last => {
      if total == 0 {
        (0, 0)
      } else {
        *pos = total;
        (total - 1, total)
      }
    }
    FetchDir::All => {
      let start = (*pos).min(total);
      *pos = total;
      (start, total)
    }
    FetchDir::Forward(Some(count)) => {
      let start = (*pos).min(total);
      let end = start.saturating_add(count).min(total);
      *pos = end;
      (start, end)
    }
    FetchDir::Backward(Some(count)) => step_back(pos, count),
    FetchDir::Absolute(count) => {
      if count == 0 || total == 0 {
        *pos = if count > 0 { total } else { 0 };
        (0, 0)
      } else if count > 0 {
        let idx = usize::try_from(count - 1).unwrap_or(usize::MAX);
        if idx >= total {
          *pos = total;
          (0, 0)
        } else {
          *pos = idx + 1;
          (idx, idx + 1)
        }
      } else {
        let back = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
        if back > total {
          *pos = 0;
          (0, 0)
        } else {
          let idx = total - back;
          *pos = idx + 1;
          (idx, idx + 1)
        }
      }
    }
  }
}

/// Moves `pos` backward by up to `count` rows and returns the crossed slice.
fn step_back(pos: &mut usize, count: usize) -> (usize, usize) {
  let end = *pos;
  let start = end.saturating_sub(count);
  *pos = start;
  (start, end)
}

/// Extracts the cursor identifier from an AST identifier list.
fn cursor_name(arena: &AstArena<'_>, list: NodeList) -> Option<String> {
  let &first = arena.list_slice(list).first()?;
  match arena.node(first) {
    Node::Ident(ident) if !ident.as_str().is_empty() => Some(ident.as_str().to_owned()),
    _ => None,
  }
}

/// Maps a parsed cursor direction into an executor [`FetchDir`].
fn fetch_dir_of(direction: CursorDirection) -> FetchDir {
  match direction {
    CursorDirection::Next => FetchDir::Next,
    CursorDirection::Prior => FetchDir::Prior,
    CursorDirection::First => FetchDir::First,
    CursorDirection::Last => FetchDir::Last,
    CursorDirection::All | CursorDirection::ForwardAll => FetchDir::All,
    CursorDirection::BackwardAll => FetchDir::Backward(Some(usize::MAX)),
    CursorDirection::Absolute(count) => FetchDir::Absolute(count),
    CursorDirection::Forward(None) => FetchDir::Forward(None),
    CursorDirection::Forward(Some(count))
    | CursorDirection::Relative(count)
    | CursorDirection::Count(count) => {
      if count >= 0 {
        FetchDir::Forward(Some(usize::try_from(count).unwrap_or(usize::MAX)))
      } else {
        FetchDir::Backward(Some(
          usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX),
        ))
      }
    }
    CursorDirection::Backward(None) => FetchDir::Backward(None),
    CursorDirection::Backward(Some(count)) => {
      if count >= 0 {
        FetchDir::Backward(Some(usize::try_from(count).unwrap_or(usize::MAX)))
      } else {
        FetchDir::Forward(Some(
          usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX),
        ))
      }
    }
  }
}
