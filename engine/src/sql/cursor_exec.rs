//! `DECLARE` / `FETCH` / `MOVE` / `CLOSE` cursor statements.

use anydb_kv_spi::KvStore;
use anydb_pg_parser::{AstArena, CursorDirection, Node, NodeList, Stmt, parse};

use super::*;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Materializes `DECLARE ... CURSOR FOR <query>` into the statement output.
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
    self
      .exec_planned(DispatchReq {
        sql: query,
        budget,
        abort,
        max_row: None,
        param_li: Vec::new(),
        result_fmt_li: &[],
      })
      .await?;
    let col_cnt = self.output.out_flat_col_cnt;
    let cell_li = self
      .output
      .out_flat_span_li
      .iter()
      .map(|&(pos, len)| {
        (pos != FLAT_NULL_START).then(|| {
          let start = pos as usize;
          self.output.out_flat_buf[start..start + len as usize].to_vec()
        })
      })
      .collect();
    let cursor = SqlCursor {
      col_name_li: take(&mut self.output.col_name_li),
      col_ty_li: take(&mut self.output.col_ty_li),
      col_tymod_li: take(&mut self.output.col_tymod_li),
      cell_li,
      col_cnt,
      row_cnt: self.output.out_flat_row_cnt,
      pos: 0,
    };
    // The query result belongs to the cursor, not to the DECLARE response.
    self.reset_output();
    self.plan.cursor.insert(name, cursor);
    self.output.out_tag = String::from("DECLARE CURSOR");
    Ok(())
  }

  /// Serves `FETCH` (or `MOVE`) from one materialized cursor.
  pub(super) fn exec_fetch(&mut self, text: &str, move_only: bool) -> PgResult<()> {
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
    let (col_name_li, col_ty_li, col_tymod_li, row_li, taken) = {
      let Some(cursor) = self.plan.cursor.get_mut(&name) else {
        return Err(pg_error(
          SQLSTATE_INVALID_CURSOR_NAME,
          format!("cursor \"{name}\" does not exist"),
        ));
      };
      let (start, end) = cursor.range_of(dir);
      let row_li = if move_only || cursor.col_cnt == 0 {
        Vec::new()
      } else {
        (start..end)
          .map(|row| {
            let base = row * cursor.col_cnt;
            cursor.cell_li[base..base + cursor.col_cnt].to_vec()
          })
          .collect()
      };
      (
        cursor.col_name_li.clone(),
        cursor.col_ty_li.clone(),
        cursor.col_tymod_li.clone(),
        row_li,
        end - start,
      )
    };
    if !move_only {
      let col_cnt = col_ty_li.as_deref().map_or(0, Vec::len);
      self.output.col_name_li = col_name_li;
      self.output.col_ty_li = col_ty_li;
      self.output.col_tymod_li = col_tymod_li;
      self.output.col_fmt_li = vec![FormatCode::Text; col_cnt];
      self.output.out_row_li = row_li;
    }
    let verb = if move_only { "MOVE" } else { "FETCH" };
    self.output.out_tag = format!("{verb} {taken}");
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
