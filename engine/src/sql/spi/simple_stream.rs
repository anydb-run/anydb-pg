//! Chunk-streaming execution path for simple-query `SELECT` statements.
//!
//! Small result sets that finish within [`SIMPLE_STREAM_INIT_BYTES`] are
//! finalized before returning any `DataRow` so pre-row error semantics (such as
//! `pg_notify`, `pg_sleep`, GUC writes, deferred triggers and commit failures)
//! remain unchanged. Larger result sets switch to streaming with bounded
//! `O(chunk)` resident memory across `out_flat_buf` and `out_flat_span_li`.

use anydb_kv::KvClient;
use anydb_pg_proto::{DataRowFieldList, SimpleStreamChunk, SimpleStreamStart};

use super::super::{
  exec_bridge::{exec_diag, is_schema_fence_err, plan_uses_ext, pull_portal_fut},
  lock_table::select_has_into,
  output::{OUTPUT_HIGH_WATER_BYTES, shrink_flat_buf, shrink_flat_span_li},
  prelude::*,
  *,
};

/// Internal portal key holding an active simple-query stream.
///
/// A leading NUL byte cannot appear in a PG v3 C-string portal name, so this
/// slot can never collide with any client-visible portal while automatically
/// participating in `can_dehydrate` and `abort_and_rollback` cleanup.
pub(super) const SIMPLE_STREAM_PORTAL: &str = "\0__anydb_simple_stream";

/// Initial buffering threshold before switching a simple query to streaming.
const SIMPLE_STREAM_INIT_BYTES: usize = OUTPUT_HIGH_WATER_BYTES;

/// Target flat-encoded byte budget per streamed simple-query chunk.
const SIMPLE_STREAM_CHUNK_BYTES: usize = OUTPUT_HIGH_WATER_BYTES;

/// Builds borrowed wire rows directly from flat-encoded output buffers.
fn build_flat_row_li<'a>(
  buf: &'a [u8],
  span_li: &[(u32, u32)],
  row_cnt: usize,
  col_cnt: usize,
) -> Vec<DataRowFieldList<'a>> {
  let mut out = Vec::with_capacity(row_cnt);
  for row_idx in 0..row_cnt {
    let base = row_idx.saturating_mul(col_cnt);
    let end = base.saturating_add(col_cnt);
    let Some(row_spans) = span_li.get(base..end) else {
      break;
    };
    let field_li: Vec<Option<&'a [u8]>> = row_spans
      .iter()
      .map(|&(pos, len)| {
        if pos == FLAT_NULL_START {
          None
        } else {
          let start = pos as usize;
          buf.get(start..start.saturating_add(len as usize))
        }
      })
      .collect();
    out.push(Cow::Owned(field_li));
  }
  out
}

/// Builds wire column descriptions from session output metadata.
fn build_col_li<'a>(
  name_li: &'a [String],
  ty_li: &[SqlType],
  tymod_li: &[i32],
  fmt_li: &[FormatCode],
) -> Vec<FieldDescription<'a>> {
  name_li
    .iter()
    .zip(ty_li.iter())
    .enumerate()
    .map(|(i, (name, ty))| {
      let fmt = fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
      FieldDescription::new(name, *ty, fmt)
        .with_type_mod(tymod_li.get(i).copied().unwrap_or(-1))
    })
    .collect()
}

impl<B: KvClient> EmbedSqlSession<B> {
  /// Releases any previously parked simple-query stream without leaking its txn.
  pub(super) async fn reap_simple_stream(&mut self) {
    let Some(mut removed) = self.plan.portal.remove(SIMPLE_STREAM_PORTAL) else {
      return;
    };
    if let Some(stream) = removed.stream.take() {
      let explicit = stream.explicit;
      let budget = stream.budget;
      drop(stream);
      if !explicit && !self.txn.explicit {
        self.discard_idle_txn(budget).await;
      } else if explicit {
        self.txn.state = TransactionStatus::FailedTransaction;
      }
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      Self::finish_execution(&engine, session_pid, budget).await;
    }
    self.reset_output();
  }

  /// Checks whether a cached single-statement plan may stream over the simple wire path.
  fn is_simple_stream_candidate(&self, entry: &CachedPlanEntry) -> bool {
    let plan = &entry.plan;
    if !entry.can_fast_exec
      || entry.col_ty_li.is_empty()
      || plan.stmt_kind() != StmtKind::Select
      || !plan.dml_cte_li.is_empty()
      || !plan.sequence_li.is_empty()
      || matches!(
        plan.node(plan.root()),
        Some(
          PlanNode::Ddl(_)
            | PlanNode::Explain(_)
            | PlanNode::Insert(_)
            | PlanNode::Update(_)
            | PlanNode::Delete(_)
            | PlanNode::Merge(_)
            | PlanNode::Copy(_)
        )
      )
      || plan_uses_ext(&PlanIr::as_ref(plan))
    {
      return false;
    }
    if self.txn.after_trigger.borrow().has_pending_deferred() {
      return false;
    }
    // Keep the zero-transaction PK point-select fast path on `execute_simple`.
    let zero_txn_pk = !self.txn.explicit
      && self.txn.shared.is_none()
      && self.default_isolation_level().is_read_committed()
      && matches!(entry.plan.node(entry.plan.root()), Some(PlanNode::Project { .. }))
      && entry.point_fast.as_ref().is_some_and(|fast| fast.lock.is_none());
    !zero_txn_pk
  }

  /// Pulls chunks until `byte_limit` or EOF, then flat-encodes them into `self.output`.
  async fn fill_simple_flat_chunk(
    &mut self,
    stream: &mut PortalStream<B>,
    byte_limit: usize,
  ) -> PgResult<bool> {
    shrink_flat_buf(&mut self.output.out_flat_buf);
    shrink_flat_span_li(&mut self.output.out_flat_span_li);
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = stream.col_ty_li.len();
    let cancel_tok = self.cancel_token();
    let mut eof = false;
    let mut chunk_li: Vec<DataChunk> = Vec::new();
    let mut est_byte = 0usize;
    let mut pull_err: Option<Box<PgDiag>> = None;
    loop {
      let chunk_res = match &cancel_tok {
        Some(token) => {
          match select(
            pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx),
            token.aborted(),
          )
          .await
          {
            Either::Left(res) => res,
            Either::Right(()) => {
              pull_err = Some(self.remote_cancel_diag());
              break;
            }
          }
        }
        None => pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx).await,
      };
      match chunk_res {
        Ok(Some(chunk)) => {
          if let Err(err) = cpu::checkpoint().map_err(diag::cpu_diag) {
            pull_err = Some(err);
            break;
          }
          let chunk_rows = chunk.row_len();
          if chunk_rows == 0 {
            continue;
          }
          est_byte = est_byte.saturating_add(chunk.byte_len());
          stream.row_cnt = stream.row_cnt.saturating_add(chunk_rows);
          chunk_li.push(chunk);
          if est_byte >= byte_limit {
            break;
          }
        }
        Ok(None) => {
          eof = true;
          break;
        }
        Err(err) => {
          if let anydb_exec::Error::Store(ref store_err) = err
            && is_schema_fence_err(store_err)
          {
            self.txn.stale_schema_hit = true;
          }
          pull_err = Some(exec_diag(err));
          break;
        }
      }
    }
    if let Some(diag) = pull_err {
      return Err(diag);
    }
    self.encode_flat_chunk_li(
      &mut chunk_li,
      Rc::clone(&stream.col_name_li),
      Rc::clone(&stream.col_ty_li),
      Rc::clone(&stream.col_tymod_li),
      &[],
    )?;
    Ok(eof)
  }

  /// Executes a simple query, streaming large read-only `SELECT`s chunk by chunk.
  pub(super) async fn execute_simple_stream_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamStart<'s>> {
    Box::pin(async move {
      self.reap_simple_stream().await;
      if self.txn.state == TransactionStatus::FailedTransaction {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      }
      let stmt_li = split_statement(sql);
      if stmt_li.len() != 1 || self.output.copy_out_stream.is_some() || self.output.copy_in_state.is_some()
      {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      }
      let Some(&first_stmt) = stmt_li.first() else {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      };
      let stripped = strip_comment(first_stmt);
      let text = stripped.trim().trim_end_matches(';').trim();
      if text.is_empty() {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      }
      let Ok(parsed) = parse(text) else {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      };
      let Some(&stmt_id) = parsed.stmt_li.first() else {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      };
      if is_tier2_stmt(&parsed, stmt_id, text)
        || ast_writes(&parsed, stmt_id)
        || select_has_into(&parsed, stmt_id)
        || self.check_read_only_ast(&parsed, stmt_id).is_err()
      {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      }
      let budget = self.statement_budget(timeout);
      self.reap_copy_out(budget).await;
      pinned(|| self.flush_table_lock_releases(budget)).await?;
      if self.txn.state == TransactionStatus::Idle {
        pinned(|| self.release_table_locks_durable(budget)).await?;
      }
      self.sync_plugin_scope();
      if self
        .engine
        .ensure_db_loaded(self.identity.auth.org_id, self.identity.auth.db_id, budget)
        .await
        .is_err()
      {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      }
      let Ok(catalog) = pinned(|| self.catalog_snapshot(budget)).await else {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      };
      let Ok((entry, literal_li)) = self.bind_planned(&catalog, text, &[]) else {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      };
      if !self.is_simple_stream_candidate(&entry) {
        return self
          .execute_simple(sql, timeout, abort)
          .await
          .map(SimpleStreamStart::Buffered);
      }
      self.env.stmt_now_micro = now_us();
      self.drop_copy_meter();
      self.reset_output();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      let meter = self.cpu_meter().await?;
      let prep = self
        .begin_execution(session_pid, text, Self::needs_cluster_view(text), budget)
        .await;
      if let Err(diag) = prep {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, budget).await;
        return self.finish_cpu(&meter, 0, Ok(Err(diag)));
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, budget).await;
        return self.finish_cpu(
          &meter,
          0,
          Ok(Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"))),
        );
      }
      if let Err(diag) =
        pinned(|| self.acquire_statement_table_locks(&parsed, stmt_id, budget)).await
      {
        if self.txn.state == TransactionStatus::InTransaction {
          let _ = pinned(|| self.abort_statement()).await;
        }
        Self::finish_execution(&engine, session_pid, budget).await;
        return self.finish_cpu(&meter, 0, Ok(Err(diag)));
      }
      let param_li = literal_li.unwrap_or_default();
      let stream_res = self
        .open_portal_stream(PlanRunReq {
          sql: text,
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
        .await;
      let mut stream = match stream_res {
        Ok(stream) => stream,
        Err(diag) => {
          let stale = self.take_stale_schema_retry();
          Self::finish_execution(&engine, session_pid, budget).await;
          let _ = self.finish_cpu(&meter, 0, Ok(Ok::<(), Box<PgDiag>>(())));
          if stale {
            return self
              .execute_simple(sql, timeout, abort)
              .await
              .map(SimpleStreamStart::Buffered);
          }
          return Err(diag);
        }
      };
      let eof = match self
        .fill_simple_flat_chunk(&mut stream, SIMPLE_STREAM_INIT_BYTES)
        .await
      {
        Ok(eof) => eof,
        Err(diag) => {
          let explicit = stream.explicit;
          let stale = self.take_stale_schema_retry();
          drop(stream);
          if explicit {
            self.txn.state = TransactionStatus::FailedTransaction;
          } else {
            self.discard_idle_txn(budget).await;
          }
          Self::finish_execution(&engine, session_pid, budget).await;
          let _ = self.finish_cpu(&meter, 0, Ok(Ok::<(), Box<PgDiag>>(())));
          self.reset_output();
          if stale {
            return self
              .execute_simple(sql, timeout, abort)
              .await
              .map(SimpleStreamStart::Buffered);
          }
          return Err(diag);
        }
      };
      if eof {
        let tag = match self.finish_portal_stream(stream).await {
          Ok(tag) => tag,
          Err(diag) => {
            Self::finish_execution(&engine, session_pid, budget).await;
            let _ = self.finish_cpu(&meter, 0, Ok(Ok::<(), Box<PgDiag>>(())));
            self.reset_output();
            return Err(diag);
          }
        };
        Self::finish_execution(&engine, session_pid, budget).await;
        self.finish_cpu(&meter, 0, Ok(Ok::<(), Box<PgDiag>>(())))?;
        self.output.out_tag = tag;
        let out = MultiOut {
          col_name_li: take(&mut self.output.col_name_li),
          col_ty_li: take(&mut self.output.col_ty_li),
          col_tymod_li: take(&mut self.output.col_tymod_li),
          col_fmt_li: take(&mut self.output.col_fmt_li),
          row_li: Vec::new(),
          flat_buf: take(&mut self.output.out_flat_buf),
          flat_span_li: take(&mut self.output.out_flat_span_li),
          flat_row_cnt: take(&mut self.output.out_flat_row_cnt),
          flat_col_cnt: take(&mut self.output.out_flat_col_cnt),
          tag: take(&mut self.output.out_tag),
          copy_out: None,
          copy_in: None,
        };
        self.output.multi_out.clear();
        self.output.multi_out.push(out);
        let rendered = self
          .output
          .multi_out
          .iter()
          .map(|item| item.to_output(0, item.row_cnt(), false))
          .collect();
        return Ok(SimpleStreamStart::Buffered(rendered));
      }
      // Large result set: park the stream and emit the initial buffered chunk.
      let portal = Portal {
        cpu: Some(meter),
        stream: Some(stream),
        ..Default::default()
      };
      self
        .plan
        .portal
        .insert(SIMPLE_STREAM_PORTAL.to_owned(), portal);
      let col_li = build_col_li(
        self.output.col_name_li.as_deref().map_or(&[][..], Vec::as_slice),
        self.output.col_ty_li.as_deref().map_or(&[][..], Vec::as_slice),
        self.output.col_tymod_li.as_deref().map_or(&[][..], Vec::as_slice),
        &self.output.col_fmt_li,
      );
      let first_row_li = build_flat_row_li(
        &self.output.out_flat_buf,
        &self.output.out_flat_span_li,
        self.output.out_flat_row_cnt,
        self.output.out_flat_col_cnt,
      );
      Ok(SimpleStreamStart::Streaming {
        col_li,
        first_row_li,
      })
    })
    .await
  }

  /// Pulls the next bounded chunk from an active simple-query stream.
  pub(super) async fn next_simple_chunk_inner<'s>(
    &'s mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamChunk<'s>> {
    Box::pin(async move {
      let Some(mut portal) = self.plan.portal.remove(SIMPLE_STREAM_PORTAL) else {
        return Ok(SimpleStreamChunk::End {
          row_li: Vec::new(),
          cmd_tag: Cow::Borrowed(""),
        });
      };
      let Some(mut stream) = portal.stream.take() else {
        return Ok(SimpleStreamChunk::End {
          row_li: Vec::new(),
          cmd_tag: Cow::Borrowed(""),
        });
      };
      let budget = self.statement_budget(timeout);
      stream.budget = budget;
      stream.abort = abort.clone();
      stream.exec_ctx.budget = budget;
      stream.exec_ctx.abort = Some(abort.clone());
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      let eof = match self
        .fill_simple_flat_chunk(&mut stream, SIMPLE_STREAM_CHUNK_BYTES)
        .await
      {
        Ok(eof) => eof,
        Err(diag) => {
          let explicit = stream.explicit;
          drop(stream);
          if explicit {
            self.txn.state = TransactionStatus::FailedTransaction;
          } else {
            self.discard_idle_txn(budget).await;
          }
          Self::finish_execution(&engine, session_pid, budget).await;
          if let Some(meter) = portal.cpu.take() {
            let _ = self.finish_cpu(&meter, 0, Ok(Ok::<(), Box<PgDiag>>(())));
          }
          self.reset_output();
          return Err(diag);
        }
      };
      if eof {
        let tag = match self.finish_portal_stream(stream).await {
          Ok(tag) => tag,
          Err(diag) => {
            Self::finish_execution(&engine, session_pid, budget).await;
            if let Some(meter) = portal.cpu.take() {
              let _ = self.finish_cpu(&meter, 0, Ok(Ok::<(), Box<PgDiag>>(())));
            }
            self.reset_output();
            return Err(diag);
          }
        };
        Self::finish_execution(&engine, session_pid, budget).await;
        if let Some(meter) = portal.cpu.take() {
          self.finish_cpu(&meter, 0, Ok(Ok::<(), Box<PgDiag>>(())))?;
        }
        let row_li = build_flat_row_li(
          &self.output.out_flat_buf,
          &self.output.out_flat_span_li,
          self.output.out_flat_row_cnt,
          self.output.out_flat_col_cnt,
        );
        return Ok(SimpleStreamChunk::End {
          row_li,
          cmd_tag: Cow::Owned(tag),
        });
      }
      portal.stream = Some(stream);
      self
        .plan
        .portal
        .insert(SIMPLE_STREAM_PORTAL.to_owned(), portal);
      let row_li = build_flat_row_li(
        &self.output.out_flat_buf,
        &self.output.out_flat_span_li,
        self.output.out_flat_row_cnt,
        self.output.out_flat_col_cnt,
      );
      Ok(SimpleStreamChunk::Rows(row_li))
    })
    .await
  }
}
