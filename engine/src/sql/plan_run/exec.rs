//! Slow-path physical execution, point-update dispatch, and output column resolution.

use core::cell::Cell;

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_spi_type::TableId;

use super::{
  super::{prelude::*, *},
  budget::{delay_abortable, run_with_budget},
};
use crate::{engine::OrgId, pl_host::RoutineTrampoline};

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  pub(super) async fn run_plan_point_update(
    &mut self,
    req: PlanRunReq<'_>,
    fast: Rc<PointUpdateFastPlan>,
    in_txn: bool,
  ) -> PgResult<()> {
    diag::check_deadline(req.budget)?;
    let fence_li = plan_schema_fence_li(&req.plan, req.catalog.as_ref());
    let fence_armed = self.should_arm_fence(in_txn, &fence_li);
    let time_zone = fast.needs_effect.then(|| self.effective_time_zone());
    let stale_schema = Cell::new(false);
    let exec = fast.execute_autocommit(
      AutocommitSelectCtx {
        engine: &self.engine,
        time_zone: time_zone.as_deref().unwrap_or(""),
      },
      (
        &self.identity.auth,
        req.catalog.as_ref(),
        req.abort,
        &stale_schema,
      ),
      (
        self.env.stmt_now_micro,
        req.budget,
        self.effective_timeout().lock_ms,
        self.backend_pid(),
      ),
      (
        &req.plan,
        &req.param_li,
        FastFence {
          fence: fence_li.first().copied(),
          armed: fence_armed,
        },
      ),
    );
    let outcome = run_with_budget(req.budget, exec).await;
    if stale_schema.get() {
      self.txn.stale_schema_hit = true;
    }
    match outcome {
      Ok(Some(out)) => {
        self.env.metric.record_request();
        self.output.out_row_li.clear();
        self.output.col_tymod_li = None;
        self.output.col_fmt_li.clear();
        self.output.out_tag = command_tag("UPDATE", out.affected_cnt);
        return Ok(());
      }
      Ok(None) => {}
      Err(diag) => {
        if in_txn {
          self.txn.state = TransactionStatus::FailedTransaction;
        }
        return Err(diag);
      }
    }
    self.run_plan_slow(req, fence_li, fence_armed).await
  }

  pub(super) async fn run_plan_slow(
    &mut self,
    req: PlanRunReq<'_>,
    fence_li: Vec<SchemaFence>,
    fence_armed: bool,
  ) -> PgResult<()> {
    let (name_li, col_ty_li, col_tymod_li) = resolve_output_cols(&req);
    let PlanRunReq {
      sql: _sql,
      plan,
      point_fast,
      point_update,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
      catalog,
      ..
    } = req;
    let stmt_kind = plan.stmt_kind();
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    let stream_owns_txn = self.txn.state == TransactionStatus::Idle;
    let schema_fence = fence_li.first().copied();
    let fresh_txn = self.txn.shared.is_none();
    if fresh_txn {
      self.txn.shared = Some(Rc::new(Mutex::new(
        self
          .begin_txn_with(budget, self.default_isolation_level())
          .await?,
      )));
    }
    let Some(txn_rc) = self.txn.shared.clone() else {
      return Err(internal("transaction was not started"));
    };
    let txn_rc_end = Rc::clone(&txn_rc);
    let (overlay_empty, stmt_read_ts) = {
      let mut guard = txn_rc.lock().await;
      guard.set_budget(budget);
      guard.set_lock_wait_ms(self.effective_timeout().lock_ms);
      if fence_armed {
        for fence in &fence_li {
          if fence.table_id.get() > TableId::STATIC_MAX {
            guard.set_schema_fence(*fence);
          }
        }
      }
      // One statement reads one snapshot. A freshly opened transaction or
      // autocommit statement reuses the timestamp just opened, while a later
      // statement in an explicit transaction refreshes to the latest commit.
      if explicit && !fresh_txn {
        guard
          .begin_stmt_snapshot()
          .await
          .map_err(store_error_diag)?;
      } else {
        guard.pin_autocommit_snapshot().map_err(store_error_diag)?;
      }
      (
        guard.overlay().is_none_or(|overlay| overlay.is_empty()),
        guard.stmt_read_ts(),
      )
    };
    // GIN entries are published at commit only. A multi-statement
    // transaction has no index view of its own writes, and a snapshot older
    // than the newest applied commit cannot trust the candidate set.
    let gin_pushdown_ok = !explicit && self.engine.tier2.gin_snapshot_ready(stmt_read_ts);
    let backend_pid = self.backend_pid();
    let eval_effect = Rc::new(RefCell::new(EvalEffect::default()));
    eval_effect
      .borrow_mut()
      .set_time_zone_name(&self.effective_time_zone());
    let guc_update_li = Rc::new(RefCell::new(Vec::new()));
    let bridge = BridgeCtx {
      engine: self.engine.as_ref(),
      engine_rc: Rc::clone(&self.engine),
      auth: &self.identity.auth,
      auth_clone: self.identity.auth.clone(),
      login_role_name: self.identity.login_auth.principal_name.as_ref(),
      bypass_rls: self.identity.bypass_rls,
      txn: txn_rc,
      static_rel_txn: Some(Rc::clone(&self.txn.static_rel_txn)),
      overlay_empty,
      explicit_txn: explicit,
      txn_start_ts: stmt_read_ts,
      stmt_now_micro: self.env.stmt_now_micro,
      gin_pending: Rc::clone(&self.txn.gin_pending),
      hnsw_pending: Rc::clone(&self.txn.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.txn.fk_ref_cache),
      index_undo_li: Rc::clone(&self.txn.index_undo_li),
      sequence: Rc::clone(&self.sequence),
      gin_pushdown_ok,
      catalog: Some(Rc::clone(&catalog)),
      transition_table_map: None,
      after_trigger: Rc::clone(&self.txn.after_trigger),
      guc: &self.guc.map,
      guc_update_li: Rc::clone(&guc_update_li),
      budget,
      lock_timeout_ms: self.effective_timeout().lock_ms,
      abort,
      backend_pid,
      usage_snapshot: OnceCell::new(),
      effect: Rc::clone(&eval_effect),
      stale_schema: Cell::new(false),
      listening_channel_li: self.engine.tier2.listening_channel_li(
        self.env.tier2_id,
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
      ),
      tier2_id: self.env.tier2_id,
      trampoline: RoutineTrampoline::default(),
    };

    let root = plan.root();
    let defer_autoid = self.guc.defer_autoid;
    // Set when the point-update fast path already committed the autocommit
    // transaction, so the generic commit below must not run again.
    let fast_committed = Cell::new(false);
    let flat_encoded = Cell::new(false);
    let time_zone_spec = TimeZoneSpec::parse(&self.effective_time_zone());
    let flat_fmt_li = resolve_col_fmt_li(&col_ty_li, result_fmt_li);
    let mut flat_buf = take(&mut self.output.out_flat_buf);
    let mut flat_span_li = take(&mut self.output.out_flat_span_li);
    let exec_fut = async {
      match plan.node(root) {
        Some(PlanNode::Ddl(_)) => Ok((Vec::new(), 0usize, String::new(), 0u64, None, None, None)),
        Some(PlanNode::Explain(node)) => {
          let text = pinned(|| {
            execute_explain(
              &bridge,
              &plan,
              &node.option_li,
              node.input,
              param_li.clone(),
            )
          })
          .await?;
          let text = PointSelectFastPlan::annotate_explain(
            &bridge,
            &plan,
            &node.option_li,
            node.input,
            &param_li,
            text,
          );
          Ok((
            Vec::new(),
            0usize,
            String::from("EXPLAIN"),
            0u64,
            Some(text),
            None,
            None,
          ))
        }
        Some(PlanNode::Update(_)) => {
          // An implicit extended-query pipeline sets `state = InTransaction`
          // via `begin_simple_batch` while keeping `self.txn.explicit == false`.
          // Only an explicit `BEGIN` block or a pipeline that already opened
          // a transaction must lock rows and defer commit to `Sync`.
          let locked_update =
            self.txn.explicit || (self.txn.state == TransactionStatus::InTransaction && !fresh_txn);
          let fast_out = match point_update.as_ref() {
            Some(fast) => {
              execute_point_update_fast(
                &bridge,
                fast,
                &plan,
                &param_li,
                locked_update,
                FastFence {
                  fence: schema_fence,
                  armed: fence_armed,
                },
              )
              .await?
            }
            None => None,
          };
          match fast_out {
            Some(out) => {
              fast_committed.set(out.committed);
              Ok((
                Vec::new(),
                out.affected_cnt,
                String::from("UPDATE"),
                0u64,
                None,
                None,
                None,
              ))
            }
            None => {
              let out = pinned(|| run_dml(&bridge, &plan, root, &param_li, defer_autoid)).await?;
              Ok((
                out.row_li,
                out.affected_cnt,
                out.tag,
                out.auto_id_fetch_cnt,
                None,
                out.copy_out,
                out.copy_in,
              ))
            }
          }
        }
        Some(PlanNode::Insert(_))
        | Some(PlanNode::Delete(_))
        | Some(PlanNode::Merge(_))
        | Some(PlanNode::Copy(_)) => {
          let out = pinned(|| run_dml(&bridge, &plan, root, &param_li, defer_autoid)).await?;
          Ok((
            out.row_li,
            out.affected_cnt,
            out.tag,
            out.auto_id_fetch_cnt,
            None,
            out.copy_out,
            out.copy_in,
          ))
        }
        _ => {
          let fast_row_opt = match point_fast.as_ref() {
            Some(fast) => execute_point_select_fast(&bridge, fast, &plan, &param_li).await?,
            None => None,
          };
          if let Some(row_li) = fast_row_opt {
            let cnt = row_li.len();
            Ok((row_li, cnt, String::new(), 0u64, None, None, None))
          } else {
            let mut stream_out = exec_bridge::FlatStreamOut {
              buf: &mut flat_buf,
              span_li: &mut flat_span_li,
              row_cnt: 0,
              col_ty_li: &col_ty_li,
              col_fmt_li: &flat_fmt_li,
              time_zone: time_zone_spec,
            };
            let (row_li, cnt, did_flat) = exec_bridge::execute_select_into_flat_or_rows(
              &bridge,
              &plan,
              param_li,
              stmt_kind,
              &mut stream_out,
            )
            .await?;
            flat_encoded.set(did_flat);
            Ok((row_li, cnt, String::new(), 0u64, None, None, None))
          }
        }
      }
    };

    let outcome = run_with_budget(budget, exec_fut).await;
    // The fast update path reports its own commit fence hit through the
    // bridge; promote it to the session so an autocommit caller can replay.
    if bridge.stale_schema.get() {
      self.txn.stale_schema_hit = true;
    }
    drop(bridge);
    // A `COPY FROM STDIN` statement keeps its snapshot until the stream
    // finishes, so every batch and trigger sees one statement snapshot.
    let keep_stmt_snapshot = outcome.as_ref().is_ok_and(|tuple| tuple.6.is_some());
    if !keep_stmt_snapshot {
      // The statement snapshot ends with the statement, so a later statement
      // of the same explicit transaction pins a fresh one.
      let mut guard = txn_rc_end.lock().await;
      guard.end_stmt_snapshot();
    }
    // Staged `set_config` writes only reach the session when the statement
    // succeeds, so a failed statement leaves no partially applied state.
    let mut guc_write_li = take(&mut *guc_update_li.borrow_mut());
    // Check before staging effects. Never hide a completed fast-path commit.
    let outcome = outcome.and_then(|value| {
      if !fast_committed.get() {
        diag::check_deadline(budget)?;
      }
      Ok(value)
    });

    // `pg_notify` stages in the transaction and `pg_sleep` runs after the
    // rows are materialized, so both stay cancellable and rollback-safe.
    let outcome = match outcome {
      Ok(tuple) => {
        let (staged, sleep_sec) = {
          let effect = eval_effect.borrow();
          (self.stage_eval_notify(&effect), effect.sleep_sec)
        };
        match staged {
          Ok(()) => match delay_abortable(sleep_sec, abort, budget).await {
            Ok(()) => Ok(tuple),
            Err(diag) => Err(diag),
          },
          Err(diag) => Err(diag),
        }
      }
      Err(diag) => Err(diag),
    };

    match outcome {
      Ok((mut row_li, row_cnt, tag, auto_id_fetch_cnt, explain_text, copy_out, copy_in)) => {
        // A `COPY` statement keeps its transaction open until its stream is
        // drained, so every frame reads one statement snapshot.
        let streaming_copy = copy_out.is_some() || copy_in.is_some();
        if !explicit {
          // `SET LOCAL` / `set_config(..., true)` is scoped to the statement
          // transaction, which ends here, so it must not leak into the
          // session. Session-level writes are applied before the commit so a
          // failing role switch aborts the transaction instead of leaving
          // its data committed with a half-applied GUC set.
          guc_write_li.retain(|write| !write.is_local);
          if let Err(err) = self.apply_guc_write_li(guc_write_li, budget).await {
            if let Some(txn_rc) = self.txn.shared.take() {
              let _ = txn_rc.lock().await.rollback().await;
            }
            self.release_xact_advisory().await;
            self.gin_discard();
            self.clear_pending_routine();
            self.txn.notify_buf.rollback();
            self.txn.start = None;
            self.txn.state = TransactionStatus::Idle;
            return Err(err);
          }
          if !streaming_copy
            && !fast_committed.get()
            && self.txn.shared.is_some()
            && self.txn.after_trigger.borrow().has_pending_deferred()
            && let Err(err) = pinned(|| self.flush_deferred_triggers(budget, abort)).await
          {
            if let Some(txn_rc) = self.txn.shared.take() {
              let mut guard = txn_rc.lock().await;
              let _ = pinned(|| guard.rollback()).await;
            }
            self.release_xact_advisory().await;
            self.gin_discard();
            self.clear_pending_routine();
            self.txn.notify_buf.rollback();
            AfterTriggerState::clear_all(&self.txn.after_trigger).await;
            self.txn.start = None;
            self.txn.state = TransactionStatus::Idle;
            return Err(err);
          }
          if !streaming_copy {
            AfterTriggerState::clear_all(&self.txn.after_trigger).await;
          }
          if !streaming_copy && let Some(txn_rc) = self.txn.shared.take() {
            // A read-only autocommit statement has no storage state to
            // finish, so dropping it avoids a commit round-trip that would
            // only roll an empty transaction back. Pending notifications,
            // GIN mutations and routines still need the commit path that
            // persists them. The point-update fast path may already have
            // committed the transaction itself.
            let dirty = !self.txn.notify_buf.is_empty()
              || !self.txn.gin_pending.borrow().is_empty()
              || !self.txn.hnsw_pending.borrow().is_empty()
              || !self.txn.pending_routine_li.is_empty();
            let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
            if !fast_committed.get()
              && !pristine
              && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
            {
              self.release_xact_advisory().await;
              self.gin_discard();
              self.clear_pending_routine();
              self.txn.notify_buf.rollback();
              return Err(err);
            }
            // Only a real commit-time verification renews the lease; the
            // fast path records its own commit and a read-only statement
            // never verified anything.
            if fence_armed && !fast_committed.get() && !pristine {
              for fence in &fence_li {
                self
                  .engine
                  .record_schema_fence_verified(fence, Instant::now());
              }
            }
          }
          if !streaming_copy {
            if self.engine.cluster.advisory.held_cnt() > 0 {
              self.release_xact_advisory().await;
            }
            if !self.txn.notify_buf.is_empty() {
              let committed = self.txn.notify_buf.commit();
              self.engine.tier2.deliver_from(
                u32::try_from(self.backend_pid()).unwrap_or(0),
                OrgId::new(self.identity.auth.tenant_id.get()),
                DatabaseId::new(self.identity.auth.db_id.get()),
                &committed,
              );
            }
          }
        } else {
          // A standalone implicit extended-query point update commits in place;
          // drop the completed handle so `Sync` does not commit it again.
          if fast_committed.get() {
            self.txn.shared = None;
          }
          self.apply_guc_write_li(guc_write_li, budget).await?;
        }
        self.env.metric.record_request();
        self.env.metric.record_auto_id(auto_id_fetch_cnt);
        self.usage.auto_id_fetch_cnt = self
          .usage
          .auto_id_fetch_cnt
          .saturating_add(auto_id_fetch_cnt);
        if let Some(copy) = copy_out {
          self.output.copy_out_stream = Some(copy.stream);
          self.output.out_copy = Some(copy.payload);
          self.output.out_tag = tag;
          diag::check_deadline(budget)?;
          return Ok(());
        }
        if let Some(copy) = copy_in {
          self.output.copy_in_state = Some(CopyInState {
            decoder: copy_stream::CopyInDecoder::new(
              copy.col_ty_li.clone(),
              self.engine.runtime.work_mem,
              stream_owns_txn,
            ),
            payload: copy.clone(),
          });
          self.output.out_copy_in = Some(copy);
          diag::check_deadline(budget)?;
          return Ok(());
        }
        if let Some(text) = explain_text {
          // `FORMAT JSON` / `FORMAT XML` return the whole document in one
          // row; the default text format returns one row per output line.
          let document = text.trim_start();
          let single =
            document.starts_with('[') || document.starts_with('{') || document.starts_with('<');
          self.output.col_name_li = Some(Rc::new(vec![String::from("QUERY PLAN")]));
          self.output.col_ty_li = Some(Rc::new(vec![if document.starts_with('[')
            || document.starts_with('{')
          {
            SqlType::Json
          } else {
            SqlType::Text
          }]));
          self.output.col_tymod_li = Some(Rc::new(vec![-1]));
          self.output.col_fmt_li = vec![FormatCode::Text];
          self.output.out_row_li = if single {
            vec![vec![Some(text.as_bytes().to_vec())]]
          } else {
            text
              .lines()
              .map(|line| vec![Some(line.as_bytes().to_vec())])
              .collect()
          };
          self.output.out_tag = String::from("EXPLAIN");
          return Ok(());
        }
        if stmt_kind == StmtKind::Copy {
          self.output.col_name_li = Some(Rc::new(vec![String::from("COPY")]));
          self.output.col_ty_li = Some(Rc::new(vec![SqlType::Text]));
          self.output.col_tymod_li = Some(Rc::new(vec![-1]));
          self.output.col_fmt_li = vec![FormatCode::Text];
          self.output.out_row_li = row_li
            .drain(..)
            .map(|row| row.iter().map(datum_text).collect())
            .collect();
        } else if flat_encoded.get() {
          self.output.col_name_li = Some(name_li);
          self.output.out_flat_buf = flat_buf;
          self.output.out_flat_span_li = flat_span_li;
          self.output.out_flat_row_cnt = row_cnt;
          self.output.out_flat_col_cnt = col_ty_li.len();
          self.output.col_ty_li = Some(col_ty_li);
          self.output.col_tymod_li = Some(col_tymod_li);
          self.output.col_fmt_li = flat_fmt_li;
        } else if !col_ty_li.is_empty() {
          self.encode_flat_row_li(&mut row_li, name_li, col_ty_li, col_tymod_li, result_fmt_li)?;
          diag::check_deadline(budget)?;
        } else {
          self.output.out_row_li.clear();
          self.output.col_tymod_li = None;
          self.output.col_fmt_li.clear();
        }
        self.output.out_tag = match stmt_kind {
          StmtKind::Select => command_tag("SELECT", row_cnt),
          StmtKind::Insert => command_tag("INSERT 0", row_cnt),
          StmtKind::Update => command_tag("UPDATE", row_cnt),
          StmtKind::Delete => command_tag("DELETE", row_cnt),
          StmtKind::Merge => command_tag("MERGE", row_cnt),
          _ => tag,
        };
        if let Some(limit) = max_row {
          self.apply_portal_limit(limit);
        }
        diag::check_deadline(budget)?;
        Ok(())
      }
      Err(diag) => {
        // Keep explicit transactions alive in Failed state so ROLLBACK TO SAVEPOINT works.
        if explicit {
          self.txn.state = TransactionStatus::FailedTransaction;
        } else {
          if let Some(txn_rc) = self.txn.shared.take() {
            let mut guard = txn_rc.lock().await;
            let _ = pinned(|| guard.rollback()).await;
          }
          self.release_xact_advisory().await;
          self.gin_discard();
          self.clear_pending_routine();
          self.txn.notify_buf.rollback();
          AfterTriggerState::clear_all(&self.txn.after_trigger).await;
          self.txn.start = None;
          self.txn.state = TransactionStatus::Idle;
        }
        Err(diag)
      }
    }
  }
}

type OutputCols = (Rc<Vec<String>>, Rc<Vec<SqlType>>, Rc<Vec<i32>>);

pub(super) fn resolve_output_cols(req: &PlanRunReq<'_>) -> OutputCols {
  match (&req.col_name_li, &req.col_ty_li, &req.col_tymod_li) {
    (Some(name_li), Some(ty_li), Some(mod_li)) => {
      (Rc::clone(name_li), Rc::clone(ty_li), Rc::clone(mod_li))
    }
    _ => {
      let output_li = req.plan.output_li();
      let name_li = output_li
        .iter()
        .map(|out| {
          req
            .plan
            .name_li()
            .get(out.name_id as usize)
            .map_or_else(String::new, |name| name.as_str().to_owned())
        })
        .collect();
      let ty_li = output_li.iter().map(|out| out.sql_type).collect();
      let mod_li = output_li.iter().map(|out| out.type_mod).collect();
      (Rc::new(name_li), Rc::new(ty_li), Rc::new(mod_li))
    }
  }
}
