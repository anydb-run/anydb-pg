//! View `INSTEAD OF` row-trigger execution.
//!
//! Views are not base tables, so the shared DML operators never see them. This
//! module intercepts a single-table `INSERT`, `UPDATE` or `DELETE` whose target
//! view carries an `INSTEAD OF` row trigger, builds the `OLD`/`NEW` images
//! against the view column shape and drives `TriggerRunner::instead_of_row`.

use core::cell::{Cell, OnceCell};
use std::rc::Rc;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_exec::DataRow;
use anydb_expr::EvalEffect;
use anydb_pg_err::{SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN};
use anydb_pg_parser::{Alias, Expr, ExprAstId, Node, NodeList, Parsed, Stmt, StmtId};
use anydb_pg_proto::{FormatCode, TransactionStatus};
use anydb_plan::ViewMeta;
use anydb_spi_kv::KvStore;
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{Event, Level, RowImage, Timing, TriggerSet};
use hio_sync::{AbortToken, Mutex};

use super::*;
use crate::{
  EmbedSqlSession, engine,
  engine::{
    EmbedCatalog, ObjAclKind, PRIV_DELETE, PRIV_INSERT, PRIV_SELECT, PRIV_UPDATE, ViewEntry,
  },
  pl_host::{EmbedRoutineHost, RoutineTrampoline},
  sql::{
    diag::{internal, store_error_diag},
    exec_bridge::{BridgeCtx, ObjPrivReq, check_obj_priv},
    format::command_tag,
    util::effective_search_path,
  },
  tier2::{AfterTriggerState, InsteadOfRowReq, view_trigger_rel_id},
};

mod exec;
mod priv_check;
mod returning;
mod write;

use priv_check::view_required_priv;
use returning::ReturningPlan;
use write::{view_delete, view_insert, view_update};

/// Execution inputs of one view DML statement.
pub(in crate::sql) struct ViewDmlReq<'a> {
  pub(in crate::sql) parsed: &'a Parsed<'a>,
  pub(in crate::sql) stmt_id: StmtId,
  pub(in crate::sql) sql: &'a str,
  pub(in crate::sql) budget: TimeoutBudget,
  pub(in crate::sql) abort: &'a AbortToken,
  pub(in crate::sql) result_fmt_li: &'a [FormatCode],
}

/// Resolved view target and execution inputs of one view DML statement.
struct ViewDmlRunReq<'a> {
  parsed: &'a Parsed<'a>,
  stmt_id: StmtId,
  sql: &'a str,
  view_meta: &'a ViewMeta,
  meta: TableMeta,
  from_sql: String,
  event: Event,
  required: u16,
  trigger_set: Rc<TriggerSet>,
  returning_li: NodeList,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  result_fmt_li: &'a [FormatCode],
}

/// Shared inputs of one view write handler.
struct ViewWriteCtx<'a, B: KvStore + Clone + 'static> {
  bridge: &'a BridgeCtx<'a, B>,
  catalog: &'a Rc<EmbedCatalog>,
  meta: &'a TableMeta,
  relation_sql: &'a str,
  parsed: &'a Parsed<'a>,
  sql: &'a str,
  trigger_set: &'a TriggerSet,
  host: &'a mut EmbedRoutineHost<B>,
  returning: &'a ReturningPlan,
  out_rows: &'a mut Vec<DataRow>,
  affected: &'a mut usize,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Inputs of one `INSTEAD OF` row trigger invocation.
struct ViewFireReq<'a, B: KvStore + Clone + 'static> {
  bridge: &'a BridgeCtx<'a, B>,
  meta: &'a TableMeta,
  set: &'a TriggerSet,
  event: Event,
  old: Option<&'a RowImage>,
  new: Option<RowImage>,
  host: &'a mut EmbedRoutineHost<B>,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Evaluates a parsed row statement against a view's trigger set.
impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Handles a DML statement whose target is a view with an `INSTEAD OF` row
  /// trigger. Returns `false` so callers fall back to the regular binder path
  /// when the statement does not match that shape.
  pub(in crate::sql) async fn try_exec_view_dml(&mut self, req: ViewDmlReq<'_>) -> PgResult<bool> {
    let ViewDmlReq {
      parsed,
      stmt_id,
      sql,
      budget,
      abort,
      result_fmt_li,
    } = req;
    let (event, relation, alias, returning_li) = match parsed.stmt(stmt_id) {
      Stmt::Insert(insert) => (
        Event::Insert,
        insert.relation,
        insert.alias.as_ref(),
        insert.returning_li,
      ),
      Stmt::Update(update) => (
        Event::Update,
        update.relation,
        update.alias.as_ref(),
        update.returning_li,
      ),
      Stmt::Delete(delete) => (
        Event::Delete,
        delete.relation,
        delete.alias.as_ref(),
        delete.returning_li,
      ),
      _ => return Ok(false),
    };
    let Some(view) = self.resolve_view_target(&parsed.arena, relation, alias) else {
      return Ok(false);
    };
    let required = view_required_priv(parsed, stmt_id, &view.meta, event);
    let rel_id = view_trigger_rel_id(
      engine::OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      view.entry_meta.view_id,
    );
    let Some(trigger_set) = self.engine.tier2.trigger_set(rel_id) else {
      return Ok(false);
    };
    if !trigger_set.mask().has(Timing::InsteadOf, Level::Row, event) {
      return Ok(false);
    }
    let ResolvedView {
      entry_meta,
      meta,
      from_sql,
    } = view;
    self
      .run_view_dml(ViewDmlRunReq {
        parsed,
        stmt_id,
        sql,
        view_meta: &entry_meta,
        meta,
        from_sql,
        event,
        required,
        trigger_set,
        returning_li,
        budget,
        abort,
        result_fmt_li,
      })
      .await?;
    Ok(true)
  }

  async fn run_view_dml(&mut self, req: ViewDmlRunReq<'_>) -> PgResult<()> {
    let ViewDmlRunReq {
      parsed,
      stmt_id,
      sql,
      view_meta,
      meta,
      from_sql,
      event,
      required,
      trigger_set,
      returning_li,
      budget,
      abort,
      result_fmt_li,
    } = req;
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    if self.txn.shared.is_none() {
      self.txn.shared = Some(Rc::new(Mutex::new(
        self
          .begin_txn_with(budget, self.default_isolation_level())
          .await?,
      )));
    }
    let Some(txn_rc) = self.txn.shared.clone() else {
      return Err(internal("transaction was not started"));
    };
    let (overlay_empty, stmt_read_ts) = {
      let mut guard = txn_rc.lock().await;
      guard.set_budget(budget);
      guard.set_lock_wait_ms(self.effective_timeout().lock_ms);
      if explicit {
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
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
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
      txn: Rc::clone(&txn_rc),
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
      gin_pushdown_ok: false,
      catalog: Some(Rc::clone(&catalog)),
      transition_table_map: None,
      after_trigger: Rc::clone(&self.txn.after_trigger),
      guc: &self.guc.map,
      guc_update_li: Rc::clone(&guc_update_li),
      budget,
      lock_timeout_ms: self.effective_timeout().lock_ms,
      abort,
      backend_pid: self.backend_pid(),
      usage_snapshot: OnceCell::new(),
      effect: Rc::clone(&eval_effect),
      stale_schema: Cell::new(false),
      listening_channel_li: self.engine.tier2.listening_channel_li(
        self.env.tier2_id,
        engine::OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
      ),
      tier2_id: self.env.tier2_id,
      trampoline: RoutineTrampoline::default(),
    };
    let Some(mut host) = bridge.routine_host() else {
      return Err(internal("routine host is unavailable"));
    };
    let mut rows: Vec<DataRow> = Vec::new();
    let returning = ReturningPlan::new(parsed, &meta, returning_li);
    let mut affected = 0usize;
    let priv_req = ObjPrivReq {
      kind: ObjAclKind::View,
      obj_id: u64::from(view_meta.view_id),
      schema_id: view_meta.schema_id,
      required,
      name: view_meta.name.as_str(),
      kind_label: "view",
    };
    let priv_check = check_obj_priv(
      self.engine.as_ref(),
      &self.identity.auth,
      Some(catalog.as_ref()),
      &priv_req,
      u32::try_from(self.backend_pid())
        .ok()
        .filter(|pid| *pid != 0),
    );
    let mut write_ctx = ViewWriteCtx {
      bridge: &bridge,
      catalog: &catalog,
      meta: &meta,
      relation_sql: &from_sql,
      parsed,
      sql,
      trigger_set: &trigger_set,
      host: &mut host,
      returning: &returning,
      out_rows: &mut rows,
      affected: &mut affected,
      budget,
      abort,
    };
    let outcome = match priv_check {
      Err(err) => Err(err),
      Ok(()) => match parsed.stmt(stmt_id) {
        Stmt::Insert(insert) => view_insert(&mut write_ctx, insert).await,
        Stmt::Update(update) => view_update(&mut write_ctx, update).await,
        Stmt::Delete(delete) => view_delete(&mut write_ctx, delete).await,
        _ => Ok(()),
      },
    };
    drop(host);
    drop(bridge);
    {
      let mut guard = txn_rc.lock().await;
      guard.end_stmt_snapshot();
    }
    if let Err(err) = outcome {
      if explicit {
        self.txn.state = TransactionStatus::FailedTransaction;
      } else if let Some(txn_rc) = self.txn.shared.take() {
        let mut guard = txn_rc.lock().await;
        let _ = pinned(|| guard.rollback()).await;
        self.release_xact_advisory().await;
        self.gin_discard();
        self.clear_pending_routine();
        self.txn.notify_buf.rollback();
        AfterTriggerState::clear_all(&self.txn.after_trigger).await;
        self.txn.start = None;
        self.txn.state = TransactionStatus::Idle;
      }
      return Err(err);
    }
    if !explicit {
      if self.txn.after_trigger.borrow().has_pending_deferred()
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
      AfterTriggerState::clear_all(&self.txn.after_trigger).await;
      if let Some(txn_rc) = self.txn.shared.take() {
        let dirty = !self.txn.notify_buf.is_empty()
          || !self.txn.gin_pending.borrow().is_empty()
          || !self.txn.hnsw_pending.borrow().is_empty()
          || !self.txn.pending_routine_li.is_empty();
        let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
        if !pristine && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await {
          self.release_xact_advisory().await;
          self.gin_discard();
          self.clear_pending_routine();
          self.txn.notify_buf.rollback();
          return Err(err);
        }
      }
      if self.engine.cluster.advisory.held_cnt() > 0 {
        self.release_xact_advisory().await;
      }
      if !self.txn.notify_buf.is_empty() {
        let committed = self.txn.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          engine::OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          &committed,
        );
      }
    }
    self.output.out_tag = match event {
      Event::Insert => command_tag("INSERT 0", affected),
      Event::Update => command_tag("UPDATE", affected),
      Event::Delete => command_tag("DELETE", affected),
      _ => String::new(),
    };
    if returning.is_empty() {
      self.output.out_row_li.clear();
      self.output.col_tymod_li = None;
      self.output.col_fmt_li.clear();
      return Ok(());
    }
    let (name_li, ty_li, mod_li) = returning.layout(&rows);
    self.encode_flat_row_li(
      &mut rows,
      Rc::new(name_li),
      Rc::new(ty_li),
      Rc::new(mod_li),
      result_fmt_li,
    )
  }

  fn resolve_view_target(
    &self,
    arena: &anydb_pg_parser::AstArena<'_>,
    relation: NodeList,
    alias: Option<&Alias<'_>>,
  ) -> Option<ResolvedView> {
    let parts = node_list_idents(arena, relation)?;
    let lower: Vec<String> = parts.iter().map(|part| part.to_ascii_lowercase()).collect();
    let org_id = engine::OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    let dir = self.engine.catalog.dir.borrow();
    let mut found: Option<(ViewEntry, String)> = None;
    if lower.len() > 1 {
      let schema_name = &lower[lower.len() - 2];
      let name = &lower[lower.len() - 1];
      if let Some(schema) = dir.schema(org_id, db_id, schema_name)
        && let Some(entry) = dir.view_in(org_id, db_id, schema.schema_id, name)
      {
        found = Some((entry.clone(), schema.name.as_str().to_owned()));
      }
    } else if let Some(name) = lower.last() {
      for schema_name in effective_search_path(Some(&self.guc.map)) {
        if let Some(schema) = dir.schema(org_id, db_id, &schema_name)
          && let Some(entry) = dir.view_in(org_id, db_id, schema.schema_id, name)
        {
          found = Some((entry.clone(), schema.name.as_str().to_owned()));
          break;
        }
      }
    }
    drop(dir);
    let (entry, schema_name) = found?;
    if entry.materialized {
      return None;
    }
    let meta = view_table_meta(
      &entry,
      org_id,
      db_id,
      engine::RoleId::new(self.identity.auth.principal_id.get()),
    );
    let query_sql = entry.query_sql.trim().trim_end_matches(';').trim();
    let from_sql = if query_sql.is_empty() || entry.meta.col_li.is_empty() {
      format!(
        "{}.{}",
        anydb_gen::quote_ident::<PgDialect>(&schema_name),
        anydb_gen::quote_ident::<PgDialect>(entry.meta.name.as_str())
      )
    } else {
      // Read rows through the view definition so the internal row fetch does
      // not impose SELECT on every view column.
      let alias_name = alias.map_or_else(|| entry.meta.name.as_str(), |alias| alias.name.as_str());
      let col_sql = entry
        .meta
        .col_li
        .iter()
        .map(|col| anydb_gen::quote_ident::<PgDialect>(col.name.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
      format!(
        "({query_sql}) AS {}({col_sql})",
        anydb_gen::quote_ident::<PgDialect>(alias_name)
      )
    };
    Some(ResolvedView {
      entry_meta: entry.meta.clone(),
      meta,
      from_sql,
    })
  }
}

/// Resolved view metadata paired with its SQL target text.
struct ResolvedView {
  entry_meta: ViewMeta,
  meta: TableMeta,
  from_sql: String,
}

/// Builds a view-shaped table descriptor for row-expression binding.
fn view_table_meta(
  entry: &ViewEntry,
  org_id: OrgId,
  db_id: DatabaseId,
  owner: RoleId,
) -> TableMeta {
  let column_li = entry
    .meta
    .col_li
    .iter()
    .enumerate()
    .map(|(idx, col)| {
      let ty = if col.sql_type == SqlType::Unknown {
        SqlType::Text
      } else {
        col.sql_type
      };
      ColumnMeta::new(
        ColId::new(u32::try_from(idx + 1).unwrap_or(u32::MAX)),
        col.name.as_str(),
        ty,
      )
    })
    .collect();
  TableMeta {
    org_id,
    db_id,
    schema_id: entry.meta.schema_id,
    table_id: TableId::new(u64::from(entry.meta.view_id)),
    name: entry.meta.name.clone(),
    pg_oid: 0,
    phys_table_id: i64::from(entry.meta.view_id),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner,
  }
}

/// Collects identifier parts from a qualified relation list.
fn node_list_idents(arena: &anydb_pg_parser::AstArena<'_>, list: NodeList) -> Option<Vec<String>> {
  let mut out = Vec::new();
  for &id in arena.list_slice(list) {
    let Node::Ident(ident) = arena.node(id) else {
      return None;
    };
    out.push(ident.as_str().to_owned());
  }
  (!out.is_empty()).then_some(out)
}

/// View column ordinal for one column name.
fn column_ordinal(meta: &TableMeta, name: &str) -> PgResult<usize> {
  meta
    .column_li
    .iter()
    .position(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name))
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_COLUMN,
        format!("column \"{name}\" does not exist"),
      )
    })
}

/// Column name of one assignment target expression.
fn assignment_column(parsed: &Parsed<'_>, target: ExprAstId) -> PgResult<String> {
  let Expr::ColumnRef { field_li, .. } = parsed.expr(target) else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "unsupported assignment target",
    ));
  };
  for &id in parsed.arena.list_slice(*field_li).iter().rev() {
    if let Node::Ident(ident) = parsed.arena.node(id) {
      return Ok(ident.as_str().to_owned());
    }
  }
  Err(pg_error(
    SQLSTATE_SYNTAX_ERROR,
    "unsupported assignment target",
  ))
}
