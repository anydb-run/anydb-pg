//! Table-lock resolution, acquisition and `LOCK TABLE` statement execution.

use std::{rc::Rc, time::Duration};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutKind};
use anydb_catalog::{
  LeaseOwnerKind, LockWake, MeshLockWake, TableLockAcquire, TableLockHolderId, TableLockScope,
};
use anydb_ddl::Error as DdlError;
use anydb_kv::KvClient;
use anydb_pg_err::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_parser::{AstArena, Node, NodeId, NodeList, SetExpr, Stmt, StmtId, TableLockMode};
use hio::{Either, select, time::timeout};
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};

use super::{
  super::{
    prelude::*,
    text::{ast_writes, is_ddl_stmt},
    *,
  },
  collect::{LockTargetKind, statement_lock_reqs},
  state::{
    TableLockKey, local_add_mode, local_has_mode, local_record_weak_lock, mode_rank,
    release_acquired_mode,
  },
};
use crate::{
  engine::{
    EmbedCatalog, EngineCtx, OrgCatalog, PRIV_DELETE, PRIV_INSERT, PRIV_SELECT, PRIV_TRUNCATE,
    PRIV_UPDATE,
  },
  sql::exec_bridge::check_one_table_priv,
};

/// Builds the `55P03` diagnostic of an unavailable relation lock.
fn lock_not_available(rel_name: &str) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_LOCK_NOT_AVAILABLE,
    format!("could not obtain lock on relation \"{rel_name}\""),
  )
}

/// Builds the timeout diagnostic of a table-lock wait.
fn lock_timeout_diag(kind: TimeoutKind, rel_name: &str) -> Box<PgDiag> {
  if kind == TimeoutKind::Lock {
    pg_error(
      SQLSTATE_LOCK_NOT_AVAILABLE,
      format!("canceling statement due to lock timeout on relation \"{rel_name}\""),
    )
  } else {
    pg_error(kind.sqlstate(), kind.message())
  }
}

/// Builds the cancel diagnostic of a table-lock wait.
fn lock_cancel_diag() -> Box<PgDiag> {
  pg_error(
    SQLSTATE_QUERY_CANCELED,
    "canceling statement due to user request",
  )
}

/// Arms the per-statement lock deadline when the transaction has none.
fn arm_lock_budget(budget: TimeoutBudget, lock_ms: u64) -> TimeoutBudget {
  if budget.lock_deadline.is_some() || lock_ms == 0 {
    return budget;
  }
  let deadline = Instant::now().checked_add(Duration::from_millis(lock_ms));
  budget.with_lock_deadline(deadline)
}

/// Maximum time one table-lock waiter parks before re-probing storage.
///
/// Re-probing bounds recovery from a missed wake or an expired holder node
/// lease even when `lock_timeout` is unlimited, while a real release still
/// wakes the waiter immediately through the generation-guarded edge.
const TABLE_LOCK_WAIT_SLICE: Duration = Duration::from_millis(250);

/// Waits for a table-lock change, one bounded re-probe slice, or the statement
/// deadline / cancel signal.
async fn wait_for_wake(
  wake: &MeshLockWake,
  epoch: u64,
  budget: TimeoutBudget,
  cancel: Option<&AbortToken>,
  rel_name: &str,
) -> PgResult<()> {
  let slice = budget
    .remaining_dur(Instant::now())
    .map_or(TABLE_LOCK_WAIT_SLICE, |remain| remain.min(TABLE_LOCK_WAIT_SLICE));
  let wait = wake.wait_for_change_since(epoch);
  let timed_out = match (budget.remaining_dur(Instant::now()), cancel) {
    (_, Some(token)) => match select(timeout(slice, wait), token.aborted()).await {
      Either::Left(Ok(_)) => false,
      Either::Left(Err(_)) => true,
      Either::Right(()) => return Err(lock_cancel_diag()),
    },
    (Some(remain), None) => timeout(remain.min(slice), wait).await.is_err(),
    (None, None) => timeout(slice, wait).await.is_err(),
  };
  if !timed_out {
    return Ok(());
  }
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return Err(lock_timeout_diag(kind, rel_name));
  }
  // A bounded slice lets the loop re-probe an expired holder or a missed wake
  // without turning an unlimited lock timeout into a timeout error.
  Ok(())
}

/// Ensures this core has a live node lease before writing durable holder rows.
///
/// Durable table locks use a node-scoped owner, and confirmation rejects a
/// holder whose node lease is missing. A standalone or newly booted core must
/// publish its lease first; otherwise the catalog cancels its own just-written
/// row as owner-gone and returns conflict with no remaining holder to wake it.
async fn ensure_table_lock_lease<B: KvClient>(
  engine: &EngineCtx<B>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if engine.is_node_lease_live() {
    return Ok(());
  }
  engine.sync_worker_lease_from_summary();
  if engine.is_node_lease_live() {
    return Ok(());
  }
  engine
    .publish_worker_snapshot(budget)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  if !engine.is_node_lease_live() {
    return Err(pg_error(
      SQLSTATE_LOCK_NOT_AVAILABLE,
      "node lease unavailable for table lock acquisition",
    ));
  }
  Ok(())
}

/// Parameters of one table lock acquisition.
struct LockAcquireReq<'a> {
  /// Engine address used to isolate per-core local bookkeeping.
  engine_key: usize,
  /// Org owning the relation.
  org_id: u64,
  /// Database owning the relation.
  db_id: u64,
  /// Session identifier owning the lock row.
  session: u64,
  /// Table identifier.
  table_id: u64,
  /// Requested lock mode rank.
  mode: u8,
  /// Whether to fail instead of waiting.
  nowait: bool,
  /// Relation name for diagnostics.
  rel_name: &'a str,
}

/// Acquires one durable table lock, waiting for a release unless `nowait`.
async fn acquire_lock<B: KvClient>(
  engine: &EngineCtx<B>,
  req: LockAcquireReq<'_>,
  budget: TimeoutBudget,
  cancel: Option<&AbortToken>,
) -> PgResult<()> {
  let LockAcquireReq {
    engine_key,
    org_id,
    db_id,
    session,
    table_id,
    mode,
    nowait,
    rel_name,
  } = req;
  let key = (org_id, db_id, table_id);
  let owner = engine.cluster.advisory.owner_id();
  let wake = Rc::clone(&engine.cluster.lock_wake);
  let holder = TableLockHolderId {
    holder_id: session,
    owner_id: owner,
  };
  let scope = TableLockScope {
    org_id,
    db_id,
    table_id,
  };
  let mut attempt = 0_u32;
  loop {
    if cancel.is_some_and(AbortToken::is_aborted) {
      return Err(lock_cancel_diag());
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(lock_timeout_diag(kind, rel_name));
    }
    ensure_table_lock_lease(engine, budget).await?;
    let lock_epoch = wake.epoch();
    let (outcome, epoch) = match engine
      .catalog
      .kv
      .acquire_table_lock_grant_with_owner_kind(scope, holder, LeaseOwnerKind::Node, mode, budget)
      .await
    {
      Ok(grant) => grant,
      Err(err) if err.is_retryable() && attempt < 16 => {
        attempt = attempt.saturating_add(1);
        hio::maybe_yield().await;
        continue;
      }
      Err(err) => return Err(store_diag(err)),
    };
    match outcome {
      TableLockAcquire::Acquired => {
        let already_held = local_has_mode(engine_key, session, key, mode);
        local_add_mode(engine_key, session, key, mode, epoch);
        if mode >= mode_rank(TableLockMode::Share) {
          if let Err(diag) =
            bump_strong_lock_version(engine, org_id, db_id, table_id, budget).await
          {
            if !already_held
              && let Err(release_err) = release_acquired_mode(
                engine.catalog.kv.as_ref(),
                engine_key,
                session,
                owner,
                key,
                mode,
                budget,
              )
              .await
            {
              log::warn!("strong table lock rollback failed: {}", release_err.message);
            }
            wake.signal();
            return Err(diag);
          }
        }
        return Ok(());
      }
      TableLockAcquire::Conflict => {
        if nowait {
          return Err(lock_not_available(rel_name));
        }
        wait_for_wake(&wake, lock_epoch, budget, cancel, rel_name).await?;
      }
    }
  }
}

/// Advances the target table descriptor version and waits for cluster
/// convergence before a strong table lock is granted.
async fn bump_strong_lock_version<B: KvClient>(
  engine: &EngineCtx<B>,
  org_id: u64,
  db_id: u64,
  table_id: u64,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(mut meta) = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(org_id),
      DatabaseId::new(db_id),
      TableId::new(table_id),
    )
    .map(|entry| entry.meta.clone())
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      "table descriptor disappeared while advancing the strong lock version",
    ));
  };
  if meta.temporary {
    return Ok(());
  }
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let mut retried = false;
  let outcome = loop {
    match executor.alter_table(&meta, budget).await {
      Ok(outcome) => break outcome,
      Err(DdlError::InvalidTable(_)) if !retried => {
        retried = true;
        let Some(fresh) = anydb_ddl::load_table(
          &engine.backend,
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          table_id,
          budget,
        )
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            "table descriptor disappeared while advancing the strong lock version",
          ));
        };
        if fresh.phys_table_id != meta.phys_table_id || fresh.scope_id != meta.scope_id {
          return Err(pg_error(
            "40001",
            "strong table lock raced a physical table identity change",
          ));
        }
        meta = fresh;
      }
      Err(err) => return Err(pg_error(err.sqlstate(), err.to_string())),
    }
  };
  if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
    meta.org_id,
    meta.db_id,
    meta.schema_id,
    meta.name.as_str(),
  ) {
    slot.meta = meta.clone();
    slot.meta.table_version = outcome.table_version;
  }
  engine.evict_table_store(&meta);
  engine
    .lease
    .schema_validator
    .apply_invalidation(anydb_catalog::CatalogInvalidation::Table {
      org_id,
      db_id,
      schema_id: meta.schema_id.get(),
      table_id,
      new_epoch: outcome.commit_ts,
    });
  Ok(())
}

/// Checks one autocommit read-only `ACCESS SHARE` request without writing a
/// durable holder row, waiting for conflicting locks unless cancelled or timed out.
async fn check_read_lock_conflict<B: KvClient>(
  engine: &EngineCtx<B>,
  req: LockAcquireReq<'_>,
  budget: TimeoutBudget,
  cancel: Option<&AbortToken>,
) -> PgResult<()> {
  let LockAcquireReq {
    org_id,
    db_id,
    session,
    table_id,
    mode,
    rel_name,
    ..
  } = req;
  let owner = engine.cluster.advisory.owner_id();
  let wake = Rc::clone(&engine.cluster.lock_wake);
  let holder = TableLockHolderId {
    holder_id: session,
    owner_id: owner,
  };
  let scope = TableLockScope {
    org_id,
    db_id,
    table_id,
  };
  let mut attempt = 0_u32;
  loop {
    if cancel.is_some_and(AbortToken::is_aborted) {
      return Err(lock_cancel_diag());
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(lock_timeout_diag(kind, rel_name));
    }
    let lock_epoch = wake.epoch();
    engine.sync_worker_lease_from_summary();
    let outcome = match engine
      .catalog
      .kv
      .check_table_lock_conflict(scope, holder, mode, budget)
      .await
    {
      Ok(outcome) => outcome,
      Err(err) if err.is_retryable() && attempt < 16 => {
        attempt = attempt.saturating_add(1);
        hio::maybe_yield().await;
        continue;
      }
      Err(err) => return Err(store_diag(err)),
    };
    match outcome {
      TableLockAcquire::Acquired => return Ok(()),
      TableLockAcquire::Conflict => {
        wait_for_wake(&wake, lock_epoch, budget, cancel, rel_name).await?;
      }
    }
  }
}

/// Whether `stmt_id` is a `SELECT ... INTO` statement that creates a relation.
pub(in crate::sql) fn select_has_into(parsed: &Parsed<'_>, stmt_id: StmtId) -> bool {
  let Stmt::Select(select) = parsed.stmt(stmt_id) else {
    return false;
  };
  matches!(
    parsed.arena.node(select.body),
    Node::SetExpr(SetExpr::Select(core)) if core.into.is_some()
  )
}

/// Returns whether a relation target was preceded by `ONLY`.
fn lock_target_only(arena: &AstArena<'_>, node_id: NodeId) -> bool {
  match arena.node(node_id) {
    Node::Name { part_li, .. } => arena
      .list_slice(*part_li)
      .last()
      .is_some_and(|&part| matches!(arena.node(part), Node::Star(_))),
    _ => false,
  }
}

/// Splits one relation name AST node into dotted parts.
pub(super) fn lock_parts(arena: &AstArena<'_>, node_id: NodeId) -> Vec<String> {
  match arena.node(node_id) {
    Node::Ident(ident) => vec![ident.as_str().to_owned()],
    Node::Name { part_li, .. }
    | Node::RelationTarget { part_li, .. }
    | Node::RoutineName { part_li, .. } => node_list_parts(arena, *part_li),
    _ => Vec::new(),
  }
}

/// Flattens a relation name node list into dotted parts.
pub(super) fn node_list_parts(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .flat_map(|part| lock_parts(arena, *part))
    .collect()
}

/// Resolves one relation reference against the session search path.
fn resolve_lock_table<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<TableMeta> {
  let Some(name) = parts.last() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing relation name"));
  };
  let dir = engine.catalog.dir.borrow();
  if parts.len() >= 2 {
    let schema_name = parts[parts.len() - 2].as_str();
    if let Some(schema) = dir.schema(auth.org_id, auth.db_id, schema_name)
      && let Some(embed) = dir.table_in(auth.org_id, auth.db_id, schema.schema_id, name)
    {
      return Ok(embed.meta.clone());
    }
  } else {
    for entry in search_li {
      let candidate = if entry == "$user" {
        auth.role_name.as_str()
      } else {
        entry.as_str()
      };
      if let Some(schema) = dir.schema(auth.org_id, auth.db_id, candidate)
        && let Some(embed) = dir.table_in(auth.org_id, auth.db_id, schema.schema_id, name)
      {
        return Ok(embed.meta.clone());
      }
    }
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{name}\" does not exist"),
  ))
}

fn lock_schema_id_li(
  dir: &OrgCatalog,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> Vec<SchemaId> {
  if parts.len() >= 2 {
    let schema_name = parts[parts.len() - 2].as_str();
    return dir
      .schema(auth.org_id, auth.db_id, schema_name)
      .map(|schema| schema.schema_id)
      .into_iter()
      .collect();
  }
  search_li
    .iter()
    .filter_map(|entry| {
      let name = if entry == "$user" {
        auth.role_name.as_str()
      } else {
        entry.as_str()
      };
      dir
        .schema(auth.org_id, auth.db_id, name)
        .map(|s| s.schema_id)
    })
    .collect()
}

fn resolve_materialized_view_table<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<TableMeta> {
  let Some(name) = parts.last() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing relation name"));
  };
  let dir = engine.catalog.dir.borrow();
  let backing = |schema_id: SchemaId| {
    dir
      .view_in(auth.org_id, auth.db_id, schema_id, name)
      .and_then(|entry| entry.backing_table)
      .and_then(|id| dir.table_by_id(auth.org_id, auth.db_id, id))
      .map(|embed| embed.meta.clone())
  };
  for schema_id in lock_schema_id_li(&dir, auth, parts, search_li) {
    if let Some(meta) = backing(schema_id) {
      return Ok(meta);
    }
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{name}\" does not exist"),
  ))
}

fn resolve_index_table_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  parts: &[String],
  search_li: &[String],
) -> PgResult<Vec<TableMeta>> {
  let Some(idx_name) = parts.last() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing index name"));
  };
  let dir = engine.catalog.dir.borrow();
  let matches_index_name = |meta: &TableMeta| {
    meta
      .index_li
      .iter()
      .any(|index| index.name.as_str().eq_ignore_ascii_case(idx_name))
  };
  for schema_id in lock_schema_id_li(&dir, auth, parts, search_li) {
    let mut candidate_li: Vec<TableMeta> = dir
      .table_li(auth.org_id, auth.db_id)
      .filter(|(_, embed)| {
        embed.meta.schema_id == schema_id && matches_index_name(&embed.meta)
      })
      .map(|(_, embed)| embed.meta.clone())
      .collect();
    if candidate_li.is_empty() {
      continue;
    }
    // Prefer a partitioned root and walk up to the topmost matching parent,
    // mirroring DROP INDEX anchor selection before collecting descendants.
    candidate_li.sort_unstable_by_key(|meta| meta.table_id);
    let mut anchor = candidate_li
      .iter()
      .find(|meta| {
        engine
          .tier2
          .is_partitioned(auth.org_id, auth.db_id, meta.table_id)
      })
      .cloned()
      .unwrap_or_else(|| candidate_li[0].clone());
    for _ in 0..64 {
      let Some(parent_id) =
        engine
          .tier2
          .parent_of_child(auth.org_id, auth.db_id, anchor.table_id)
      else {
        break;
      };
      let Some(parent) = dir
        .table_by_id(auth.org_id, auth.db_id, parent_id)
        .map(|embed| embed.meta.clone())
      else {
        break;
      };
      if !matches_index_name(&parent) {
        break;
      }
      if parts.len() >= 2 && parent.schema_id != schema_id {
        break;
      }
      anchor = parent;
    }
    let mut target_index_id_set: HashSet<u64> = HashSet::default();
    for index in &anchor.index_li {
      if index.name.as_str().eq_ignore_ascii_case(idx_name) {
        target_index_id_set.insert(index.index_id.get());
      }
    }
    let mut descendant_table_set: HashSet<u64> = HashSet::default();
    if engine
      .tier2
      .is_partitioned(auth.org_id, auth.db_id, anchor.table_id)
    {
      let mut stack: Vec<u64> = engine
        .tier2
        .partition_child_li(auth.org_id, auth.db_id, anchor.table_id)
        .into_iter()
        .map(|route| route.table_id)
        .collect();
      while let Some(child_id) = stack.pop() {
        if !descendant_table_set.insert(child_id) {
          continue;
        }
        if engine
          .tier2
          .is_partitioned(auth.org_id, auth.db_id, TableId::new(child_id))
        {
          stack.extend(
            engine
              .tier2
              .partition_child_li(auth.org_id, auth.db_id, TableId::new(child_id))
              .into_iter()
              .map(|route| route.table_id),
          );
        }
      }
    }
    let table_li: Vec<TableMeta> = dir
      .table_li(auth.org_id, auth.db_id)
      .filter(|(_, embed)| {
        embed.meta.table_id == anchor.table_id
          || embed
            .meta
            .index_li
            .iter()
            .any(|index| target_index_id_set.contains(&index.index_id.get()))
          || (descendant_table_set.contains(&embed.meta.table_id.get())
            && matches_index_name(&embed.meta))
      })
      .map(|(_, embed)| embed.meta.clone())
      .collect();
    if !table_li.is_empty() {
      return Ok(table_li);
    }
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("index \"{}\" does not exist", parts.join(".")),
  ))
}

/// Checks whether the caller holds any privilege permitting `mode` on `table`.
fn check_lock_privilege<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  mode: TableLockMode,
) -> PgResult<()> {
  let candidates = match mode {
    TableLockMode::AccessShare => &[
      PRIV_UPDATE,
      PRIV_DELETE,
      PRIV_TRUNCATE,
      PRIV_SELECT,
      PRIV_INSERT,
    ][..],
    TableLockMode::RowShare | TableLockMode::RowExclusive => {
      &[PRIV_UPDATE, PRIV_DELETE, PRIV_TRUNCATE, PRIV_INSERT][..]
    }
    _ => &[PRIV_UPDATE, PRIV_DELETE, PRIV_TRUNCATE][..],
  };
  let mut last_err = None;
  for &required in candidates {
    match check_one_table_priv(engine, auth, catalog, table, required) {
      Ok(()) => return Ok(()),
      Err(err) => last_err = Some(err),
    }
  }
  Err(last_err.unwrap_or_else(|| {
    pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for table {}", table.name.as_str()),
    )
  }))
}

impl<B: KvClient> EmbedSqlSession<B> {
  /// Acquires the implicit table locks of one DML or DDL statement.
  pub(in crate::sql) async fn acquire_statement_table_locks(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let mut raw_li = Vec::new();
    statement_lock_reqs(&parsed.arena, stmt_id, &mut raw_li);
    if raw_li.is_empty() {
      return Ok(());
    }
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let mut req_map: HashMap<TableLockKey, (String, u8)> = HashMap::default();
    for (parts, mode, target) in raw_li {
      let resolved = match target {
        LockTargetKind::Relation => {
          resolve_lock_table(&self.engine, &self.identity.auth, &parts, &search_li)
            .map(|meta| vec![meta])
        }
        LockTargetKind::MaterializedView => {
          resolve_materialized_view_table(&self.engine, &self.identity.auth, &parts, &search_li)
            .map(|meta| vec![meta])
        }
        LockTargetKind::Index => {
          resolve_index_table_li(&self.engine, &self.identity.auth, &parts, &search_li)
        }
      };
      let Ok(meta_li) = resolved else {
        continue;
      };
      let bit = 1_u8 << mode_rank(mode);
      for meta in meta_li {
        let key = (
          self.identity.auth.org_id.get(),
          self.identity.auth.db_id.get(),
          meta.table_id.get(),
        );
        let name = meta.name.as_str().to_owned();
        req_map
          .entry(key)
          .and_modify(|(_, held)| *held |= bit)
          .or_insert((name, bit));
      }
    }
    let mut req_li: Vec<(TableLockKey, String, u8)> = req_map
      .into_iter()
      .map(|(key, (name, mask))| (key, name, mask))
      .collect();
    req_li.sort_unstable_by_key(|(key, ..)| *key);
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let cancel = self.cancel_token();
    let lock_ms = self.effective_timeout().lock_ms;
    let budget = arm_lock_budget(budget, lock_ms);
    let access_share_rank = mode_rank(TableLockMode::AccessShare);
    let access_share_mask = 1_u8 << access_share_rank;
    let weak_mode_mask = access_share_mask
      | (1_u8 << mode_rank(TableLockMode::RowShare))
      | (1_u8 << mode_rank(TableLockMode::RowExclusive));
    let autocommit = self.txn.state == TransactionStatus::Idle
      && !self.txn.explicit
      && !select_has_into(parsed, stmt_id)
      && !is_ddl_stmt(parsed.stmt(stmt_id));
    let autocommit_read_only = autocommit && !ast_writes(parsed, stmt_id);
    if autocommit {
      self.engine.sync_worker_lease_from_summary();
    }
    let autocommit_weak_clear = autocommit
      && !req_li.is_empty()
      && req_li
        .iter()
        .all(|((org_id, db_id, table_id), _, mode_mask)| {
          if *mode_mask & !weak_mode_mask != 0 {
            return false;
          }
          let key = (*org_id, *db_id, *table_id);
          let scope = TableLockScope {
            org_id: *org_id,
            db_id: *db_id,
            table_id: *table_id,
          };
          let mut bits = *mode_mask;
          while bits != 0 {
            let rank = bits.trailing_zeros() as u8;
            bits &= bits - 1;
            if local_has_mode(engine_key, session, key, rank) {
              continue;
            }
            if !self
              .engine
              .catalog
              .kv
              .can_skip_durable_weak_table_lock(scope, rank)
            {
              return false;
            }
          }
          true
        });
    if autocommit_weak_clear {
      if cancel.as_ref().is_some_and(AbortToken::is_aborted) {
        return Err(lock_cancel_diag());
      }
      if let Some(kind) = budget.expired_kind(Instant::now())
        && let Some((_, rel_name, _)) = req_li.first()
      {
        return Err(lock_timeout_diag(kind, rel_name));
      }
      for (key, ..) in &req_li {
        local_record_weak_lock(engine_key, session, *key);
      }
      return Ok(());
    }
    for ((org_id, db_id, table_id), name, mut mode_mask) in req_li {
      let key = (org_id, db_id, table_id);
      if autocommit_read_only && mode_mask == access_share_mask {
        if local_has_mode(engine_key, session, key, access_share_rank) {
          continue;
        }
        check_read_lock_conflict(
          self.engine.as_ref(),
          LockAcquireReq {
            engine_key,
            org_id,
            db_id,
            session,
            table_id,
            mode: access_share_rank,
            nowait: false,
            rel_name: &name,
          },
          budget,
          cancel.as_ref(),
        )
        .await?;
        continue;
      }
      while mode_mask != 0 {
        let rank = mode_mask.trailing_zeros() as u8;
        mode_mask &= mode_mask - 1;
        if local_has_mode(engine_key, session, key, rank) {
          continue;
        }
        acquire_lock(
          self.engine.as_ref(),
          LockAcquireReq {
            engine_key,
            org_id,
            db_id,
            session,
            table_id,
            mode: rank,
            nowait: false,
            rel_name: &name,
          },
          budget,
          cancel.as_ref(),
        )
        .await?;
      }
    }
    Ok(())
  }

  /// Executes one `LOCK TABLE` statement inside an explicit transaction.
  pub(in crate::sql) async fn exec_lock_table(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Stmt::Lock(lock) = parsed.stmt(stmt_id) else {
      return Err(internal("statement is not LOCK TABLE"));
    };
    if !self.txn.explicit || self.txn.state != TransactionStatus::InTransaction {
      return Err(no_txn_diag("LOCK TABLE"));
    }
    let mode = lock.mode;
    let nowait = lock.nowait;
    let table_node_li: Vec<NodeId> = parsed.arena.list_slice(lock.table_li).to_vec();
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let mut target_map: HashMap<u64, String> = HashMap::default();
    for node_id in table_node_li {
      let parts = lock_parts(&parsed.arena, node_id);
      let meta = resolve_lock_table(&self.engine, &self.identity.auth, &parts, &search_li)?;
      check_lock_privilege(
        self.engine.as_ref(),
        &self.identity.auth,
        Some(&catalog),
        &meta,
        mode,
      )?;
      let only = lock_target_only(&parsed.arena, node_id);
      let mut queue = vec![(meta.table_id.get(), meta.name.as_str().to_owned())];
      while let Some((table_id, name)) = queue.pop() {
        target_map.entry(table_id).or_insert(name);
        if only {
          continue;
        }
        for route in self.engine.tier2.partition_child_li(
          self.identity.auth.org_id,
          self.identity.auth.db_id,
          TableId::new(table_id),
        ) {
          queue.push((route.table_id, route.child_name));
        }
      }
    }
    // Lock in deterministic table order so a multi-table statement never
    // deadlocks against another one taking the same tables in reverse order.
    let mut target_li: Vec<(u64, String)> = target_map.into_iter().collect();
    target_li.sort_unstable_by_key(|(table_id, _)| *table_id);
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let cancel = self.cancel_token();
    let lock_ms = self.effective_timeout().lock_ms;
    let budget = arm_lock_budget(budget, lock_ms);
    for (table_id, name) in target_li {
      acquire_lock(
        self.engine.as_ref(),
        LockAcquireReq {
          engine_key,
          org_id: self.identity.auth.org_id.get(),
          db_id: self.identity.auth.db_id.get(),
          session,
          table_id,
          mode: mode_rank(mode),
          nowait,
          rel_name: &name,
        },
        budget,
        cancel.as_ref(),
      )
      .await?;
    }
    self.output.out_tag = String::from("LOCK TABLE");
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use anydb_pg_parser::parse;

  use super::*;

  #[test]
  fn drop_index_and_materialized_view_collect_engine_locks() {
    for (sql, kind) in [
      ("DROP INDEX idx", LockTargetKind::Index),
      (
        "DROP MATERIALIZED VIEW mv",
        LockTargetKind::MaterializedView,
      ),
    ] {
      let parsed = parse(sql).expect("parse");
      let mut req_li = Vec::new();
      statement_lock_reqs(&parsed.arena, parsed.stmt_li[0], &mut req_li);
      assert_eq!(req_li.len(), 1);
      assert_eq!(
        req_li[0].0,
        vec![sql.rsplit(' ').next().unwrap().to_owned()]
      );
      assert_eq!(req_li[0].1, TableLockMode::AccessExclusive);
      assert_eq!(req_li[0].2, kind);
    }
  }
}
