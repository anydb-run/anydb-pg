//! Table-lock resolution, acquisition and `LOCK TABLE` statement execution.

use std::rc::Rc;

use anydb_base::TableId;
use anydb_catalog::TableLockScope;
use anydb_kv::KvClient;
use anydb_pg_parser::{NodeId, Stmt, StmtId, TableLockMode};
use hio_sync::AbortToken;
use ihash::HashMap;

use super::{
  super::{
    prelude::*,
    text::{ast_writes, is_ddl_stmt},
    *,
  },
  collect::{LockTargetKind, statement_lock_reqs},
  state::{TableLockKey, local_has_mode, local_record_weak_lock, mode_rank},
};

mod acquire;
mod resolve;

pub(in crate::sql) use self::resolve::select_has_into;
pub(super) use self::resolve::{lock_parts, node_list_parts};
use self::{
  acquire::{
    LockAcquireReq, acquire_lock, arm_lock_budget, check_read_lock_conflict, lock_cancel_diag,
    lock_timeout_diag,
  },
  resolve::{
    check_lock_privilege, lock_target_only, resolve_index_table_li, resolve_lock_table,
    resolve_materialized_view_table,
  },
};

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
      if budget.effective_deadline().is_some()
        && let Some(kind) = budget.expired_kind(Instant::now())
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
