//! Shared stale-catalog recovery for one autocommit statement.
//!
//! A remote DDL may leave a cached plan, prepared statement or portal bound to
//! an object that no longer exists. Both bind-time misses and run-time schema
//! fences converge here: the scope is marked stale and the single
//! `ensure_db_loaded` path replaces the resident view before the caller rebinds
//! or re-executes once.

use anydb_base::{DatabaseId, PgDiag};
use anydb_pg_err::{
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_SCHEMA,
  SQLSTATE_UNDEFINED_TABLE,
};
use anydb_spi_kv::KvStore;

use super::*;
use crate::engine::OrgId;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Whether one bind diagnostic may retry once against a refreshed snapshot.
  ///
  /// Only an idle session retries: an explicit transaction must surface its own
  /// serialization failure instead of replaying inside the user's transaction.
  pub(super) fn stale_bind_retry(&self, diag: &PgDiag) -> bool {
    self.txn.state == TransactionStatus::Idle
      && matches!(
        diag.sqlstate,
        SQLSTATE_UNDEFINED_TABLE
          | SQLSTATE_UNDEFINED_COLUMN
          | SQLSTATE_UNDEFINED_FUNCTION
          | SQLSTATE_UNDEFINED_SCHEMA
      )
  }

  /// Consumes one run-time stale-schema fence when the session may retry.
  pub(super) fn take_stale_schema_retry(&mut self) -> bool {
    let retry = self.txn.state == TransactionStatus::Idle && self.txn.stale_schema_hit;
    self.txn.stale_schema_hit = false;
    retry
  }

  /// Refreshes the stale scope of one idle autocommit session.
  ///
  /// The refresh error is propagated: a database removed from storage must
  /// surface `3D000` instead of being mistaken for a missing routine.
  pub(super) async fn refresh_stale_catalog_if_idle(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    if self.txn.state != TransactionStatus::Idle {
      return Ok(());
    }
    pinned(|| self.refresh_stale_catalog(budget)).await?;
    Ok(())
  }

  /// Marks the session scope stale and rebuilds the binder catalog once.
  ///
  /// The directory is never emptied here: `ensure_db_loaded` reads the fresh
  /// snapshot first and swaps it in one step, so an in-flight statement keeps
  /// observing the previous view until the replacement lands.
  pub(super) async fn refresh_stale_catalog(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<Rc<EmbedCatalog>> {
    self.engine.mark_db_stale(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      0,
      None,
    );
    self.plan.cached_catalog = None;
    pinned(|| self.catalog_snapshot(budget)).await
  }

  /// Rebinds one prepared statement after a stale-schema refresh.
  ///
  /// Streaming and non-streaming portals share this replay state: the fresh
  /// plan, the decoded bound parameters and the rebuilt catalog.
  pub(super) async fn rebind_stale_prepared(
    &mut self,
    req: StaleRebindReq<'_>,
  ) -> PgResult<StaleRebindOut> {
    let StaleRebindReq {
      stmt_name,
      sql,
      portal,
      param_oid_li,
      param_fmt_li,
      budget,
    } = req;
    let cache_param_type_li = if let Some(prepared) = self.plan.prepared.get_mut(stmt_name) {
      prepared.cached_plan = None;
      prepared.cache_param_type_li.clone()
    } else {
      Vec::new()
    };
    let catalog = self.refresh_stale_catalog(budget).await?;
    let entry = self.bind_cached_typed(&catalog, sql, &cache_param_type_li)?;
    let cached_plan = self.make_cached_plan(Rc::clone(&entry));
    if let Some(prepared) = self.plan.prepared.get_mut(stmt_name) {
      prepared.cached_plan = Some(cached_plan);
      prepared.can_fast_exec = entry.can_fast_exec;
      prepared.col_name_li = Rc::clone(&entry.col_name_li);
      prepared.col_ty_li = Rc::clone(&entry.col_ty_li);
      prepared.col_tymod_li = Rc::clone(&entry.col_tymod_li);
    }
    let param_li = self.decode_bound_param_li(
      portal,
      &catalog,
      Some(&entry.plan),
      param_oid_li,
      param_fmt_li,
    )?;
    self.reset_output();
    Ok(StaleRebindOut {
      entry,
      param_li,
      catalog,
    })
  }
}

/// Inputs of one prepared-statement rebind after a stale-schema refresh.
pub(super) struct StaleRebindReq<'a> {
  pub(super) stmt_name: &'a str,
  pub(super) sql: &'a str,
  pub(super) portal: &'a str,
  pub(super) param_oid_li: &'a [u32],
  pub(super) param_fmt_li: &'a [FormatCode],
  pub(super) budget: TimeoutBudget,
}

/// Rebuilt replay state of one prepared statement.
pub(super) struct StaleRebindOut {
  pub(super) entry: Rc<CachedPlanEntry>,
  pub(super) param_li: Vec<OwnedDatum>,
  pub(super) catalog: Rc<EmbedCatalog>,
}
