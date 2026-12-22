//! Usage-plane owner registration and transfer for database DDL.

use anydb_base::{DatabaseId, EngineKind, OrgId, UserId};
use anydb_spi_kv::KvStore;
use anydb_usage::{HOUR_MS, UsageCtx, UsageTarget};

use super::super::prelude::*;

/// Resolves the billing user bound to one role, falling back to the caller.
pub(super) async fn resolve_role_owner_user<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  role_id: RoleId,
  fallback: Option<UserId>,
  budget: TimeoutBudget,
) -> PgResult<UserId> {
  if let Some(role) = engine
    .org_store()
    .map_err(engine_diag)?
    .get_role(org_id, EngineKind::Pg, role_id, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
    && let Some(user_id) = role.user_id
  {
    return Ok(user_id);
  }
  Ok(fallback.unwrap_or(UserId::new(0)))
}

/// Current UTC hour used to settle owner intervals during database DDL.
async fn current_usage_hour<B: KvStore + Clone + 'static>(engine: &EngineCtx<B>) -> PgResult<u64> {
  let ts = engine.store.tso.tso().await.map_err(store_diag)?;
  Ok(tso_physical_ms(ts) / HOUR_MS)
}

/// Registers the owner of a freshly created database in the usage plane.
pub(super) async fn register_database_usage_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  owner: UserId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let at_hour = current_usage_hour(engine).await?;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let ctx = UsageCtx {
    target: UsageTarget::Engine(EngineKind::Pg),
    org_id,
    budget,
    abort: &abort,
  };
  engine
    .usage_store()
    .map_err(engine_diag)?
    .register_db_owner(ctx, db_id, owner, at_hour)
    .await
    .map_err(store_diag)?;
  Ok(())
}

/// Transfers the folded usage of one database to its new owner.
pub(super) async fn sync_database_owner_usage<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  new_owner: UserId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let at_hour = current_usage_hour(engine).await?;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let store = engine.usage_store().map_err(engine_diag)?;
  let target = UsageTarget::Engine(EngineKind::Pg);
  let ctx = UsageCtx {
    target,
    org_id,
    budget,
    abort: &abort,
  };
  match store
    .read_db_summary(target, org_id, db_id, budget, &abort)
    .await
    .map_err(store_diag)?
  {
    Some(summary) => {
      let old_owner = UserId::new(summary.owner_user_id);
      store
        .transfer_db_owner(ctx, db_id, old_owner, new_owner, at_hour)
        .await
        .map_err(store_diag)?;
    }
    None => {
      store
        .register_db_owner(ctx, db_id, new_owner, at_hour)
        .await
        .map_err(store_diag)?;
    }
  }
  Ok(())
}
