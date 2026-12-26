//! `DROP ORG` and the shared per-database physical teardown via `TenantDestroySpi`.

use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, DatabaseId as AnydbBaseDatabaseId, OrgId, now_ms};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{TenantDestroySpi, TenantErr as SpiError, TenantResult as SpiResult};
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, DeadlineMs, EngineId, SchemaId, TenantId,
};
use anydb_tenant::Error as TenantError;
use anydb_usage::{HOUR_MS, UsageCtx, UsageTarget};

use super::{
  active_db_session_cnt, drain_db_session_li, require_superuser, terminate_db_session_li,
};
use crate::{
  auth::SYSTEM_PRINCIPAL_ID,
  database_ext::{DatabaseExtRow, DatabaseExtRowKey},
  engine::ObjAclKind,
  sql::ddl::{context::node_id_part_li, prelude::*, storage::drop_one_table_in_no_gc},
};

/// Maximum root table trees physically dropped by one retirement cleanup call.
const DB_RETIRE_TABLE_BATCH: usize = 8;

/// Static-dispatch PostgreSQL implementation of [`TenantDestroySpi`].
pub struct PgTenantDestroy<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
}

impl<'a, B: KvStore + Clone + 'static> PgTenantDestroy<'a, B> {
  /// Binds a two-phase tenant destroy handler to `engine`.
  #[inline]
  #[must_use]
  pub const fn new(engine: &'a EngineCtx<B>) -> Self {
    Self { engine }
  }
}

fn budget_from_deadline(deadline: Option<DeadlineMs>) -> TimeoutBudget {
  match deadline {
    Some(dl) => {
      let rem_ms = dl.get().saturating_sub(now_ms());
      TimeoutBudget::new(
        Some(Instant::now() + Duration::from_millis(rem_ms)),
        None,
        None,
      )
    }
    None => TimeoutBudget::empty(),
  }
}

fn to_spi_err(err: Box<PgDiag>) -> SpiError {
  SpiError::Backend(err.message.to_string().into_boxed_str())
}

impl<B: KvStore + Clone + 'static> TenantDestroySpi for PgTenantDestroy<'_, B> {
  async fn prepare_tenant_destroy(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> SpiResult<u64> {
    let org_id = OrgId::new(tenant_id.get());
    let budget = budget_from_deadline(deadline);
    self
      .engine
      .tenant_plane()
      .set_suspended(TenantId::ROOT, tenant_id, true)
      .await
      .map_err(|err| SpiError::Backend(err.to_string().into_boxed_str()))?;
    self
      .engine
      .ensure_org_dbs_loaded(org_id, budget)
      .await
      .map_err(|err| SpiError::Backend(err.to_string().into_boxed_str()))?;
    let db_id_li: Vec<DatabaseId> = self
      .engine
      .catalog
      .dir
      .borrow()
      .database_li(org_id)
      .map(|(_, db_id)| db_id)
      .collect();
    let drained = u64::try_from(db_id_li.len()).unwrap_or(u64::MAX);
    for db_id in db_id_li {
      terminate_db_session_li(self.engine, org_id, db_id, budget).await;
      drain_db_session_li(self.engine, org_id, db_id, budget).await;
      if active_db_session_cnt(self.engine, org_id, db_id, budget).await > 0 {
        return Err(SpiError::Backend(Box::from(
          "tenant database still has active sessions",
        )));
      }
    }
    Ok(drained)
  }

  async fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    _reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> SpiResult<()> {
    let org_id = OrgId::new(tenant_id.get());
    let budget = budget_from_deadline(deadline);
    self
      .engine
      .recover_org_destroy(org_id, budget)
      .await
      .map_err(to_spi_err)?;
    Ok(())
  }
}

/// Drops one tenant and every PostgreSQL database it owns.
pub(crate) async fn exec_drop_org<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_superuser(auth, "drop org")?;
  let destroy = PgTenantDestroy::new(engine);
  let now = Instant::now();
  let deadline = budget.effective_deadline().map(|dl| {
    DeadlineMs::new(now_ms().saturating_add(dl.saturating_duration_since(now).as_millis() as u64))
  });
  for &node_id in arena.list_slice(drop.name_li) {
    let parts = node_id_part_li(arena, node_id);
    let Some(name) = parts.last().cloned() else {
      continue;
    };
    let Some(tenant_id) = engine.resolve_tenant_id(&name).await.map_err(engine_diag)? else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("org \"{name}\" does not exist"),
      ));
    };
    if tenant_id == auth.tenant_id || tenant_id == TenantId::ROOT {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot drop the currently open or root org",
      ));
    }
    let token = destroy
      .prepare_tenant_destroy(tenant_id, deadline)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    destroy
      .finish_tenant_destroy(tenant_id, token, deadline)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let completed = match engine
      .tenant_plane()
      .delete_tenant(TenantId::ROOT, tenant_id, false)
      .await
    {
      Ok(done) => done,
      Err(TenantError::Conflict) => false,
      Err(err) => return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())),
    };
    if !completed
      && !engine
        .tenant_plane()
        .delete_tenant(TenantId::ROOT, tenant_id, true)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    {
      while engine
        .tenant_plane()
        .retire_step()
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
      {
        budget
          .effective_deadline_ms(Instant::now())
          .map_err(|err| Box::new(err.to_diag()))?;
      }
    }
    engine.invalidate_sys_org_cache(OrgId::new(tenant_id.get()));
  }
  Ok(())
}

/// Physically removes one already-resolved and drained database.
pub(crate) async fn drop_database_by_id<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  engine
    .ensure_db_loaded(org_id, db_id, budget)
    .await
    .map_err(engine_diag)?;

  let db_meta = engine
    .catalog
    .kv
    .get_database(org_id, db_id, budget)
    .await
    .map_err(store_diag)?;
  let (table_li, sub_name_li) = {
    let dir = engine.catalog.dir.borrow();
    let table_li: Vec<(anydb_base::SchemaId, TableId, String)> = dir
      .table_li(org_id, db_id)
      .map(|(table_name, embed)| {
        (
          embed.meta.schema_id,
          embed.meta.table_id,
          table_name.to_owned(),
        )
      })
      .collect();
    let sub_name_li: Vec<String> = dir
      .subscription_li(org_id, db_id)
      .map(|entry| entry.name.clone())
      .collect();
    (table_li, sub_name_li)
  };
  for sub_name in &sub_name_li {
    engine.stop_subscription(org_id, db_id, sub_name);
  }
  let db_auth = SessionIdentity {
    db_id: AnydbSpiTypeDatabaseId::new(db_id.get()),
    ..auth.clone()
  };
  for (schema_id, table_id, table_name) in &table_li {
    drop_table_tree(engine, &db_auth, *schema_id, *table_id, table_name, budget).await?;
  }

  catalog_store::delete_obj_acl(
    &engine.catalog.kv,
    org_id,
    db_id,
    ObjAclKind::Database,
    db_id.get(),
    budget,
  )
  .await
  .map_err(engine_diag)?;
  engine
    .catalog
    .acl
    .borrow_mut()
    .drop_obj_acl(org_id, db_id, ObjAclKind::Database, db_id.get());
  if let Some(meta) = db_meta.as_ref()
    && !meta.phys_extent_li.is_empty()
  {
    let executor = engine
      .ddl_executor()
      .map_err(|err| engine_diag(err.into()))?;
    executor
      .enqueue_phys_extent_li(org_id, &meta.phys_extent_li, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?;
  }
  let drop_ts = engine
    .catalog
    .kv
    .delete_database_ts(org_id, db_id, budget)
    .await
    .map_err(store_diag)?;
  let mut rel_txn = engine
    .rel_catalog()
    .begin(
      auth.tenant_id,
      AnydbSpiTypeDatabaseId::new(0),
      SchemaId::new(0),
      DatabaseExtRow::TABLE,
    )
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  DatabaseExtRow::remove(
    &mut rel_txn,
    &DatabaseExtRowKey {
      tenant_id: auth.tenant_id.get(),
      database_id: db_id.get(),
    },
  )
  .await
  .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  rel_txn
    .commit()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  retire_database_usage(engine, org_id, db_id, drop_ts.0, budget).await?;
  super::rollback::evict_dropped_db(engine, org_id, db_id, drop_ts);
  engine.invalidate_org_cache(org_id);
  Ok(())
}

/// Drops one table together with all partition descendants of its tree.
async fn drop_table_tree<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: anydb_base::SchemaId,
  table_id: TableId,
  table_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let mut child_route_li = Vec::new();
  let mut stack =
    engine
      .tier2
      .partition_child_li(org_id, AnydbBaseDatabaseId::new(auth.db_id.get()), table_id);
  while let Some(route) = stack.pop() {
    let child_id = TableId::new(route.table_id);
    if engine
      .tier2
      .is_partitioned(org_id, AnydbBaseDatabaseId::new(auth.db_id.get()), child_id)
    {
      stack.extend(engine.tier2.partition_child_li(
        org_id,
        AnydbBaseDatabaseId::new(auth.db_id.get()),
        child_id,
      ));
    }
    child_route_li.push(route);
  }
  for route in child_route_li {
    let child = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        org_id,
        AnydbBaseDatabaseId::new(auth.db_id.get()),
        TableId::new(route.table_id),
      )
      .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
    if let Some((child_schema, child_name)) = child {
      let _ = drop_one_table_in_no_gc(engine, auth, child_schema, &child_name, budget).await?;
    }
  }
  let _ = drop_one_table_in_no_gc(engine, auth, schema_id, table_name, budget).await?;
  engine
    .tier2
    .drop_partition_scheme(org_id, AnydbBaseDatabaseId::new(auth.db_id.get()), table_id);
  engine.tier2.detach_partition_child_parent(
    org_id,
    AnydbBaseDatabaseId::new(auth.db_id.get()),
    table_id,
  );
  Ok(())
}

/// Builds the cluster-superuser session identity used by retirement teardown.
fn retire_session_identity(org_id: OrgId) -> PgResult<SessionIdentity> {
  let tenant_id = TenantId::new(org_id.get()).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "organization id must not be zero",
    )
  })?;
  Ok(SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id,
    tenant_name: Box::from(""),
    db_id: AnydbSpiTypeDatabaseId::new(0),
    db_name: Box::from(""),
    principal_id: SYSTEM_PRINCIPAL_ID,
    principal_name: Box::from(""),
    is_superuser: true,
    is_system: true,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  })
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Freezes one retiring PostgreSQL generation and drains its live sessions.
  pub async fn prepare_database_retire(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let _ = retire_session_identity(org_id)?;
    self
      .ensure_db_loaded(org_id, db_id, budget)
      .await
      .map_err(engine_diag)?;
    terminate_db_session_li(self, org_id, db_id, budget).await;
    drain_db_session_li(self, org_id, db_id, budget).await;
    self.flush_local_usage();
    let now_ts = self.store.tso.tso().await.map_err(store_diag)?;
    retire_database_usage(self, org_id, db_id, now_ts, budget).await?;
    Ok(())
  }

  /// Drops one bounded batch of PostgreSQL tables and finalizes the database.
  pub async fn cleanup_database_retire_batch(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    cursor: &[u8],
    budget: TimeoutBudget,
  ) -> PgResult<(Vec<u8>, bool)> {
    let auth = retire_session_identity(org_id)?;
    self
      .ensure_db_loaded(org_id, db_id, budget)
      .await
      .map_err(engine_diag)?;
    let cursor_id = if cursor.is_empty() {
      0_u64
    } else {
      let raw: [u8; 8] = cursor.try_into().map_err(|_| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "invalid database retirement cursor",
        )
      })?;
      u64::from_be_bytes(raw)
    };
    let table_li: Vec<(anydb_base::SchemaId, TableId, String)> = {
      let dir = self.catalog.dir.borrow();
      let mut table_li: Vec<(anydb_base::SchemaId, TableId, String)> = dir
        .table_li(org_id, db_id)
        .filter(|(_, embed)| embed.meta.table_id.get() > cursor_id)
        .map(|(table_name, embed)| {
          (
            embed.meta.schema_id,
            embed.meta.table_id,
            table_name.to_owned(),
          )
        })
        .collect();
      table_li.sort_by_key(|(_, table_id, _)| table_id.get());
      table_li
    };
    let mut next_cursor = cursor.to_vec();
    let mut processed = 0_usize;
    for (schema_id, table_id, table_name) in table_li.iter().take(DB_RETIRE_TABLE_BATCH) {
      drop_table_tree(self, &auth, *schema_id, *table_id, table_name, budget).await?;
      next_cursor = table_id.get().to_be_bytes().to_vec();
      processed += 1;
    }
    if processed < table_li.len() {
      return Ok((next_cursor, false));
    }
    drop_database_by_id(self, &auth, db_id, budget).await?;
    Ok((Vec::new(), true))
  }

  /// Finishes any PostgreSQL database teardown left by an interrupted `DROP ORG`.
  pub async fn recover_org_destroy(&self, org_id: OrgId, budget: TimeoutBudget) -> PgResult<()> {
    let auth = retire_session_identity(org_id)?;
    self
      .ensure_org_dbs_loaded(org_id, budget)
      .await
      .map_err(engine_diag)?;
    let db_id_li: Vec<DatabaseId> = self
      .catalog
      .dir
      .borrow()
      .database_li(org_id)
      .map(|(_, db_id)| db_id)
      .collect();
    for db_id in db_id_li {
      terminate_db_session_li(self, org_id, db_id, budget).await;
      drain_db_session_li(self, org_id, db_id, budget).await;
      drop_database_by_id(self, &auth, db_id, budget).await?;
    }
    Ok(())
  }
}

/// Retires one database's materialized summary and owner/org space in O(1).
async fn retire_database_usage<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  at_ts: u64,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let at_ts = if at_ts == 0 {
    engine.store.tso.tso().await.map_err(store_diag)?
  } else {
    at_ts
  };
  let at_hour = tso_physical_ms(at_ts) / HOUR_MS;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let ctx = UsageCtx {
    target: UsageTarget::Engine(EngineId::PG),
    org_id,
    budget,
    abort: &abort,
  };
  engine
    .usage_store()
    .map_err(engine_diag)?
    .retire_db_summary(ctx, db_id, at_hour)
    .await
    .map_err(store_diag)?;
  Ok(())
}
