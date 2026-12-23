//! Tenant administration, frozen-account checks, usage store and seed helpers.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, RoleId, TimeoutBudget, TimeoutCeiling, now_ms};
use anydb_catalog::DatabaseMeta;
use anydb_rel_sys::{
  GlobalRouteRow, GlobalRouteRowKey, PrincipalRow, PrincipalRowKey, TenantChildRow,
  TenantChildRowKey, TenantRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec,
};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, EngineId, EngineMask, RowCodec, RowRef, RowScratch,
  SchemaId, TenantId,
};
use anydb_tenant::{TenantMeta, is_valid_route_slug};
use anydb_usage::{KvUsageStore, UsageSink};

use super::*;
use crate::{repl::EmbedReplSlotView, sql::pinned};

const ORG_SCAN_LIMIT: usize = 4_096;

fn decode_row<R: RelRow>(raw: &[u8]) -> Result<R> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .map_err(|_| Error::Config(Box::new(String::from("static row decode failed"))))?;
  let mut col_id_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    col_id_li.push(col_id);
    datum_li.push(datum);
  }
  let row_ref = RowRef::new(&col_id_li, &datum_li);
  R::decode(&row_ref)
    .map_err(|_| Error::Config(Box::new(String::from("typed static row decode failed"))))
}

pub(super) async fn scan_shard<R: RelStaticTable, T: RelTxn>(
  txn: &T,
  tenant_id: TenantId,
) -> Result<Vec<R>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let range = RowRange::all_in_shard(shard, usize::MAX);
  let mut scan = txn.scan(R::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  while scan.next_batch(&mut batch, ORG_SCAN_LIMIT).await? > 0 {
    for raw in batch.iter() {
      out.push(decode_row::<R>(raw.val)?);
    }
  }
  Ok(out)
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Point-checks whether `role_id` is frozen inside `org_id` without scanning.
  pub(crate) async fn is_account_frozen_by_id(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    login: &str,
    _budget: TimeoutBudget,
  ) -> Result<bool> {
    let (observed_gen, cached) = {
      let cache = self.inval.org_cache.borrow();
      let g = cache.frozen_gen();
      (g, cache.get_frozen(org_id, login, g))
    };
    if let Some(frozen) = cached {
      return Ok(frozen);
    }
    let _interest = self.begin_org_load(org_id).await?;
    let frozen = match TenantId::new(org_id.get()) {
      Some(tenant_id) => {
        let txn = self
          .rel_catalog()
          .begin(
            tenant_id,
            AnydbSpiTypeDatabaseId::new(0),
            SchemaId::new(0),
            PrincipalRow::TABLE,
          )
          .await?;
        let row = PrincipalRow::get(
          &txn,
          &PrincipalRowKey {
            tenant_id: tenant_id.get(),
            principal_id: role_id.get(),
          },
        )
        .await?;
        let _ = txn.rollback().await;
        row.is_some_and(|p| p.frozen || p.disabled)
      }
      None => false,
    };
    let cache = self.inval.org_cache.borrow();
    let cur_gen = cache.frozen_gen();
    if !cache.insert_frozen_if_fresh(org_id, login, frozen, observed_gen, cur_gen)
      && let Some(fresh) = cache.get_frozen(org_id, login, cur_gen)
    {
      return Ok(fresh);
    }
    Ok(frozen)
  }

  /// Whether `login` is frozen inside `org_id`.
  pub(crate) async fn is_account_frozen(
    &self,
    org_id: OrgId,
    login: &str,
    _budget: TimeoutBudget,
  ) -> Result<bool> {
    let (observed_gen, cached) = {
      let cache = self.inval.org_cache.borrow();
      let g = cache.frozen_gen();
      (g, cache.get_frozen(org_id, login, g))
    };
    if let Some(frozen) = cached {
      return Ok(frozen);
    }
    let _interest = self.begin_org_load(org_id).await?;
    let frozen = match TenantId::new(org_id.get()) {
      Some(tenant_id) => {
        let txn = self
          .rel_catalog()
          .begin(
            tenant_id,
            AnydbSpiTypeDatabaseId::new(0),
            SchemaId::new(0),
            PrincipalRow::TABLE,
          )
          .await?;
        let principal_li = scan_shard::<PrincipalRow, _>(&txn, tenant_id).await?;
        let _ = txn.rollback().await;
        principal_li
          .into_iter()
          .find(|p| p.name.eq_ignore_ascii_case(login))
          .is_some_and(|p| p.frozen || p.disabled)
      }
      None => false,
    };
    let cache = self.inval.org_cache.borrow();
    let cur_gen = cache.frozen_gen();
    if !cache.insert_frozen_if_fresh(org_id, login, frozen, observed_gen, cur_gen)
      && let Some(fresh) = cache.get_frozen(org_id, login, cur_gen)
    {
      return Ok(fresh);
    }
    Ok(frozen)
  }

  /// Updates the cached frozen-account state from the ordered CDC stream.
  #[inline]
  pub(crate) fn set_account_frozen_cached(&self, org_id: OrgId, login: &str, frozen: bool) {
    self
      .inval
      .org_cache
      .borrow()
      .bump_frozen(org_id, login, frozen);
  }

  /// Returns the committed raw usage mirror observed for `(org_id, db_id)`.
  pub fn committed_usage(&self, org_id: OrgId, db_id: DatabaseId) -> RawUsageDelta {
    self
      .runtime
      .usage_committed
      .borrow()
      .get(&(org_id.get(), db_id.get()))
      .copied()
      .unwrap_or_default()
  }

  /// Opens a read-only view of the logical replication slots of one database.
  #[must_use]
  pub fn repl_backend(&self, org_id: u64, db_id: u64) -> EmbedReplSlotView<B> {
    EmbedReplSlotView::new(self.backend.clone(), org_id, db_id)
  }

  /// Resolves a login or admin tenant hint (`#<id>`, `root`, route slug, child name, or `default`).
  pub(crate) async fn resolve_tenant_id(&self, raw: &str) -> Result<Option<TenantId>> {
    if let Some(org_id) = self.catalog.dir.borrow().org(raw)
      && !self.inval.org_cache.borrow().is_tenant_meta_dirty(org_id)
      && let Some(tid) = TenantId::new(org_id.get())
    {
      return Ok(Some(tid));
    }
    if let Some(tid) = self.tenant_plane().resolve_tenant_name(raw).await? {
      if !raw.starts_with('#') {
        self
          .catalog
          .dir
          .borrow_mut()
          .insert_org(raw, OrgId::new(tid.get()));
      }
      return Ok(Some(tid));
    }
    let txn = self
      .rel_catalog()
      .begin(
        TenantId::ROOT,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    let child = TenantChildRow::get(
      &txn,
      &TenantChildRowKey {
        parent_id: TenantId::ROOT.get(),
        name: raw.to_owned(),
      },
    )
    .await?;
    let _ = txn.rollback().await;
    if let Some(row) = child {
      return Ok(TenantId::new(row.child_id));
    }
    if raw.eq_ignore_ascii_case("default")
      && self
        .tenant_plane()
        .load_tenant(TenantId::ROOT)
        .await?
        .is_some()
    {
      return Ok(Some(TenantId::ROOT));
    }
    Ok(None)
  }

  /// Installs the worker usage sink bound to the Infra collector ring.
  pub fn set_usage_sink(&self, sink: UsageSink) {
    *self.runtime.usage_sink.borrow_mut() = Some(sink);
  }

  /// Builds the TiKV-backed usage store of this core.
  pub fn usage_store(&self) -> Result<KvUsageStore<B>> {
    Ok(KvUsageStore::new(self.sys_kv_backend()).with_engine(EngineId::PG, self.kv_backend()))
  }

  /// Installs the invalidation producer forwarding local DDL updates to the Infra core.
  pub fn set_invalidation_tx(&self, tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>) {
    *self.inval.inv_tx.borrow_mut() = Some(tx);
  }

  /// Forwards one tenant control-plane change to every sibling worker core.
  pub(super) fn forward_org_invalidation(&self, org_id: OrgId) {
    self.forward_invalidation(CatalogInvalidation::org(org_id.get()));
  }

  /// Loads one tenant descriptor by identifier.
  pub async fn get_org(&self, org_id: OrgId, _budget: TimeoutBudget) -> Result<Option<TenantMeta>> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(None);
    };
    Ok(self.tenant_plane().load_tenant(tenant_id).await?)
  }

  /// Replaces one tenant row and its caches.
  pub async fn update_org(&self, meta: &TenantMeta) -> Result<()> {
    let Some(tenant_id) = TenantId::new(meta.tenant_id) else {
      return Err(Error::Config(Box::new(String::from(
        "tenant id must not be zero",
      ))));
    };
    let prev = self.tenant_plane().load_tenant(tenant_id).await?;
    let mut row = TenantRow {
      tenant_id: meta.tenant_id,
      parent_id: meta.parent_id,
      depth: u8::try_from(meta.ancestor_li.len().saturating_sub(1)).unwrap_or(u8::MAX),
      ancestor_path: meta.ancestor_li.clone(),
      name: meta.name.clone(),
      route_slug: meta.route_slug.clone(),
      suspended: meta.suspended,
      require_tls: meta.require_tls,
      quota_exceeded: meta.quota_exceeded,
      engine_mask: meta.engine_mask,
      timeout_ceiling: meta.timeout_ceiling,
      child_limit: meta.child_limit,
      resource_limit: meta.resource_limit,
      epoch: meta.epoch.max(1),
      has_local_rule_mask: meta.has_local_rule_mask,
      has_subtree_sys_rule: meta.has_subtree_sys_rule,
      created_ms: meta.created_ms,
      updated_ms: meta.updated_ms,
    };
    if let Some(ref existing) = prev {
      row.epoch = row.epoch.max(existing.epoch);
      if existing.name != meta.name
        && row.route_slug == existing.route_slug
        && existing.route_slug.as_deref() == Some(existing.name.as_str())
      {
        row.route_slug = is_valid_route_slug(&meta.name).then(|| meta.name.clone());
      }
      if existing.name != meta.name {
        let parent_tid = TenantId::new(existing.parent_id).unwrap_or(TenantId::ROOT);
        let mut child_txn = self
          .rel_catalog()
          .begin(
            parent_tid,
            AnydbSpiTypeDatabaseId::new(0),
            SchemaId::new(0),
            TenantChildRow::TABLE,
          )
          .await?;
        let _ = TenantChildRow::remove(
          &mut child_txn,
          &TenantChildRowKey {
            parent_id: existing.parent_id,
            name: existing.name.clone(),
          },
        )
        .await;
        TenantChildRow::put(
          &mut child_txn,
          &TenantChildRow {
            parent_id: meta.parent_id,
            name: meta.name.clone(),
            child_id: meta.tenant_id,
          },
        )
        .await?;
        child_txn.commit().await?;
      }
      if existing.route_slug != row.route_slug {
        let mut route_txn = self
          .rel_catalog()
          .begin(
            TenantId::ROOT,
            AnydbSpiTypeDatabaseId::new(0),
            SchemaId::new(0),
            GlobalRouteRow::TABLE,
          )
          .await?;
        if let Some(ref old_slug) = existing.route_slug {
          let _ = GlobalRouteRow::remove(
            &mut route_txn,
            &GlobalRouteRowKey {
              route_key: format!("slug:{old_slug}"),
            },
          )
          .await;
        }
        if let Some(ref new_slug) = row.route_slug {
          GlobalRouteRow::put(
            &mut route_txn,
            &GlobalRouteRow {
              route_key: format!("slug:{new_slug}"),
              tenant_id: meta.tenant_id,
              engine_id: EngineId::PG.get(),
              resource_id: 0,
              kind: 0,
            },
          )
          .await?;
        }
        route_txn.commit().await?;
      }
    }
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        TenantRow::TABLE,
      )
      .await?;
    TenantRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    let _ = self.tenant_plane().load_tenant(tenant_id).await;
    let org_id = OrgId::new(meta.tenant_id);
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.evict_org_names(org_id);
      dir.insert_org(meta.name.as_str(), org_id);
    }
    self.invalidate_sys_org_cache(org_id);
    self.forward_org_invalidation(org_id);
    Ok(())
  }

  /// Creates one tenant and indexes its name.
  pub async fn create_org(&self, name: &str, timeout: TimeoutCeiling) -> Result<TenantMeta> {
    self
      .create_org_budget(name, timeout, TimeoutBudget::empty())
      .await
  }

  /// Upserts one tenant with an explicit identifier for control-plane tenant mapping.
  pub async fn ensure_org_id(
    &self,
    org_id: OrgId,
    name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<TenantMeta> {
    if org_id.get() == 0 {
      return Err(Error::Runtime(Box::new(String::from(
        "org id must not be zero",
      ))));
    }
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Err(Error::Runtime(Box::new(String::from(
        "org id must not be zero",
      ))));
    };
    if tenant_id == TenantId::ROOT && !self.tenant_plane().is_bootstrap_completed().await? {
      let mask = EngineMask::one(EngineId::PG).unwrap_or(EngineMask::ALL);
      let _ = self.tenant_plane().bootstrap_root(mask).await?;
    }
    if let Some(mut existing) = self.tenant_plane().load_tenant(tenant_id).await? {
      if timeout.statement_ms != existing.timeout_ceiling {
        existing.timeout_ceiling = timeout.statement_ms;
        self.update_org(&existing).await?;
      }
      self.catalog.dir.borrow_mut().insert_org(name, org_id);
      return Ok(existing);
    }
    let ts = now_ms();
    let slug = is_valid_route_slug(name).then(|| name.to_owned());
    let (parent_id, depth, ancestor_path) = if tenant_id == TenantId::ROOT {
      (0, 0, vec![TenantId::ROOT.get()])
    } else {
      (
        TenantId::ROOT.get(),
        1,
        vec![TenantId::ROOT.get(), tenant_id.get()],
      )
    };
    let row = TenantRow {
      tenant_id: tenant_id.get(),
      parent_id,
      depth,
      ancestor_path,
      name: name.to_owned(),
      route_slug: slug.clone(),
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: EngineMask::one(EngineId::PG)
        .unwrap_or(EngineMask::EMPTY)
        .raw(),
      timeout_ceiling: timeout.statement_ms,
      child_limit: 0,
      resource_limit: 0,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: false,
      created_ms: ts,
      updated_ms: ts,
    };
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        TenantRow::TABLE,
      )
      .await?;
    TenantRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    if tenant_id != TenantId::ROOT {
      let mut child_txn = self
        .rel_catalog()
        .begin(
          TenantId::ROOT,
          AnydbSpiTypeDatabaseId::new(0),
          SchemaId::new(0),
          TenantChildRow::TABLE,
        )
        .await?;
      TenantChildRow::put(
        &mut child_txn,
        &TenantChildRow {
          parent_id: TenantId::ROOT.get(),
          name: name.to_owned(),
          child_id: tenant_id.get(),
        },
      )
      .await?;
      if let Some(ref s) = slug {
        GlobalRouteRow::put(
          &mut child_txn,
          &GlobalRouteRow {
            route_key: format!("slug:{s}"),
            tenant_id: tenant_id.get(),
            engine_id: EngineId::PG.get(),
            resource_id: 0,
            kind: 0,
          },
        )
        .await?;
      }
      child_txn.commit().await?;
    }
    let meta = self
      .tenant_plane()
      .load_tenant(tenant_id)
      .await?
      .ok_or_else(|| Error::Runtime(Box::new(String::from("failed to reload created tenant"))))?;
    self.catalog.dir.borrow_mut().insert_org(name, org_id);
    self.invalidate_sys_org_cache(org_id);
    self.forward_org_invalidation(org_id);
    Ok(meta)
  }

  /// Creates one tenant row under an explicit statement budget.
  pub async fn create_org_budget(
    &self,
    name: &str,
    timeout: TimeoutCeiling,
    _budget: TimeoutBudget,
  ) -> Result<TenantMeta> {
    if let Some(tid) = self.resolve_tenant_id(name).await?
      && let Some(meta) = self.tenant_plane().load_tenant(tid).await?
    {
      self
        .catalog
        .dir
        .borrow_mut()
        .insert_org(name, OrgId::new(meta.tenant_id));
      return Ok(meta);
    }
    if name.eq_ignore_ascii_case("default") || name.eq_ignore_ascii_case("root") {
      return self
        .ensure_org_id(OrgId::new(TenantId::ROOT.get()), name, timeout)
        .await;
    }
    if !self.tenant_plane().is_bootstrap_completed().await? {
      let mask = EngineMask::one(EngineId::PG).unwrap_or(EngineMask::ALL);
      let _ = self.tenant_plane().bootstrap_root(mask).await?;
    }
    let slug = is_valid_route_slug(name).then_some(name);
    let mut meta = self
      .tenant_plane()
      .create_tenant(TenantId::ROOT, TenantId::ROOT, name, slug)
      .await?;
    if timeout.statement_ms != meta.timeout_ceiling {
      meta.timeout_ceiling = timeout.statement_ms;
      self.update_org(&meta).await?;
    }
    let org_id = OrgId::new(meta.tenant_id);
    self.catalog.dir.borrow_mut().insert_org(name, org_id);
    self.invalidate_sys_org_cache(org_id);
    self.forward_org_invalidation(org_id);
    Ok(meta)
  }

  /// Seeds one tenant, database and superuser used by embedded sessions.
  pub async fn seed(
    &self,
    org_name: &str,
    db_name: &str,
    role_name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<(TenantMeta, DatabaseMeta, PgRoleRecord)> {
    let org = pinned(|| self.create_org(org_name, timeout)).await?;
    let org_id = OrgId::new(org.tenant_id);
    // Keep org interest pinned until `ensure_database` installs a resident
    // database entry, so `get_role_by_name` releasing its load guard does not
    // purge `org_by_name` while the tenant has no resident databases yet.
    let _interest = self.begin_org_load(org_id).await?;
    let existing_role = self
      .get_role_by_name(org_id, role_name, TimeoutBudget::empty())
      .await?;
    let owner_id = match existing_role.as_ref() {
      Some(role) => role.role_id,
      None => {
        let id = self.tenant_plane().alloc_global_u8(2).await?;
        RoleId::new(id)
      }
    };
    let db = pinned(|| self.ensure_database(org_id, db_name, owner_id)).await?;
    let role = match existing_role {
      Some(existing) => existing,
      None => {
        pinned(|| {
          self.create_role_with_id(
            CreateRoleSpec {
              org_id,
              allowed_db_id: Some(db.db_id),
              name: role_name,
              superuser: true,
              cap_mask: CapMask::ALL,
              can_login: true,
              can_create_db: true,
              can_create_role: true,
              bypass_rls: true,
              can_replicate: true,
              scram_verifier: None,
            },
            owner_id,
          )
        })
        .await?
      }
    };
    Ok((org, db, role))
  }
}
