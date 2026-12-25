//! Database creation, point lookup, atomic rename and creation rollback.

use anydb_catalog::MetaObject;
use anydb_spi_kv::KvErr;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, SchemaId as SpiSchemaId, TenantId};

use super::*;
use crate::{
  catalog_store::{schema_object, strict_marker},
  database_ext::DatabaseExtRow,
  sql::pinned,
};

/// Bounded retry count when a candidate database identifier was already used.
const DB_CREATE_RETRY_CNT: usize = 8;

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Ensures one database exists, creating it with `owner_role_id` when missing.
  ///
  /// # Errors
  ///
  /// Returns the catalog read or write failure.
  pub async fn ensure_database(
    &self,
    org_id: OrgId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    let normalized = normalize_db_name(name);
    let (meta_opt, read_ts) = self
      .catalog
      .kv
      .get_database_by_name_with_ts(org_id, normalized, TimeoutBudget::empty())
      .await?;
    if let Some(meta) = meta_opt {
      return pinned(|| self.restore_existing_database(org_id, meta, read_ts)).await;
    }
    match pinned(|| self.create_database(org_id, normalized, owner_role_id)).await {
      Ok(meta) => Ok(meta),
      Err(Error::Catalog(cat)) if matches!(cat.as_ref(), CatalogError::DatabaseExists { .. }) => {
        let (meta_opt, read_ts) = self
          .catalog
          .kv
          .get_database_by_name_with_ts(org_id, normalized, TimeoutBudget::empty())
          .await?;
        let Some(meta) = meta_opt else {
          return Err(Error::Catalog(cat));
        };
        pinned(|| self.restore_existing_database(org_id, meta, read_ts)).await
      }
      Err(err) => Err(err),
    }
  }

  /// Restores local directory state and the default `public` schema for an
  /// existing database observed at `read_ts`.
  async fn restore_existing_database(
    &self,
    org_id: OrgId,
    meta: DatabaseMeta,
    read_ts: Tso,
  ) -> Result<DatabaseMeta> {
    // The storage row proves the database exists again. Any resident scope of
    // a previous generation (whose `DatabaseDropped` CDC event is still in
    // flight) must be evicted before this metadata is restored. Recording the
    // existence TSO before the schema probe awaits keeps the fence ahead of
    // that delayed drop for the whole restore.
    let prior_local = self
      .catalog
      .dir
      .borrow()
      .database(org_id, meta.name.as_str());
    if let Some(prior) = prior_local
      && prior != meta.db_id
    {
      self.evict_stale_db_gen(org_id, prior);
    }
    self.evict_stale_db_gen(org_id, meta.db_id);
    self.record_db_created(org_id, meta.db_id, read_ts);
    let public_schema = SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id: meta.db_id,
      name: LocalHipStr::from("public"),
      owner_role_id: meta.owner_role_id,
    };
    if self
      .catalog
      .kv
      .get_schema(
        org_id,
        meta.db_id,
        DEFAULT_SCHEMA_ID,
        TimeoutBudget::empty(),
      )
      .await?
      .is_none()
    {
      catalog_store::persist_schema_row(
        &self.catalog.kv,
        org_id,
        &public_schema,
        TimeoutBudget::empty(),
      )
      .await?;
    }
    let tenant_id = TenantId::new(org_id.get())
      .ok_or_else(|| Error::Runtime(Box::new(String::from("zero tenant id"))))?;
    self.sync_database_ext_row(tenant_id, &meta).await?;
    let db_id = meta.db_id;
    self
      .catalog
      .dir
      .borrow_mut()
      .insert_database_meta(org_id, meta.clone());
    self.invalidate_pg_db_cache(org_id, db_id);
    self.catalog.dir.borrow_mut().clear_org_dbs_loaded(org_id);
    self.catalog.sysview_snap_cache.evict_org(org_id);
    Ok(meta)
  }

  /// Creates one database under an existing org.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_database(
    &self,
    org_id: OrgId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    self
      .create_database_budget(org_id, name, owner_role_id, TimeoutBudget::empty())
      .await
  }

  /// Creates one database under an explicit statement budget.
  pub async fn create_database_budget(
    &self,
    org_id: OrgId,
    name: &str,
    owner_role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<DatabaseMeta> {
    let normalized = normalize_db_name(name);
    let prior_local = self.catalog.dir.borrow().database(org_id, normalized);
    let tenant_id = TenantId::new(org_id.get())
      .ok_or_else(|| Error::Runtime(Box::new(String::from("zero tenant id"))))?;
    if self
      .tenant_plane()
      .load_tenant(tenant_id)
      .await
      .map_err(|err| Error::Runtime(Box::new(err.to_string())))?
      .is_none()
    {
      return Err(Error::Runtime(Box::new(format!(
        "unknown tenant {}",
        org_id.get()
      ))));
    }
    let mut db_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), normalized));
    let mut attempt = 0;
    let (meta, create_ts) = loop {
      let (meta, schema, marker) = database_seed(org_id, normalized, db_id, owner_role_id);
      match self
        .catalog
        .kv
        .register_database_seeded(org_id, &meta, &schema, &marker, budget)
        .await
      {
        Ok(ts) => break (meta, ts),
        Err(CatalogError::Kv(KvErr::AlreadyExists)) if attempt < DB_CREATE_RETRY_CNT => {
          // A reused candidate id (renamed holder or a previous generation
          // fence) must never adopt the old generation. Allocate a fresh
          // identifier and retry the same atomic seed transaction.
          attempt += 1;
          db_id = pinned(|| self.catalog.sys_id.next_database_id(now_ms(), budget)).await?;
        }
        Err(err) => return Err(err.into()),
      }
    };
    // A remote drop not delivered by CDC may still leave the previous
    // generation resident under the same name or reused identifier.
    if let Some(prior) = prior_local
      && prior != meta.db_id
    {
      self.evict_stale_db_gen(org_id, prior);
    }
    self.evict_stale_db_gen(org_id, meta.db_id);
    // Record the existence TSO before any further await. A `DatabaseDropped`
    // delivered later must observe the new generation as newer instead of
    // briefly evicting the fresh database.
    self.record_db_created(org_id, meta.db_id, create_ts);
    self.sync_database_ext_row(tenant_id, &meta).await?;
    let public_schema = SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id: meta.db_id,
      name: LocalHipStr::from("public"),
      owner_role_id,
    };
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.insert_database_meta(org_id, meta.clone());
      dir.insert_schema(org_id, public_schema);
      dir.clear_org_dbs_loaded(org_id);
    }
    self
      .catalog
      .acl
      .borrow_mut()
      .mark_db_strict(org_id, meta.db_id);
    self.invalidate_pg_db_cache(org_id, meta.db_id);
    self.catalog.sysview_snap_cache.evict_org(org_id);
    let _ = self.bump_catalog_epoch(org_id, meta.db_id, None);
    Ok(meta)
  }

  /// Atomically renames one database and updates the local directory cache.
  ///
  /// # Errors
  ///
  /// Returns the catalog conflict or storage failure.
  pub async fn rename_database_budget(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    new_name: &str,
    budget: TimeoutBudget,
  ) -> Result<DatabaseMeta> {
    let normalized = normalize_db_name(new_name);
    let tenant_id = TenantId::new(org_id.get())
      .ok_or_else(|| Error::Runtime(Box::new(String::from("zero tenant id"))))?;
    let org = self
      .tenant_plane()
      .load_tenant(tenant_id)
      .await
      .map_err(|err| Error::Runtime(Box::new(err.to_string())))?
      .map(|tenant| {
        let mut ceiling = TimeoutCeiling::default();
        if tenant.timeout_ceiling != 0 {
          ceiling.statement_ms = tenant.timeout_ceiling;
        }
        OrgPolicy::new(ceiling, 0)
      });
    let (updated, _) = self
      .catalog
      .kv
      .rename_database_ts(
        RenameDatabaseReq {
          org_id,
          db_id,
          new_name: normalized,
          new_normalized_name: normalized,
          org_policy: org,
        },
        budget,
      )
      .await?;
    self.sync_database_ext_row(tenant_id, &updated).await?;
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.rename_database(org_id, updated.clone());
      dir.clear_org_dbs_loaded(org_id);
    }
    self.invalidate_pg_db_cache(org_id, db_id);
    self.catalog.sysview_snap_cache.evict_org(org_id);
    let _ = self.bump_catalog_epoch(org_id, db_id, None);
    Ok(updated)
  }

  /// Persists the R14 `anydb.database_ext` (table 22) row for `meta`.
  pub(crate) async fn sync_database_ext_row(
    &self,
    tenant_id: TenantId,
    meta: &DatabaseMeta,
  ) -> Result<()> {
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        DatabaseExtRow::TABLE,
      )
      .await
      .map_err(|err| Error::Runtime(Box::new(err.to_string())))?;
    let row = DatabaseExtRow {
      database_id: meta.db_id.get(),
      tenant_id: tenant_id.get(),
      owner_id: meta.owner_role_id.get(),
      collation: meta.collate.to_string(),
      ctype: meta.ctype.to_string(),
      template_id: None,
      quota_byte: None,
    };
    DatabaseExtRow::put(&mut txn, &row)
      .await
      .map_err(|err| Error::Runtime(Box::new(err.to_string())))?;
    txn
      .commit()
      .await
      .map_err(|err| Error::Runtime(Box::new(err.to_string())))?;
    Ok(())
  }
}

pub(super) fn database_meta(
  normalized: &str,
  db_id: DatabaseId,
  owner_role_id: RoleId,
) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: seed_oid(normalized),
    db_id,
    owner_role_id,
    name: LocalHipStr::from(normalized),
    datlocale: LocalHipStr::from("C"),
    datlocprovider: 'c',
    encoding: 6,
    collate: LocalHipStr::from("C"),
    ctype: LocalHipStr::from("C"),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

/// Builds the three catalog rows installed atomically for one new database:
/// the descriptor, its initial `public` schema and the strict ACL marker.
pub(crate) fn database_seed(
  org_id: OrgId,
  normalized: &str,
  db_id: DatabaseId,
  owner_role_id: RoleId,
) -> (DatabaseMeta, MetaObject, MetaObject) {
  let meta = database_meta(normalized, db_id, owner_role_id);
  let schema = schema_object(
    org_id,
    &SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id,
      name: "public".into(),
      owner_role_id,
    },
  );
  let marker = strict_marker(org_id, db_id);
  (meta, schema, marker)
}
