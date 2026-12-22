//! Table creation entry points.

use super::*;

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Registers one table descriptor with optional embedded extensions under `budget`.
  pub(crate) async fn create_table_with_ext(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    spec: CreateTableSpec,
    ext: TableExt<'_>,
    budget: TimeoutBudget,
  ) -> Result<TableMeta> {
    let CreateTableSpec {
      schema_id,
      name,
      column_li,
      constraint_li,
      index_li,
      owner,
      temporary,
      unlogged,
    } = spec;
    let TableExt {
      identity_col,
      fk_li,
      temp_owner,
    } = ext;
    // Coarse refill hint for the distributed allocator; ordering is CAS-based.
    let now = now_ms();
    let table_id = self
      .catalog
      .sys_id
      .next_table_id(now, budget)
      .await
      .map_err(Error::from)?;
    let phys_table_id = self
      .reserve_database_phys_table_id(org_id, db_id, now, budget)
      .await?;
    let pg_oid = self
      .catalog
      .sys_id
      .next_oid(org_id, db_id, now, budget)
      .await
      .map_err(Error::from)?;
    let meta = TableMeta {
      org_id,
      db_id,
      schema_id,
      table_id,
      name: LocalHipStr::from(name.as_str()),
      pg_oid,
      phys_table_id,
      temporary,
      unlogged,
      replica_identity: ReplicaIdentity::Default,
      replica_identity_index_id: None,
      relallfrozen: 0,
      table_version: 1,
      identity_col,
      column_li,
      constraint_li,
      // Unresolved plan-level FKs stay in the table extension until the
      // referenced table and columns are resolved to identifiers.
      foreign_key_li: Vec::new(),
      index_li,
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner,
    };
    let ext_li = catalog_store::encode_table_ext(identity_col, fk_li, temp_owner, None);
    // A live descriptor never carries epoch zero, which the invalidation
    // stream reserves for a deleted table, so a cold or not-yet-loaded
    // database starts at one.
    let catalog_epoch = self.db_epoch(org_id, db_id).max(1);
    self
      .catalog
      .kv
      .register_table_with_ext(&meta, catalog_epoch, &ext_li, budget)
      .await?;
    Ok(meta)
  }

  /// Allocates the next physical table id from the database-owned extent list.
  ///
  /// Delegates the read-modify-write to the single atomic CAS entry point on
  /// [`anydb_catalog::Catalog`] and publishes any newly appended extent to PD.
  pub(crate) async fn reserve_database_phys_table_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let alloc = self
      .catalog
      .kv
      .alloc_database_phys_table_id(org_id, db_id, budget, || async {
        self
          .catalog
          .sys_id
          .next_phys_extent(now_ms, budget)
          .await
          .map_err(Error::from)
      })
      .await
      .map_err(|err| match err {
        Error::Catalog(inner) if matches!(*inner, CatalogError::DatabaseNotFound { .. }) => {
          Error::runtime("parent database is not published")
        }
        other => other,
      })?;
    let meta = alloc.meta;
    let phys_table_id = alloc.phys_table_id;
    let _appended = alloc.appended_extent;
    self
      .catalog
      .dir
      .borrow_mut()
      .insert_database_meta(org_id, meta.clone());
    Ok(phys_table_id)
  }

  /// Registers one table descriptor and returns it.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_table(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    spec: CreateTableSpec,
  ) -> Result<TableMeta> {
    self
      .create_table_with_ext(
        org_id,
        db_id,
        spec,
        TableExt {
          identity_col: None,
          fk_li: &[],
          temp_owner: None,
        },
        TimeoutBudget::empty(),
      )
      .await
  }

  /// Builds the default `id int8` column list for a test table.
  #[must_use]
  pub fn default_column_li() -> Vec<ColumnMeta> {
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)]
  }
}
