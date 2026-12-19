//! Table creation entry points.

use anydb_catalog::IndexKind;

use super::*;

impl<B: KvClient> EngineCtx<B> {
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
      .catalog
      .sys_id
      .next_phys_table_id(now, budget)
      .await
      .map_err(Error::from)?;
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
      scope_id: None,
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
    let prefix_li: Vec<Vec<u8>> = meta
      .index_li
      .iter()
      .filter_map(|index| match &index.kind {
        IndexKind::BTree => None,
        IndexKind::Gin { .. } | IndexKind::Hnsw { .. } => {
          anydb_index::index_prefix(meta.phys_table_id, index.index_id, meta.scope_id).ok()
        }
      })
      .collect();
    self.mark_sidecar_prefix_li(&prefix_li, budget).await?;
    Ok(meta)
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
